/*
Copyright (C) 2026 The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

/*
Checks checkpoints from a worker started with --connect-back, whose transfer port the manager cannot reach. The worker
reports an unreachable contact address (port 1), so only a connection that the worker opens can bring its files.

- wait: the worker is stopped while the manager asks it to connect back. The receive waits without an executor and
  fails after twice min-transfer-timeout. Nothing is published, and the stale token the worker presents once it
  resumes is refused.
- connect: the worker connects to the data port with its token and sends a 4 MB temporary file into the vault. The
  worker is then killed, and a task on a new worker reads the file from the vault with the right content.

Usage: vine_manager_connect_back <worker-binary> <scratch-directory>
*/

#include "taskvine.h"

#include "stringtools.h"

#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define LARGE_BYTES (4 * 1024 * 1024)
#define TRANSFER_TIMEOUT 3

static int passed = 1;

#define CHECK(msg, cond) \
	do { \
		if (!(cond)) { \
			printf("FAIL: %s\n", msg); \
			passed = 0; \
		} else { \
			printf("PASS: %s\n", msg); \
		} \
		fflush(stdout); \
	} while (0)

static void fail_setup(const char *message)
{
	printf("FAIL: %s\n", message);
	exit(1);
}

static int connected_workers(struct vine_manager *q)
{
	struct vine_stats s;
	vine_get_stats(q, &s);
	return s.workers_connected;
}

static int64_t vault_bytes(struct vine_manager *q)
{
	struct vine_stats s;
	vine_get_stats(q, &s);
	return s.vault_bytes;
}

static pid_t start_worker(const char *binary, int port, const char *workspace, int connect_back)
{
	char port_text[16];
	snprintf(port_text, sizeof(port_text), "%d", port);
	pid_t pid = fork();
	if (pid < 0) {
		fail_setup("cannot fork a worker");
	}
	if (pid == 0) {
		setsid();
		/* A port range given to the manager is not the worker's. */
		unsetenv("TCP_LOW_PORT");
		unsetenv("TCP_HIGH_PORT");
		freopen("/dev/null", "w", stdout);
		freopen("/dev/null", "w", stderr);
		if (connect_back) {
			execl(binary, binary, "--cores", "1", "--memory", "1000", "--disk", "4000", "--timeout", "60", "--workspace", workspace, "--contact-hostport", "127.0.0.1:1", "--connect-back", "localhost", port_text, (char *)0);
		} else {
			execl(binary, binary, "--cores", "1", "--memory", "1000", "--disk", "4000", "--timeout", "60", "--workspace", workspace, "localhost", port_text, (char *)0);
		}
		_exit(127);
	}
	return pid;
}

static void stop_worker(pid_t pid)
{
	kill(-pid, SIGCONT);
	kill(-pid, SIGKILL);
	waitpid(pid, NULL, 0);
}

static void wait_for_workers(struct vine_manager *q, int count)
{
	time_t deadline = time(0) + 60;
	while (connected_workers(q) != count) {
		if (time(0) > deadline) {
			fail_setup("the workers did not connect");
		}
		vine_wait(q, 1);
	}
}

/* Run one task to completion and return a copy of its output, or NULL if it failed. */
static char *run_task(struct vine_manager *q, struct vine_task *t)
{
	int id = vine_submit(q, t);
	time_t deadline = time(0) + 120;
	while (time(0) < deadline) {
		struct vine_task *done = vine_wait(q, 1);
		if (done) {
			char *output = NULL;
			if (vine_task_get_id(done) == id && vine_task_get_result(done) == VINE_RESULT_SUCCESS && vine_task_get_exit_code(done) == 0) {
				const char *text = vine_task_get_stdout(done);
				output = strdup(text ? text : "");
			}
			vine_task_delete(done);
			return output;
		}
	}
	return NULL;
}

/* Whether the manager's debug log holds the text. */
static int log_has(const char *path, const char *text)
{
	FILE *stream = fopen(path, "r");
	if (!stream) {
		return 0;
	}
	char line[4096];
	int found = 0;
	while (!found && fgets(line, sizeof(line), stream)) {
		found = strstr(line, text) != NULL;
	}
	fclose(stream);
	return found;
}

int main(int argc, char **argv)
{
	if (argc != 3) {
		fprintf(stderr, "use: %s <worker-binary> <scratch-directory>\n", argv[0]);
		return 1;
	}
	const char *binary = argv[1];
	const char *scratch = argv[2];

	vine_set_runtime_info_path(scratch);
	struct vine_manager *q = vine_create(0);
	if (!q) {
		fail_setup("cannot create a manager");
	}
	char *log = vine_get_path_log(q, "debug");
	int port = vine_port(q);
	vine_tune(q, "min-transfer-timeout", TRANSFER_TIMEOUT);
	vine_tune(q, "transient-error-interval", 1);

	char *workspace = string_format("%s/worker-0", scratch);
	pid_t first = start_worker(binary, port, workspace, 1);
	free(workspace);
	wait_for_workers(q, 1);

	struct vine_file *temp = vine_declare_temp(q);
	char *command = string_format("yes abc | head -c %d > out", LARGE_BYTES);
	struct vine_task *t = vine_task_create(command);
	free(command);
	vine_task_add_output(t, temp, "out", 0);
	char *output = run_task(q, t);
	if (!output) {
		fail_setup("the producer failed");
	}
	free(output);

	/* wait: a stopped worker never connects back. */
	kill(-first, SIGSTOP);
	CHECK("a checkpoint from a connect-back worker is admitted", vine_checkpoint_file(q, temp) == 1);
	time_t start = time(0);
	while (!log_has(log, "did not connect back") && time(0) < start + 6 * TRANSFER_TIMEOUT) {
		vine_wait(q, 1);
	}
	time_t waited = time(0) - start;
	CHECK("the receive fails when its worker does not connect back", log_has(log, "did not connect back"));
	CHECK("the receive waits about twice min-transfer-timeout", waited >= 2 * TRANSFER_TIMEOUT - 1 && waited <= 2 * TRANSFER_TIMEOUT + 3);
	CHECK("a receive that failed is not published", !vine_file_has_checkpoint(q, temp) && vault_bytes(q) == 0);
	kill(-first, SIGCONT);
	start = time(0);
	while (!log_has(log, "no receive waits for connect-back token") && time(0) < start + 20) {
		vine_wait(q, 1);
	}
	CHECK("a stale token is refused", log_has(log, "no receive waits for connect-back token"));

	/* connect: the worker opens the connection and sends the file. */
	int admitted = 0;
	start = time(0);
	while (!vine_file_has_checkpoint(q, temp) && time(0) < start + 60) {
		if (!admitted) {
			admitted = vine_checkpoint_file(q, temp) == 1;
		}
		vine_wait(q, 1);
	}
	CHECK("the worker connects back and the checkpoint completes", vine_file_has_checkpoint(q, temp));
	CHECK("the receive came over a connection the worker opened", log_has(log, "checkpoint connected back"));
	CHECK("the vault holds the whole file", vault_bytes(q) == LARGE_BYTES);

	stop_worker(first);
	start = time(0);
	while (connected_workers(q) > 0 && time(0) < start + 60) {
		vine_wait(q, 1);
	}
	workspace = string_format("%s/worker-1", scratch);
	pid_t second = start_worker(binary, port, workspace, 0);
	free(workspace);
	wait_for_workers(q, 1);
	command = string_format("yes abc | head -c %d | cmp - in && echo same", LARGE_BYTES);
	t = vine_task_create(command);
	free(command);
	vine_task_add_input(t, temp, "in", 0);
	output = run_task(q, t);
	CHECK("a reader on a new worker reads the checkpoint", output && !strcmp(output, "same\n"));
	free(output);

	stop_worker(second);
	vine_delete(q);
	free(log);
	printf("%s\n", passed ? "all connect-back checks passed" : "some connect-back checks failed");
	return passed ? 0 : 1;
}
