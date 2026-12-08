/*
Copyright (C) 2026 The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

/*
Checks that workers that stop reading never stall the manager. One healthy worker and three stopped ones (SIGSTOP)
receive eight tasks that each read the same 200 small files and one 64 MB file, while status clients ask for the
manager, task, and worker status.

It fails when a vine_wait(1) takes longer than 3.5 s, a stopped worker is not removed within 8 s of the submission,
the healthy worker completes no task before the first removal, or a task or a status answer is incomplete.

It ends with a worker that is shut down while its queue holds a 64 MB file: the queue is sealed and written to the
worker once it resumes, and the worker must receive the exit behind the file and exit instead of connecting again.

Usage: vine_manager_send_queue <worker-binary>
*/

#include "taskvine.h"
#include "vine_manager.h"
#include "vine_worker_info.h"

#include "hash_table.h"
#include "link.h"
#include "link_writer.h"
#include "stringtools.h"
#include "timestamp.h"

#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <unistd.h>

#define STOPPED_WORKERS 3
#define TASKS 8
#define SMALL_INPUTS 200
#define SMALL_BYTES 3000
#define LARGE_BYTES (64 * 1024 * 1024)
#define STATUS_CLIENTS 6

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

/* A status client: its request, the answer received so far, and whether the manager closed the connection. */
struct status_client {
	struct link *link;
	const char *request;
	char *answer;
	size_t length;
	size_t capacity;
	int closed;
	int failed;
};

/* What the steps of the manager observed. */
static int completed = 0;
static int failed_tasks = 0;
static double longest = 0;

static double seconds(timestamp_t start)
{
	return (timestamp_get() - start) / 1000000.0;
}

static void fail_setup(const char *what)
{
	fprintf(stderr, "vine_manager_send_queue: %s: %s\n", what, strerror(errno));
	exit(1);
}

static int connected_workers(struct vine_manager *q)
{
	struct vine_stats s;
	vine_get_stats(q, &s);
	return s.workers_connected;
}

static pid_t start_worker(const char *binary, int port)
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
		int null = open("/dev/null", O_WRONLY);
		if (null >= 0) {
			dup2(null, 1);
			dup2(null, 2);
		}
		execl(binary, binary, "--cores", "1", "--memory", "1000", "--disk", "4000", "--timeout", "60", "localhost", port_text, (char *)0);
		_exit(127);
	}
	return pid;
}

static void stop_worker(pid_t pid)
{
	kill(-pid, SIGKILL);
	waitpid(pid, NULL, 0);
}

static void status_client_start(struct status_client *c, int port, const char *request)
{
	memset(c, 0, sizeof(*c));
	c->request = request;
	c->link = link_connect("127.0.0.1", port, time(0) + 10);
	if (!c->link) {
		c->failed = 1;
		return;
	}
	char *line = string_format("%s\n", request);
	if (link_write(c->link, line, strlen(line), time(0) + 10) < 0) {
		c->failed = 1;
	}
	free(line);
	link_nonblocking(c->link, 1);
}

/* Read what a status client received without waiting, and note when the manager closed the connection. */
static void status_client_poll(struct status_client *c)
{
	if (!c->link || c->closed || c->failed) {
		return;
	}
	while (1) {
		if (c->capacity - c->length < 65536) {
			size_t capacity = c->capacity ? c->capacity * 2 : 131072;
			char *grown = realloc(c->answer, capacity);
			if (!grown) {
				c->failed = 1;
				return;
			}
			c->answer = grown;
			c->capacity = capacity;
		}
		int64_t chunk = link_read_avail(c->link, c->answer + c->length, c->capacity - c->length, LINK_NOWAIT);
		if (chunk > 0) {
			c->length += chunk;
		} else if (chunk == 0) {
			c->closed = 1;
			return;
		} else {
			if (errno != EAGAIN && errno != EWOULDBLOCK && errno != ETIMEDOUT && errno != EINTR) {
				c->failed = 1;
			}
			return;
		}
	}
}

/* An answer is complete when the manager closed the connection after a whole JSON array. */
static int status_client_complete(struct status_client *c)
{
	if (!c->closed || c->failed || c->length == 0) {
		return 0;
	}
	size_t first = 0;
	while (first < c->length && (c->answer[first] == ' ' || c->answer[first] == '\n')) {
		first++;
	}
	size_t last = c->length;
	while (last > first && (c->answer[last - 1] == ' ' || c->answer[last - 1] == '\n')) {
		last--;
	}
	return last > first && c->answer[first] == '[' && c->answer[last - 1] == ']';
}

static void status_client_delete(struct status_client *c)
{
	if (c->link) {
		link_close(c->link);
	}
	free(c->answer);
	memset(c, 0, sizeof(*c));
}

static struct status_client clients[STATUS_CLIENTS];
static int clients_started = 0;

/* Run one step of the manager, count returned tasks, and record the longest wait. */
static void step(struct vine_manager *q)
{
	timestamp_t start = timestamp_get();
	struct vine_task *t = vine_wait(q, 1);
	double waited = seconds(start);
	if (waited > longest) {
		longest = waited;
	}
	if (t) {
		if (vine_task_get_result(t) == VINE_RESULT_SUCCESS && vine_task_get_exit_code(t) == 0) {
			completed++;
		} else {
			failed_tasks++;
			printf("task %d returned result %d exit code %d\n", vine_task_get_id(t), vine_task_get_result(t), vine_task_get_exit_code(t));
		}
		vine_task_delete(t);
	}
	for (int i = 0; i < clients_started; i++) {
		status_client_poll(&clients[i]);
	}
}

static char *write_file(const char *name, size_t length, char fill)
{
	const char *tmpdir = getenv("TMPDIR") ? getenv("TMPDIR") : "/tmp";
	char *path = string_format("%s/vine_manager_send_queue.%d.%s", tmpdir, getpid(), name);
	FILE *file = fopen(path, "w");
	if (!file) {
		fail_setup(path);
	}
	char *block = malloc(1024 * 1024);
	if (!block) {
		fail_setup("cannot allocate a block");
	}
	memset(block, fill, 1024 * 1024);
	size_t left = length;
	while (left > 0) {
		size_t n = left < 1024 * 1024 ? left : 1024 * 1024;
		if (fwrite(block, n, 1, file) != 1) {
			fail_setup(path);
		}
		left -= n;
	}
	free(block);
	if (fclose(file) != 0) {
		fail_setup(path);
	}
	return path;
}

static struct vine_task *reader_task(struct vine_file **small, struct vine_file *large)
{
	char *command = string_format("test \"$(cat s.* | wc -c)\" -eq %d && test \"$(wc -c < large)\" -eq %d", SMALL_INPUTS * SMALL_BYTES, LARGE_BYTES);
	struct vine_task *t = vine_task_create(command);
	free(command);
	if (!t) {
		fail_setup("cannot create a task");
	}
	char name[32];
	for (int i = 0; i < SMALL_INPUTS; i++) {
		snprintf(name, sizeof(name), "s.%d", i);
		vine_task_add_input(t, small[i], name, 0);
	}
	vine_task_add_input(t, large, "large", 0);
	vine_task_set_cores(t, 1);
	return t;
}

int main(int argc, char **argv)
{
	const char *binary = argc > 1 ? argv[1] : "../src/worker/vine_worker";

	/* Small socket buffers, so that a stopped worker's queue fills at once. Links read it on creation, and the workers
	 * inherit it. */
	setenv("TCP_WINDOW_SIZE", "65536", 1);

	struct vine_manager *q = vine_create(0);
	if (!q) {
		printf("FAIL: cannot create a manager\n");
		return 1;
	}
	int port = vine_port(q);
	vine_tune(q, "min-transfer-timeout", 4);

	char *small_paths[SMALL_INPUTS];
	struct vine_file *small[SMALL_INPUTS];
	char name[32];
	for (int i = 0; i < SMALL_INPUTS; i++) {
		snprintf(name, sizeof(name), "s.%d", i);
		small_paths[i] = write_file(name, SMALL_BYTES, 's');
		small[i] = vine_declare_file(q, small_paths[i], VINE_CACHE_LEVEL_WORKFLOW, 0);
		if (!small[i]) {
			fail_setup("cannot declare a small file");
		}
	}
	char *large_path = write_file("large", LARGE_BYTES, 'L');
	/* Every stopped worker must be sent its own copy at once, so the copies are not limited to a few at a time as a
	 * file that peers may share would be (file-source-max-transfers). */
	struct vine_file *large = vine_declare_file(q, large_path, VINE_CACHE_LEVEL_WORKFLOW, VINE_PEER_NOSHARE);
	if (!large) {
		fail_setup("cannot declare the large file");
	}

	/* One healthy worker and three that connect and stop reading. */
	pid_t healthy = start_worker(binary, port);
	pid_t stopped[STOPPED_WORKERS];
	for (int i = 0; i < STOPPED_WORKERS; i++) {
		stopped[i] = start_worker(binary, port);
	}
	timestamp_t start = timestamp_get();
	while (connected_workers(q) < 1 + STOPPED_WORKERS && seconds(start) < 30) {
		step(q);
	}
	CHECK("the workers connect", connected_workers(q) == 1 + STOPPED_WORKERS);
	for (int i = 0; i < STOPPED_WORKERS; i++) {
		kill(-stopped[i], SIGSTOP);
	}

	longest = 0;
	for (int i = 0; i < TASKS; i++) {
		vine_submit(q, reader_task(small, large));
	}
	timestamp_t submitted = timestamp_get();
	status_client_start(&clients[0], port, "manager_status");
	status_client_start(&clients[1], port, "task_status");
	status_client_start(&clients[2], port, "worker_status");
	clients_started = 3;

	/* Run until the stopped workers are removed and the healthy worker completed every task. */
	double removed_at[STOPPED_WORKERS];
	int removed = 0;
	int completed_at_first_removal = -1;
	int connected = 1 + STOPPED_WORKERS;
	while ((completed + failed_tasks < TASKS || removed < STOPPED_WORKERS) && seconds(submitted) < 90) {
		step(q);
		if (clients_started == 3 && seconds(submitted) > 2) {
			status_client_start(&clients[3], port, "manager_status");
			status_client_start(&clients[4], port, "task_status");
			status_client_start(&clients[5], port, "worker_status");
			clients_started = 6;
		}
		int now = connected_workers(q);
		while (now < connected && removed < STOPPED_WORKERS) {
			if (removed == 0) {
				completed_at_first_removal = completed;
			}
			removed_at[removed++] = seconds(submitted);
			connected--;
		}
	}
	/* Give the late status clients their answers. */
	start = timestamp_get();
	int answered = 0;
	while (!answered && seconds(start) < 10) {
		answered = 1;
		for (int i = 0; i < clients_started; i++) {
			answered = answered && (clients[i].closed || clients[i].failed);
		}
		if (!answered) {
			step(q);
		}
	}

	for (int i = 0; i < removed; i++) {
		printf("stopped worker %d removed %.1f s after the submission\n", i + 1, removed_at[i]);
	}
	printf("tasks completed %d, failed %d, completed before the first removal %d, longest wait %.2f s\n", completed, failed_tasks, completed_at_first_removal, longest);
	CHECK("every stopped worker is removed within 8 s", removed == STOPPED_WORKERS && removed_at[STOPPED_WORKERS - 1] <= 8);
	CHECK("the healthy worker completes a task before the first removal", completed_at_first_removal >= 1);
	CHECK("every task completes with all of its inputs", completed == TASKS && failed_tasks == 0);
	CHECK("no wait of one second took longer than 3.5 s", longest < 3.5);
	int complete_answers = 0;
	for (int i = 0; i < clients_started; i++) {
		int complete = status_client_complete(&clients[i]);
		complete_answers += complete;
		if (!complete) {
			printf("status answer to %s is incomplete: %zu bytes, closed %d, failed %d\n", clients[i].request, clients[i].length, clients[i].closed, clients[i].failed);
		}
		status_client_delete(&clients[i]);
	}
	clients_started = 0;
	CHECK("every status client gets a complete answer", complete_answers == STATUS_CLIENTS);

	/* The healthy worker leaves, and a last worker connects and stops reading. */
	vine_workers_shutdown(q, 0);
	start = timestamp_get();
	int healthy_exited = 0;
	while (!healthy_exited && seconds(start) < 30) {
		step(q);
		healthy_exited = waitpid(healthy, NULL, WNOHANG) == healthy;
	}
	CHECK("the healthy worker exits when it is shut down", healthy_exited);
	pid_t last = start_worker(binary, port);
	start = timestamp_get();
	while (connected_workers(q) < 1 && seconds(start) < 30) {
		step(q);
	}
	CHECK("the last worker connects", connected_workers(q) == 1);
	kill(-last, SIGSTOP);
	/* The worker stays stopped for a few seconds, which must not count as a stalled queue here: the queue it resumes
	 * reading is the one under test. */
	vine_tune(q, "min-transfer-timeout", 30);

	completed = 0;
	failed_tasks = 0;
	struct vine_task *last_task = reader_task(small, large);
	vine_submit(q, last_task);
	start = timestamp_get();
	while (seconds(start) < 1.5) {
		step(q);
	}
	struct vine_worker_info *w = NULL;
	char *key;
	struct vine_worker_info *candidate;
	HASH_TABLE_ITERATE(q->worker_table, key, candidate)
	{
		if (candidate->type == VINE_WORKER_TYPE_WORKER) {
			w = candidate;
		}
	}
	CHECK("the last worker's queue holds the task's inputs", w && !link_writer_empty(w->lw));

	/* Shut it down behind the queued data, then let it read again. */
	vine_manager_shut_down_worker(q, w);
	step(q);
	kill(-last, SIGCONT);

	start = timestamp_get();
	int last_status = 0;
	int last_exited = 0;
	int reconnected = 0;
	while (!last_exited && seconds(start) < 60) {
		step(q);
		reconnected = reconnected || connected_workers(q) > 0;
		last_exited = waitpid(last, &last_status, WNOHANG) == last;
	}
	printf("the last worker %s after %.1f s\n", last_exited ? "exited" : "did not exit", seconds(start));
	CHECK("the last worker receives the exit behind the queued data and exits", last_exited && WIFEXITED(last_status));
	CHECK("the last worker does not connect again", !reconnected);
	if (!last_exited) {
		stop_worker(last);
	}

	vine_delete(q);
	/* The last task never returned, so it is still ours to delete. */
	if (completed + failed_tasks == 0) {
		vine_task_delete(last_task);
	}
	unlink(large_path);
	free(large_path);
	for (int i = 0; i < SMALL_INPUTS; i++) {
		unlink(small_paths[i]);
		free(small_paths[i]);
	}
	if (!healthy_exited) {
		stop_worker(healthy);
	}
	for (int i = 0; i < STOPPED_WORKERS; i++) {
		stop_worker(stopped[i]);
	}

	printf("%s\n", passed ? "ALL PASSED" : "SOME FAILED");
	return passed ? 0 : 1;
}

/* vim: set noexpandtab tabstop=8: */
