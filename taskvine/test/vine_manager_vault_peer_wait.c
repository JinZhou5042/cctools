/*
Copyright (C) 2026 The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

/*
Checks that a reader of a large temporary file with a copy in the vault waits for a busy worker that holds the file
instead of reading the vault, and that the vault still serves it when no holder may send it. Worker a produces two
16 MB files, which are checkpointed into the vault. With worker-source-max-transfers 1 and a transfer from a recorded
in the transfer table, a reader on worker b stays ready and makes no vault request; once the transfer ends, it runs and
gets the file from a. For the second file, a is busy again and is then killed: the reader reads the vault's copy and
no recovery task runs.

Usage: vine_manager_vault_peer_wait <worker binary>
*/

#include "taskvine.h"
#include "vine_current_transfers.h"
#include "vine_file.h"
#include "vine_manager.h"
#include "vine_manager_data_service.h"
#include "vine_task.h"
#include "vine_worker_info.h"

#include "debug.h"
#include "hash_table.h"
#include "stringtools.h"

#include <fcntl.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define MANAGER_PORT 9261

static struct vine_manager *m;
static const char *worker_binary;
static int failures = 0;

#define CHECK(condition, ...)                                                                                          \
	do {                                                                                                           \
		if (!(condition)) {                                                                                    \
			fprintf(stderr, "FAIL: ");                                                                     \
			fprintf(stderr, __VA_ARGS__);                                                                  \
			fprintf(stderr, "\n");                                                                         \
			failures++;                                                                                    \
		}                                                                                                      \
	} while (0)

struct outcome {
	int done;
	int value;
};

static void on_checkpoint(void *argument, struct vine_file *file, int value)
{
	struct outcome *outcome = argument;
	outcome->done = 1;
	outcome->value = value;
}

static pid_t start_worker(const char *feature)
{
	pid_t pid = fork();
	if (pid == 0) {
		setsid();
		int null = open("/dev/null", O_WRONLY);
		dup2(null, 1);
		dup2(null, 2);
		/* The worker binds its transfer port anywhere, not in the manager's range. */
		unsetenv("TCP_LOW_PORT");
		unsetenv("TCP_HIGH_PORT");
		char port[16];
		snprintf(port, sizeof(port), "%d", MANAGER_PORT);
		execl(worker_binary, "vine_worker", "--cores=1", "--timeout=120", "--feature", feature, "localhost", port, (char *)NULL);
		_exit(127);
	}
	return pid;
}

static void stop_worker(pid_t pid)
{
	kill(-pid, SIGKILL);
	waitpid(pid, NULL, 0);
}

static int pump(int *flag, int seconds)
{
	time_t stop = time(0) + seconds;
	while (!*flag && time(0) < stop) {
		vine_wait(m, 1);
	}
	return *flag;
}

static struct vine_task *wait_for(struct vine_task *task, int seconds)
{
	time_t stop = time(0) + seconds;
	while (time(0) < stop) {
		if (vine_wait(m, 1) == task) {
			return task;
		}
	}
	return NULL;
}

static struct vine_worker_info *worker_with(const char *feature)
{
	char *key;
	struct vine_worker_info *w;
	HASH_TABLE_ITERATE(m->worker_table, key, w)
	{
		if (w->transfer_port_active && w->features && hash_table_lookup(w->features, feature)) {
			return w;
		}
	}
	return NULL;
}

/* Count the debug log's vault hits of the task. */
static int vault_hits(struct vine_task *t)
{
	char *path = vine_get_path_log(m, "debug");
	char *needle = string_format("vault hit: task %d ", t->task_id);
	FILE *stream = fopen(path, "r");
	int hits = 0;
	char line[4096];
	while (stream && fgets(line, sizeof(line), stream)) {
		if (strstr(line, needle)) {
			hits++;
		}
	}
	if (stream) {
		fclose(stream);
	}
	free(needle);
	free(path);
	return hits;
}

static struct vine_file *produce_and_checkpoint(const char *name)
{
	struct vine_file *f = vine_declare_temp(m);
	char *command = string_format("yes %s | head -c 16777216 > out", name);
	struct vine_task *t = vine_task_create(command);
	free(command);
	vine_task_add_feature(t, "a");
	vine_task_add_output(t, f, "out", 0);
	vine_submit(m, t);
	CHECK(wait_for(t, 60) && vine_task_get_result(t) == VINE_RESULT_SUCCESS, "%s: the producer failed", name);
	vine_task_delete(t);
	struct outcome outcome = {0, 0};
	CHECK(vine_manager_data_service_checkpoint(m, f, on_checkpoint, &outcome) == VINE_CHECKPOINT_ADMITTED, "%s: checkpoint refused", name);
	pump(&outcome.done, 30);
	CHECK(outcome.value == 1 && vine_manager_data_service_vault_contains(m, f), "%s: not checkpointed (%d)", name, outcome.value);
	return f;
}

static struct vine_task *submit_reader(struct vine_file *f)
{
	struct vine_task *t = vine_task_create("wc -c < in");
	vine_task_add_feature(t, "b");
	vine_task_add_input(t, f, "in", 0);
	vine_submit(m, t);
	return t;
}

int main(int argc, char *argv[])
{
	if (argc != 2) {
		fprintf(stderr, "usage: %s <worker binary>\n", argv[0]);
		return 1;
	}
	worker_binary = argv[1];
	m = vine_create(MANAGER_PORT);
	if (!m) {
		fprintf(stderr, "could not create the manager\n");
		return 1;
	}
	pid_t a_pid = start_worker("a");
	pid_t b_pid = start_worker("b");
	time_t stop = time(0) + 60;
	while ((!worker_with("a") || !worker_with("b")) && time(0) < stop) {
		vine_wait(m, 1);
	}
	struct vine_worker_info *a = worker_with("a");
	struct vine_worker_info *b = worker_with("b");
	CHECK(a && b, "the workers did not connect");
	if (!a || !b) {
		goto out;
	}

	struct vine_file *first = produce_and_checkpoint("first");
	struct vine_file *second = produce_and_checkpoint("second");
	vine_tune(m, "worker-source-max-transfers", 1);

	/* A busy holder keeps the reader waiting, without a vault read, until its transfer ends. */
	char *busy = vine_current_transfers_add(m, b, a, a->transfer_url, second->cached_name);
	struct vine_task *reader = submit_reader(first);
	stop = time(0) + 4;
	while (time(0) < stop) {
		CHECK(vine_wait(m, 1) == NULL, "a task returned while the holder was busy");
	}
	CHECK(reader->state == VINE_TASK_READY, "first: the reader left the ready state (%d) while its holder was busy", reader->state);
	CHECK(vault_hits(reader) == 0, "first: the reader read the vault while a holder was busy");
	vine_current_transfers_remove(m, busy);
	free(busy);
	CHECK(wait_for(reader, 30) && vine_task_get_result(reader) == VINE_RESULT_SUCCESS, "first: the reader did not succeed");
	const char *out = vine_task_get_stdout(reader);
	CHECK(out && atoll(out) == 16777216, "first: the reader read %s bytes", out ? out : "no");
	CHECK(vault_hits(reader) == 0, "first: the reader read the vault instead of its holder");
	vine_task_delete(reader);

	/* A holder that is busy and then lost leaves the vault to serve the reader. */
	busy = vine_current_transfers_add(m, b, a, a->transfer_url, first->cached_name);
	reader = submit_reader(second);
	stop = time(0) + 2;
	while (time(0) < stop) {
		vine_wait(m, 1);
	}
	CHECK(reader->state == VINE_TASK_READY && vault_hits(reader) == 0, "second: the reader did not wait (%d) for its busy holder", reader->state);
	stop_worker(a_pid);
	a_pid = 0;
	free(busy);
	CHECK(wait_for(reader, 60) && vine_task_get_result(reader) == VINE_RESULT_SUCCESS, "second: the reader did not succeed after its holder was lost");
	out = vine_task_get_stdout(reader);
	CHECK(out && atoll(out) == 16777216, "second: the reader read %s bytes", out ? out : "no");
	CHECK(vault_hits(reader) >= 1, "second: the reader did not read the vault");
	struct vine_stats stats;
	vine_get_stats(m, &stats);
	CHECK(stats.tasks_recovery == 0, "%d recovery tasks ran", stats.tasks_recovery);
	vine_task_delete(reader);

out:
	vine_delete(m);
	if (a_pid) {
		stop_worker(a_pid);
	}
	stop_worker(b_pid);
	if (failures) {
		fprintf(stderr, "%d checks failed\n", failures);
		return 1;
	}
	printf("PASS: a reader waits for a busy holder of a large file instead of reading the vault, which serves it once no holder may\n");
	return 0;
}
