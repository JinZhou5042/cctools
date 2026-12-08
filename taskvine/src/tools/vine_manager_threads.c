/*
Copyright (C) 2026 The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

/*
Run two managers in two threads of one process, each with its own worker. Each manager runs tasks of one category
with its own maximum memory, reading an input buffer and writing an output file, and summarizes its worker. Check
that every task wrote its own output, that each worker summary describes that manager's worker, and that the managers
have distinct runtime directories, each with a transactions log of only its own tasks, which shows the resources
computed for each task from its own manager's category.

Use: vine_manager_threads <path to vine_worker>
*/

#include "taskvine.h"

#include "rmsummary.h"
#include "stringtools.h"

#include <inttypes.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#define TASKS 40

static const char *worker_path = NULL;

/* What one thread runs and what it found. */
struct run {
	const char *name;        /* The name of the manager's category, also in its outputs. */
	int memory;              /* The category's maximum memory, in MB. */
	int worker_memory;       /* The worker's memory, in MB. */
	char runtime_dir[4096];  /* The manager's runtime directory. */
	int64_t summary_memory;  /* The memory of the manager's worker summary. */
	int failures;            /* The number of failed checks. */
};

static void fail(struct run *r, const char *message, const char *detail)
{
	fprintf(stderr, "manager %s: %s %s\n", r->name, message, detail ? detail : "");
	r->failures++;
}

static pid_t start_worker(int port, int memory, const char *workdir)
{
	pid_t pid = fork();
	if (pid == 0) {
		setsid();
		unsetenv("TCP_LOW_PORT");
		unsetenv("TCP_HIGH_PORT");
		char *port_string = string_format("%d", port);
		char *memory_string = string_format("%d", memory);
		execl(worker_path, worker_path, "--single-shot", "--timeout", "60", "--cores", "2", "--memory", memory_string, "--disk", "1000", "--workdir", workdir, "localhost", port_string, (char *)0);
		_exit(127);
	}
	return pid;
}

static void *run_manager(void *arg)
{
	struct run *r = arg;

	struct vine_manager *m = vine_create(0);
	if (!m) {
		fail(r, "could not create a manager", NULL);
		return NULL;
	}
	snprintf(r->runtime_dir, sizeof(r->runtime_dir), "%s", vine_get_runtime_directory(m));

	struct rmsummary *max = rmsummary_create(-1);
	max->cores = 1;
	max->memory = r->memory;
	max->disk = 10;
	vine_set_category_resources_max(m, r->name, max);
	rmsummary_delete(max);

	char *workdir = string_format("%s/worker", r->runtime_dir);
	pid_t worker = start_worker(vine_port(m), r->worker_memory, workdir);
	free(workdir);

	char *outputs[TASKS];
	int i;
	for (i = 0; i < TASKS; i++) {
		char *content = string_format("%s %d\n", r->name, i);
		struct vine_file *input = vine_declare_buffer(m, content, strlen(content), VINE_CACHE_LEVEL_TASK, 0);
		free(content);
		outputs[i] = string_format("%s/output.%d", r->runtime_dir, i);
		struct vine_file *output = vine_declare_file(m, outputs[i], VINE_CACHE_LEVEL_TASK, 0);

		struct vine_task *t = vine_task_create("cat input > output");
		vine_task_set_category(t, r->name);
		vine_task_add_input(t, input, "input", 0);
		vine_task_add_output(t, output, "output", 0);
		vine_submit(m, t);
	}

	int done = 0;
	time_t stoptime = time(0) + 120;
	while (done < TASKS && time(0) < stoptime) {
		struct vine_task *t = vine_wait(m, 1);
		if (!t) {
			continue;
		}
		done++;
		if (vine_task_get_result(t) != VINE_RESULT_SUCCESS || vine_task_get_exit_code(t) != 0) {
			fail(r, "a task failed", vine_result_string(vine_task_get_result(t)));
		}
		vine_task_delete(t);
	}
	if (done < TASKS) {
		fail(r, "tasks did not finish", NULL);
	}

	for (i = 0; i < TASKS; i++) {
		char expected[256];
		char found[256] = "";
		snprintf(expected, sizeof(expected), "%s %d\n", r->name, i);
		FILE *file = fopen(outputs[i], "r");
		if (file) {
			if (!fgets(found, sizeof(found), file)) {
				found[0] = 0;
			}
			fclose(file);
		}
		if (strcmp(found, expected)) {
			fail(r, "wrong output in", outputs[i]);
		}
		free(outputs[i]);
	}

	struct rmsummary **summaries = vine_summarize_workers(m);
	if (!summaries || !summaries[0] || summaries[1] || summaries[0]->workers != 1) {
		fail(r, "the worker summary does not describe its own worker", NULL);
	} else {
		r->summary_memory = summaries[0]->memory;
	}
	for (i = 0; summaries && summaries[i]; i++) {
		rmsummary_delete(summaries[i]);
	}
	free(summaries);

	vine_delete(m);

	kill(worker, SIGKILL);
	waitpid(worker, NULL, 0);

	return NULL;
}

/* Check that the transactions log of a manager has a READY line for each of its tasks, each with its own category and
 * its category's maximum memory, and none with the other manager's category. */
static void check_transactions(struct run *r, struct run *other)
{
	char *path = string_format("%s/vine-logs/transactions", r->runtime_dir);
	FILE *file = fopen(path, "r");
	if (!file) {
		fail(r, "has no transactions log", path);
		free(path);
		return;
	}
	char line[4096];
	int own = 0;
	char *own_word = string_format(" READY %s FIRST_RESOURCES ", r->name);
	char *own_memory = string_format("\"memory\":[%d,", r->memory);
	char *foreign_word = string_format(" %s ", other->name);
	while (fgets(line, sizeof(line), file)) {
		if (line[0] == '#') {
			continue;
		}
		if (strstr(line, foreign_word)) {
			fail(r, "logs a task of the other manager:", line);
		}
		if (strstr(line, " READY ")) {
			if (strstr(line, own_word) && strstr(line, own_memory)) {
				own++;
			} else {
				fail(r, "logs a task with the wrong category or memory:", line);
			}
		}
	}
	fclose(file);
	if (own != TASKS) {
		fail(r, "does not log every task as ready in", path);
	}
	free(own_word);
	free(own_memory);
	free(foreign_word);
	free(path);
}

int main(int argc, char *argv[])
{
	if (argc != 2) {
		fprintf(stderr, "use: %s <path to vine_worker>\n", argv[0]);
		return 1;
	}
	worker_path = argv[1];

	struct run runs[2] = {{.name = "alpha", .memory = 100, .worker_memory = 1000}, {.name = "beta", .memory = 200, .worker_memory = 4000}};
	pthread_t threads[2];

	int i;
	for (i = 0; i < 2; i++) {
		pthread_create(&threads[i], NULL, run_manager, &runs[i]);
	}
	for (i = 0; i < 2; i++) {
		pthread_join(threads[i], NULL);
	}

	if (runs[0].summary_memory >= runs[1].summary_memory) {
		fail(&runs[0], "summarizes a worker with as much memory as the other manager's", NULL);
	}

	if (!strcmp(runs[0].runtime_dir, runs[1].runtime_dir)) {
		fail(&runs[0], "shares its runtime directory with the other manager:", runs[0].runtime_dir);
	} else {
		check_transactions(&runs[0], &runs[1]);
		check_transactions(&runs[1], &runs[0]);
	}

	int failures = runs[0].failures + runs[1].failures;
	printf("%s\n", failures ? "FAIL" : "PASS");
	return failures ? 1 : 0;
}

/* vim: set noexpandtab tabstop=8: */
