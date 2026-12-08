/*
Copyright (C) 2026 The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

/*
Check that a busy worker keeps answering its manager. A fake manager sends a check every 100 ms and times each answer
(alive) through these phases:

- an idle phase,
- 50 tasks killed 0.3 s after they are sent,
- a task with a directory output of 50,000 files that completes, and the unlink of that output from the cache,
- tasks with directory outputs of 200,000 files, whose measurement takes more than one round on tmpfs: one killed
  while its output is measured, and one ended by an exit while its output is measured.

It fails when an answer takes longer than 2 s, when a task is reported before the cache-update of its output, when a
killed task is reported, when an unlinked output is not deleted, or when the worker does not exit cleanly after the
exit.

Usage: vine_worker_round_budget <worker-binary> [port]
With no port, or port 0, the fake manager listens on any free port.
*/

#include "vine_protocol.h"

#include "link.h"
#include "stringtools.h"
#include "timestamp.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#define ENTRIES 50000
/* The outputs of the tasks killed or ended while they are measured are larger, so that their measurement on tmpfs
 * takes more than one round and the worker reads the kill or the exit meanwhile. */
#define LONG_ENTRIES 200000
#define KILLED_TASKS 50
#define CHECK_INTERVAL 100000
#define LONGEST_ANSWER 2.0
#define MAX_CHECKS 100000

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

static double seconds(timestamp_t start)
{
	return (timestamp_get() - start) / 1000000.0;
}

/* The state of the fake manager. */
static struct link *worker_link = NULL;
static int worker_lost = 0;	      /* The worker closed its connection. */
static timestamp_t check_times[MAX_CHECKS]; /* When each check was sent, answered in order. */
static int checks_sent = 0;
static int checks_answered = 0;
static double longest_answer = 0;
static const char *longest_phase = "none";
static const char *phase = "connect";
static timestamp_t next_check = 0;
static int sending_checks = 1;

/* What the worker reported. */
#define MAX_TASKS 128
static int completed[MAX_TASKS];
static int cached[MAX_TASKS];		/* The cache-update of the output of a task arrived. */
static int reported_before_output = 0;	/* A task was reported before the cache-update of its output. */
static int cache_invalid = 0;
static int killed_task = -1;		/* A task killed while its output may be measured. */
static int kill_check = -1;		/* The check sent right after the kill of that task. */
static int reported_after_kill = 0;	/* That task was reported after the worker read its kill. */

static void send_line(const char *text)
{
	if (!worker_lost && link_write(worker_link, text, strlen(text), time(0) + 10) != (ssize_t)strlen(text)) {
		worker_lost = 1;
	}
}

/* Handle one message of the worker, reading the data that follows it. */
static void handle_message(const char *line)
{
	char name[VINE_LINE_MAX];
	int result, exit_code, task_id;
	long long output_length, inline_length, start, end;
	int sandbox_size;
	int length;

	if (!strcmp(line, "alive")) {
		if (checks_answered < checks_sent) {
			double answer = seconds(check_times[checks_answered]);
			if (answer > longest_answer) {
				longest_answer = answer;
				longest_phase = phase;
			}
			checks_answered++;
		}
	} else if (sscanf(line, "complete %d %d %lld %lld %lld %lld %d %d", &result, &exit_code, &output_length, &inline_length, &start, &end, &sandbox_size, &task_id) == 8) {
		if (inline_length > 0) {
			char *output = malloc(inline_length);
			link_read(worker_link, output, inline_length, time(0) + 10);
			free(output);
		}
		if (task_id >= 0 && task_id < MAX_TASKS) {
			completed[task_id] = 1;
			if (task_id >= KILLED_TASKS + 1 && !cached[task_id]) {
				reported_before_output = 1;
			}
			/* The worker answers messages in order, so a report that follows the answer to the check sent after a
			 * kill was written after the worker read the kill. */
			if (task_id == killed_task && checks_answered > kill_check) {
				reported_after_kill = 1;
			}
		}
	} else if (sscanf(line, "cache-update %s", name) == 1) {
		if (sscanf(name, "output-%d", &task_id) == 1 && task_id >= 0 && task_id < MAX_TASKS) {
			cached[task_id] = 1;
		}
	} else if (sscanf(line, "cache-invalid %s %d", name, &length) == 2) {
		char *message = malloc(length + 1);
		link_read(worker_link, message, length, time(0) + 10);
		message[length] = 0;
		printf("cache-invalid %s: %s\n", name, message);
		free(message);
		cache_invalid++;
	}
}

/* Run the fake manager for the given time, or until the condition holds: send a check every 100 ms and handle what the
 * worker sends meanwhile. */
#define SERVE_UNTIL(cond, limit) \
	do { \
		timestamp_t serve_start = timestamp_get(); \
		while (!(cond) && seconds(serve_start) < (limit) && !worker_lost) { \
			serve_step(); \
		} \
	} while (0)

static void send_check(void)
{
	timestamp_t now = timestamp_get();
	if (checks_sent < MAX_CHECKS) {
		check_times[checks_sent++] = now;
		send_line("check\n");
	}
	next_check = now + CHECK_INTERVAL;
}

static void serve_step(void)
{
	timestamp_t now = timestamp_get();
	if (sending_checks && now >= next_check) {
		send_check();
	}
	timestamp_t wait = next_check > now ? next_check - now : 0;
	if (link_buffer_empty(worker_link) && !link_usleep(worker_link, wait, 1, 0)) {
		return;
	}
	char line[VINE_LINE_MAX];
	do {
		if (!link_readline(worker_link, line, sizeof(line), time(0) + 10)) {
			worker_lost = 1;
			return;
		}
		handle_message(line);
	} while (!link_buffer_empty(worker_link));
}

static void send_task(int task_id, const char *command, const char *output)
{
	char *text = string_format("task %d\ncmd %zu\n%scores 1\nmemory 1\ndisk 1000\n", task_id, strlen(command), command);
	send_line(text);
	free(text);
	if (output) {
		text = string_format("outfile output-%d %s 0\n", task_id, output);
		send_line(text);
		free(text);
	}
	send_line("end\n");
}

/* The command of a task that writes a directory of many empty files and then a marker file. */
static char *output_command(const char *marker, int entries)
{
	return string_format("mkdir out && cd out && seq %d | xargs touch && touch %s", entries, marker);
}

static int directory_is_empty(const char *path)
{
	DIR *dir = opendir(path);
	if (!dir) {
		return 1;
	}
	int empty = 1;
	struct dirent *d;
	while ((d = readdir(dir))) {
		if (strcmp(d->d_name, ".") && strcmp(d->d_name, "..")) {
			empty = 0;
			break;
		}
	}
	closedir(dir);
	return empty;
}

static int exists(const char *path)
{
	struct stat info;
	return stat(path, &info) == 0;
}

/* Whether a process other than the given one remains in its session. */
static int session_has_others(pid_t sid)
{
	DIR *dir = opendir("/proc");
	if (!dir) {
		return 0;
	}
	int found = 0;
	struct dirent *d;
	while ((d = readdir(dir))) {
		pid_t pid = atoi(d->d_name);
		if (pid <= 0 || pid == sid) {
			continue;
		}
		if (getsid(pid) == sid) {
			found = 1;
		}
	}
	closedir(dir);
	return found;
}

static void report_phase(const char *name)
{
	printf("%s: %d checks answered of %d, longest answer %.3f s (%s)\n", name, checks_answered, checks_sent, longest_answer, longest_phase);
	fflush(stdout);
}

int main(int argc, char **argv)
{
	const char *binary = argc > 1 ? argv[1] : "../src/worker/vine_worker";
	int port = argc > 2 ? atoi(argv[2]) : 0;
	const char *tmp = getenv("TMPDIR") ? getenv("TMPDIR") : "/tmp";

	struct link *listener = link_serve(port);
	if (!listener) {
		printf("FAIL: cannot listen on port %d\n", port);
		return 1;
	}
	char address[LINK_ADDRESS_MAX];
	link_address_local(listener, address, &port);

	char *workspace = string_format("%s/worker", tmp);
	char port_text[16];
	snprintf(port_text, sizeof(port_text), "%d", port);
	pid_t worker = fork();
	if (worker == 0) {
		setsid();
		int null = open("/dev/null", O_WRONLY);
		dup2(null, 1);
		dup2(null, 2);
		execl(binary, binary, "--cores", "64", "--memory", "64000", "--disk", "50000", "--timeout", "120", "--workspace", workspace, "localhost", port_text, (char *)0);
		_exit(127);
	}

	worker_link = link_accept(listener, time(0) + 30);
	CHECK("the worker connects", worker_link != NULL);
	if (!worker_link) {
		kill(-worker, SIGKILL);
		waitpid(worker, NULL, 0);
		return 1;
	}
	char *text;

	phase = "idle";
	SERVE_UNTIL(0, 1.5);
	report_phase(phase);

	timestamp_t start;

	/* Tasks killed 0.3 s after they are sent. */
	phase = "killed tasks";
	for (int i = 1; i <= KILLED_TASKS; i++) {
		send_task(i, "sleep 30", NULL);
	}
	SERVE_UNTIL(0, 0.3);
	for (int i = 1; i <= KILLED_TASKS; i++) {
		char line[64];
		snprintf(line, sizeof(line), "kill %d\n", i);
		send_line(line);
	}
	SERVE_UNTIL(0, 1.5);
	int reported = 0;
	for (int i = 1; i <= KILLED_TASKS; i++) {
		reported += completed[i];
	}
	CHECK("killed tasks are not reported", reported == 0);
	report_phase(phase);

	/* A task with a directory output of many files completes after the cache-update of its output. */
	phase = "directory output";
	int normal = KILLED_TASKS + 1;
	char *marker = string_format("%s/marker.%d", tmp, normal);
	char *command = output_command(marker, ENTRIES);
	send_task(normal, command, "out");
	free(command);
	SERVE_UNTIL(exists(marker), 120);
	start = timestamp_get();
	SERVE_UNTIL(completed[normal], 120);
	printf("the output was measured and reported %.2f s after the task wrote it\n", seconds(start));
	CHECK("a task with a directory output completes", completed[normal]);
	CHECK("no task is reported before the cache-update of its output", !reported_before_output);
	report_phase(phase);
	free(marker);

	/* The output goes to the trash, which the worker empties in pieces. */
	phase = "output unlink";
	char *cached_output = string_format("%s/cache/output-%d", workspace, normal);
	char *trash = string_format("%s/trash", workspace);
	text = string_format("unlink output-%d\n", normal);
	send_line(text);
	free(text);
	start = timestamp_get();
	SERVE_UNTIL(!exists(cached_output) && directory_is_empty(trash), 120);
	printf("the output was deleted after %.1f s\n", seconds(start));
	CHECK("an unlinked directory output is deleted", !exists(cached_output) && directory_is_empty(trash));
	report_phase(phase);
	free(cached_output);
	free(trash);

	/* A task killed while its output is measured is not reported. The worker may report it before it reads the kill,
	 * when the measurement ends within the round. */
	phase = "killed while measured";
	int killed = KILLED_TASKS + 2;
	marker = string_format("%s/marker.%d", tmp, killed);
	command = output_command(marker, LONG_ENTRIES);
	send_task(killed, command, "out");
	free(command);
	SERVE_UNTIL(exists(marker), 120);
	text = string_format("kill %d\n", killed);
	killed_task = killed;
	kill_check = checks_sent;
	send_line(text);
	send_check();
	free(text);
	SERVE_UNTIL(0, 1.5);
	printf("the killed task was %s\n", completed[killed] ? "reported before the worker read the kill" : "not reported");
	CHECK("a task is not reported after the worker read its kill", !reported_after_kill);
	report_phase(phase);
	free(marker);

	/* An exit while the output of a task is measured. */
	phase = "exit while measured";
	int ended = KILLED_TASKS + 3;
	marker = string_format("%s/marker.%d", tmp, ended);
	command = output_command(marker, LONG_ENTRIES);
	send_task(ended, command, "out");
	free(command);
	SERVE_UNTIL(exists(marker), 120);
	send_line("exit\n");
	sending_checks = 0;
	SERVE_UNTIL(checks_answered == checks_sent, 5);
	free(marker);
	report_phase(phase);
	CHECK("every check before the exit is answered", checks_answered == checks_sent);
	CHECK("no answer took longer than 2 s", longest_answer < LONGEST_ANSWER);

	int status = -1;
	start = timestamp_get();
	while (seconds(start) < 30) {
		if (waitpid(worker, &status, WNOHANG) == worker) {
			break;
		}
		usleep(50000);
	}
	printf("the worker ended %.1f s after the exit with status %d\n", seconds(start), status);
	CHECK("the worker exits cleanly", WIFEXITED(status) && WEXITSTATUS(status) == 0);
	usleep(500000);
	CHECK("the worker leaves no process behind", !session_has_others(worker));

	kill(-worker, SIGKILL);
	waitpid(worker, NULL, 0);
	link_close(worker_link);

	link_close(listener);
	free(workspace);

	printf("%s\n", passed ? "ALL PASSED" : "SOME FAILED");
	return passed ? 0 : 1;
}

/* vim: set noexpandtab tabstop=8: */
