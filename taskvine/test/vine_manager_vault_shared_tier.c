/*
Copyright (C) 2026 The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

/*
Checks the shared tier of the manager's vault (vine_add_vault_tier() with shared set), which workers write themselves.

A checkpoint below 64 KiB comes inline into memory, one below 1 MiB is received into the vault directory, a 2 MiB one
is stored by its worker into the shared tier with a link at its vault path and no receive by the manager, and a 4 MiB
one that the shared tier's 5 MiB limit leaves no room for is refused with FULL and not received by the manager. After
the worker is killed, a new worker reads the shared entry from its path (file://), not through the data port, with the
same content. Pruning deletes the shared file, after which the 4 MiB checkpoint, asked again, is stored. Deleting the
manager removes the run directory.
When the tiers of the manager are full, checkpoints below 1 MiB, inline or not, are stored in the shared tier instead
of being refused, and FULL is returned only once the shared tier is full too.

Usage: vine_manager_vault_shared_tier <worker scratch directory> <shared directory> <worker binary>
*/

#include "taskvine.h"
#include "vine_file.h"
#include "vine_manager.h"
#include "vine_manager_data_service.h"
#include "vine_task.h"

#include "hash_table.h"
#include "stringtools.h"
#include "xxmalloc.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define MB ((int64_t)1 << 20)

static struct vine_manager *m;
static const char *worker_binary;
static int failures = 0;
static int64_t limit_exceeded = 0;
static int64_t steps_checked = 0;

#define CHECK(condition, ...) \
	do { \
		if (!(condition)) { \
			fprintf(stderr, "FAIL: "); \
			failures++; \
		} else { \
			fprintf(stderr, "ok: "); \
		} \
		fprintf(stderr, __VA_ARGS__); \
		fprintf(stderr, "\n"); \
	} while (0)

/* The statistics of one tier: zero is memory and the vault directory, and the lower tiers follow in order. */
static struct vine_manager_data_service_tier_stats T(int tier) {
	struct vine_manager_data_service_tier_stats stats;
	vine_manager_data_service_vault_get_tier_stats(m->ds, tier, &stats);
	return stats;
}

/* Check that no tier holds and reserves more than its limit, which must hold at every moment, in every tier. */
static void
check_limit(void)
{
	steps_checked++;
	for (int k = 0; k < vine_manager_data_service_vault_tiers(m->ds); k++) {
		struct vine_manager_data_service_tier_stats s = T(k);
		if (s.limit > 0 && s.bytes + s.reserved > s.limit) {
			limit_exceeded++;
			fprintf(stderr, "limit exceeded in tier %d: %lld bytes + %lld reserved > %lld\n", k, (long long)s.bytes, (long long)s.reserved, (long long)s.limit);
		}
		if (s.bytes < 0 || s.reserved < 0 || s.entries < 0 || s.evicting < 0 || s.evicting > s.bytes) {
			limit_exceeded++;
			fprintf(stderr, "inconsistent counters in tier %d\n", k);
		}
	}
}

/* Run one step of the manager and check the limits before and after it. */
static struct vine_task *step(int seconds)
{
	check_limit();
	struct vine_task *t = vine_wait(m, seconds);
	check_limit();
	return t;
}

static pid_t start_worker(const char *scratch, const char *name)
{
	pid_t pid = fork();
	if (pid == 0) {
		setsid();
		/* The port range is the manager's. The worker takes any free port for its transfers. */
		unsetenv("TCP_LOW_PORT");
		unsetenv("TCP_HIGH_PORT");
		int null = open("/dev/null", O_WRONLY);
		dup2(null, 1);
		dup2(null, 2);
		char port[16];
		snprintf(port, sizeof(port), "%d", vine_port(m));
		char *workdir = string_format("--workdir=%s/%s", scratch, name);
		execl(worker_binary, "vine_worker", "--cores=1", "--disk=2000", "--memory=1000", "--timeout=120", workdir, "localhost", port, (char *)NULL);
		_exit(127);
	}
	return pid;
}

static void stop_worker(pid_t pid)
{
	kill(-pid, SIGKILL);
	waitpid(pid, NULL, 0);
}

static void wait_for_no_workers(void)
{
	time_t stop = time(0) + 30;
	while (hash_table_size(m->worker_table) > 0 && time(0) < stop) {
		step(1);
	}
}

static struct vine_task *wait_for(struct vine_task *task, int seconds)
{
	time_t stop = time(0) + seconds;
	while (time(0) < stop) {
		if (step(1) == task) {
			return task;
		}
	}
	return NULL;
}

/* Make a temporary regular file of the given number of random bytes with a task. Return NULL when the task failed. */
static struct vine_file *make_file(int64_t bytes)
{
	char *command = string_format("head -c %lld /dev/urandom > out", (long long)bytes);
	struct vine_file *f = vine_declare_temp(m);
	struct vine_task *t = vine_task_create(command);
	free(command);
	vine_task_add_output(t, f, "out", 0);
	vine_submit(m, t);
	int done = wait_for(t, 60) && vine_task_get_result(t) == VINE_RESULT_SUCCESS && vine_task_get_exit_code(t) == 0;
	vine_task_delete(t);
	if (!done) {
		fprintf(stderr, "FAIL: could not make a temporary file of %lld bytes\n", (long long)bytes);
		failures++;
		return NULL;
	}
	return f;
}

/* The latest result reported for a checkpoint request: 2 until reported. */
struct outcome {
	int result;
};

static void record_outcome(void *argument, struct vine_file *file, int result)
{
	((struct outcome *)argument)->result = result;
}

/* Request a checkpoint and wait for its result. Return the admission result, and the reported result in *reported. */
static vine_manager_checkpoint_result_t checkpoint(struct vine_file *f, int *reported)
{
	struct outcome o = {2};
	check_limit();
	vine_manager_checkpoint_result_t admitted = vine_manager_data_service_checkpoint(m, f, record_outcome, &o);
	check_limit();
	time_t stop = time(0) + 60;
	while (admitted == VINE_CHECKPOINT_ADMITTED && o.result == 2 && time(0) < stop) {
		step(1);
	}
	*reported = o.result;
	return admitted;
}

/* Return 'l' for a link, 'f' for a regular file at the vault path of the file, or '-' for none. */
static char vault_kind(struct vine_file *f)
{
	char *path = vine_manager_data_service_vault_path(m, f);
	struct stat info;
	char kind = '-';
	if (path && lstat(path, &info) == 0) {
		kind = S_ISLNK(info.st_mode) ? 'l' : (S_ISREG(info.st_mode) ? 'f' : '?');
	}
	free(path);
	return kind;
}

/* Return the md5sum output of the file at the vault path of f, read on the manager, or NULL. */
static char *vault_checksum(struct vine_file *f)
{
	char *path = vine_manager_data_service_vault_path(m, f);
	if (!path) {
		return NULL;
	}
	char *command = string_format("md5sum < '%s'", path);
	FILE *stream = popen(command, "r");
	char line[256] = "";
	if (stream) {
		if (!fgets(line, sizeof(line), stream)) {
			line[0] = 0;
		}
		pclose(stream);
	}
	free(command);
	free(path);
	return xxstrdup(line);
}

/* Count the files below a run directory, apart from its subdirectories. */
static int count_tree(const char *path)
{
	DIR *dir = opendir(path);
	if (!dir) {
		return 0;
	}
	int count = 0;
	struct dirent *d;
	while ((d = readdir(dir))) {
		if (!strcmp(d->d_name, ".") || !strcmp(d->d_name, "..")) {
			continue;
		}
		char *sub = string_format("%s/%s", path, d->d_name);
		struct stat info;
		if (lstat(sub, &info) == 0 && S_ISDIR(info.st_mode) && strlen(d->d_name) == 2) {
			count += count_tree(sub);
		} else {
			count++;
		}
		free(sub);
	}
	closedir(dir);
	return count;
}

/* Return the newly allocated path of the run directory inside the directory of a tier, or NULL when there is none. */
static char *find_run_directory(const char *directory)
{
	DIR *dir = opendir(directory);
	char *run = NULL;
	struct dirent *d;
	while (dir && (d = readdir(dir))) {
		if (!strncmp(d->d_name, "vine-vault-", 11)) {
			free(run);
			run = string_format("%s/%s", directory, d->d_name);
		}
	}
	if (dir) {
		closedir(dir);
	}
	return run;
}

/* Return non-zero when the vault path of the file is a link into the run directory. */
static int links_into(struct vine_file *f, const char *run)
{
	char *path = vine_manager_data_service_vault_path(m, f);
	char target[PATH_MAX] = "";
	ssize_t length = path ? readlink(path, target, sizeof(target) - 1) : -1;
	free(path);
	return length > 0 && run && !strncmp(target, run, strlen(run)) && target[strlen(run)] == '/';
}

/* Run the manager until no tier moves, receives, or deletes anything, and a few steps more. */
static void settle(void)
{
	time_t stop = time(0) + 30;
	for (int quiet = 0; quiet < 3 && time(0) < stop;) {
		step(1);
		usleep(50000);
		int busy = 0;
		for (int k = 0; k < vine_manager_data_service_vault_tiers(m->ds); k++) {
			struct vine_manager_data_service_tier_stats s = T(k);
			busy += s.removal_entries != 0 || s.evicting != 0 || s.displacing != 0 || s.reserved != 0;
		}
		quiet = busy ? 0 : quiet + 1;
	}
}

/* Count the lines of the debug log that contain the text. */
static int log_count(const char *needle)
{
	char *path = vine_get_path_log(m, "debug");
	FILE *stream = fopen(path, "r");
	int hits = 0;
	char line[8192];
	while (stream && fgets(line, sizeof(line), stream)) {
		if (strstr(line, needle)) {
			hits++;
		}
	}
	if (stream) {
		fclose(stream);
	}
	free(path);
	return hits;
}

/* Run a command that reads f as "in", and return its output, or NULL when it failed. Set hits to the times the task
 * took a file from the vault. */
static char *read_with(struct vine_file *f, const char *command, int *hits)
{
	struct vine_task *t = vine_task_create(command);
	vine_task_add_input(t, f, "in", 0);
	vine_submit(m, t);
	char *output = NULL;
	if (wait_for(t, 60) && vine_task_get_result(t) == VINE_RESULT_SUCCESS && vine_task_get_exit_code(t) == 0) {
		output = xxstrdup(vine_task_get_stdout(t) ? vine_task_get_stdout(t) : "");
	}
	char *needle = string_format("vault hit: task %d ", t->task_id);
	*hits = log_count(needle);
	free(needle);
	vine_task_delete(t);
	return output;
}

/* The tiers of the Manager are full: smaller checkpoints go to the shared tier, and FULL only when it is full too. */
static void run_manager_full(const char *scratch, const char *shared)
{
	limit_exceeded = 0;
	steps_checked = 0;
	m = vine_create(0);
	if (!m) {
		fprintf(stderr, "FAIL: could not create the manager\n");
		failures++;
		return;
	}
	vine_tune(m, "transient-error-interval", 1);
	vine_manager_data_service_vault_set_limit(m->ds, 600 * 1024);
	CHECK(vine_add_vault_tier(m, shared, 1 * MB, 1), "full: a shared tier with a 1 MiB limit below a 600 KiB vault");
	char *run = find_run_directory(shared);
	pid_t worker = start_worker(scratch, "worker-3");
	struct vine_file *a = make_file(512 * 1024);
	struct vine_file *b = make_file(512 * 1024);
	struct vine_file *c = make_file(48 * 1024);
	struct vine_file *d = make_file(48 * 1024);
	struct vine_file *e = make_file(512 * 1024);
	if (!a || !b || !c || !d || !e) {
		stop_worker(worker);
		return;
	}
	int reported;
	CHECK(checkpoint(a, &reported) == VINE_CHECKPOINT_ADMITTED && reported == 1 && vault_kind(a) == 'f', "full: a 512 KiB checkpoint that fits is received into the vault directory");
	CHECK(checkpoint(b, &reported) == VINE_CHECKPOINT_ADMITTED && reported == 1 && links_into(b, run) && T(1).bytes == 512 * 1024, "full: a second one, which the vault has no room for, is stored in the shared tier");
	CHECK(checkpoint(c, &reported) == VINE_CHECKPOINT_ADMITTED && reported == 1 && T(0).memory_entries == 1, "full: a 48 KiB checkpoint that fits comes inline into memory");
	CHECK(checkpoint(d, &reported) == VINE_CHECKPOINT_ADMITTED && reported == 1 && links_into(d, run) && T(1).entries == 2, "full: another 48 KiB one, which the vault has no room for, is stored in the shared tier");
	CHECK(checkpoint(e, &reported) == VINE_CHECKPOINT_FULL && T(1).entries == 2, "full: a 512 KiB one that neither the vault nor the shared tier has room for is refused with FULL");
	CHECK(log_count("store=1") == 2, "full: two stores (%d)", log_count("store=1"));
	stop_worker(worker);
	vine_delete(m);
	m = NULL;
	CHECK(run && access(run, F_OK) != 0, "full: deleting the Manager removes the run directory");
	free(run);
	CHECK(limit_exceeded == 0, "full: no tier exceeded its limit (%lld checks)", (long long)steps_checked);
}

int main(int argc, char *argv[])
{
	if (argc != 4) {
		fprintf(stderr, "usage: %s <worker scratch directory> <shared directory> <worker binary>\n", argv[0]);
		return 1;
	}
	const char *scratch = argv[1];
	const char *shared = argv[2];
	worker_binary = argv[3];

	m = vine_create(0);
	if (!m) {
		fprintf(stderr, "could not create the manager\n");
		return 1;
	}
	vine_tune(m, "transient-error-interval", 1);
	CHECK(vine_add_vault_tier(m, shared, 5 * MB, 1), "a shared tier with a 5 MiB limit is added");
	errno = 0;
	CHECK(!vine_add_vault_tier(m, shared, 0, 1) && errno == EINVAL, "a second shared tier is refused with EINVAL");
	char *run = find_run_directory(shared);
	CHECK(run != NULL, "the shared tier has a run directory %s", run ? run : "(none)");

	pid_t worker = start_worker(scratch, "worker-1");
	struct vine_file *tiny = make_file(32 * 1024);
	struct vine_file *mid = make_file(512 * 1024);
	struct vine_file *large = make_file(2 * MB);
	if (failures) {
		stop_worker(worker);
		return 1;
	}
	int hits, reported;
	char *large_sum = read_with(large, "md5sum < in", &hits);

	CHECK(checkpoint(tiny, &reported) == VINE_CHECKPOINT_ADMITTED && reported == 1 && T(0).memory_entries == 1, "a 32 KiB checkpoint comes inline into memory");
	CHECK(checkpoint(mid, &reported) == VINE_CHECKPOINT_ADMITTED && reported == 1 && vault_kind(mid) == 'f' && T(1).entries == 0, "a 512 KiB checkpoint, below 1 MiB, is received into the vault directory");
	char *line = string_format("checkpoint started: %s from ", large->cached_name);
	CHECK(checkpoint(large, &reported) == VINE_CHECKPOINT_ADMITTED && reported == 1 && links_into(large, run) && T(1).bytes == 2 * MB && T(1).entries == 1 && count_tree(run) == 1, "a 2 MiB checkpoint is stored into the shared tier, linked at its vault path");
	CHECK(log_count(line) == 0 && log_count("store=1") == 1, "the Manager received none of it (%d receives, %d stores)", log_count(line), log_count("store=1"));
	free(line);
	CHECK(T(1).shared == 1 && T(1).stored_bytes == 2 * MB && T(1).store_seconds > 0 && T(1).store_rate > 0, "the shared tier reports its write rate (%.0f bytes in %.3f s, %.1f MB/s)", (double)T(1).stored_bytes, T(1).store_seconds, T(1).store_rate / 1e6);
	char *stored_sum = vault_checksum(large);
	CHECK(stored_sum && large_sum && !strcmp(stored_sum, large_sum), "the stored file has the Worker's content");

	stop_worker(worker);
	wait_for_no_workers();
	worker = start_worker(scratch, "worker-2");
	struct vine_task *t = vine_task_create("md5sum < in");
	vine_task_add_input(t, large, "in", 0);
	vine_submit(m, t);
	char *output = NULL;
	if (wait_for(t, 60) && vine_task_get_result(t) == VINE_RESULT_SUCCESS) {
		output = xxstrdup(vine_task_get_stdout(t));
	}
	char *shared_hit = string_format("vault hit in the shared tier: task %d ", t->task_id);
	char *port_hit = string_format("vault hit: task %d ", t->task_id);
	CHECK(output && large_sum && !strcmp(output, large_sum) && log_count(shared_hit) == 1 && log_count(port_hit) == 0, "after the Worker is lost, a new Worker reads the shared entry from its path (%d shared, %d data port)", log_count(shared_hit), log_count(port_hit));
	vine_task_delete(t);
	free(output);
	free(shared_hit);
	free(port_hit);
	free(stored_sum);
	free(large_sum);

	struct vine_file *huge = make_file(4 * MB);
	if (!huge) {
		return 1;
	}
	char *huge_line = string_format("checkpoint started: %s from ", huge->cached_name);
	CHECK(checkpoint(huge, &reported) == VINE_CHECKPOINT_FULL && !vine_manager_data_service_vault_contains(m, huge) && T(0).bytes < 1 * MB && log_count(huge_line) == 0, "a 4 MiB checkpoint that the shared tier has no room for is refused with FULL and stays on its Worker, not received by the Manager");
	vine_prune_file(m, large);
	settle();
	CHECK(count_tree(run) == 0 && T(1).bytes == 0 && T(1).entries == 0, "pruning deletes the shared file");
	CHECK(checkpoint(huge, &reported) == VINE_CHECKPOINT_ADMITTED && reported == 1 && links_into(huge, run) && T(1).bytes == 4 * MB && log_count(huge_line) == 0, "asked again once the room is free, the 4 MiB checkpoint is stored in the shared tier");
	free(huge_line);
	vine_prune_file(m, tiny);
	vine_prune_file(m, mid);
	vine_prune_file(m, huge);
	stop_worker(worker);
	vine_delete(m);
	m = NULL;
	CHECK(access(run, F_OK) != 0 && access(shared, F_OK) == 0, "deleting the Manager removes the run directory and keeps the directory given");
	CHECK(limit_exceeded == 0, "no tier exceeded its limit (%lld checks)", (long long)steps_checked);
	free(run);
	run_manager_full(scratch, shared);
	fprintf(stderr, failures ? "FAIL: %d checks failed\n" : "PASS: every check passed\n", failures);
	return failures ? 1 : 0;
}
