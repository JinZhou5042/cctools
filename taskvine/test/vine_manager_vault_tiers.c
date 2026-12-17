/*
Copyright (C) 2026 The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

/*
Checks the lower tiers of the manager's vault.

With one unlimited lower tier: a checkpoint that the vault limit leaves no room for, and that is smaller than the largest
checkpoint in the vault directory, is refused with BUSY while that entry, and no other, is copied to the lower tier.
After the copy the entry is a link with the same content, a reader that opened it before reads it to the end, and the
smaller file enters the vault directory. A file as large as the largest entry goes to the lower tier itself. An entry
removed during its copy leaves no file behind. A new worker reads a displaced entry through the data port. Once the
tier's directory fails eight times in a row, the vault stops using it with one notice and refuses with FULL.

With two lower tiers, a bounded one and an unlimited one: a newcomer to the vault directory displaces an entry to tier 1,
which first displaces its own largest entry to tier 2, so the chain completes from the bottom up over repeated requests.
Deleting the manager removes the run directories. The limit of every bounded tier is checked at every step.

Usage: vine_manager_vault_tiers <worker scratch directory> <tier 1 directory> <tier 2 directory> <worker binary>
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

/* Run the manager until no displacement out of any tier is in progress. */
static void wait_for_displacements(void)
{
	time_t stop = time(0) + 60;
	while ((T(0).displacing > 0 || (vine_manager_data_service_vault_tiers(m->ds) > 2 && T(1).displacing > 0)) && time(0) < stop) {
		step(1);
	}
}

static struct vine_manager *create_manager(void)
{
	m = vine_create(0);
	if (!m) {
		fprintf(stderr, "FAIL: could not create the manager\n");
		failures++;
		return NULL;
	}
	vine_tune(m, "transient-error-interval", 1);
	vine_manager_data_service_vault_set_limit(m->ds, 8 * MB);
	return m;
}

static void check_one_tier(const char *scratch, const char *lower)
{
	if (!create_manager()) {
		return;
	}
	CHECK(vine_add_vault_tier(m, lower, 0, 0), "an unlimited tier is added below an 8 MB vault");
	char *run = find_run_directory(lower);

	pid_t worker = start_worker(scratch, "worker-1");
	struct vine_file *l1 = make_file(3 * MB);
	struct vine_file *l2 = make_file(4 * MB);
	struct vine_file *n1 = make_file(2 * MB);
	struct vine_file *n2 = make_file(2 * MB);
	struct vine_file *equal = make_file(3 * MB);
	struct vine_file *big = make_file(48 * MB);
	struct vine_file *little = make_file(4 * MB);
	if (failures) {
		stop_worker(worker);
		return;
	}

	/* The victim is the largest regular checkpoint of the vault directory. */
	int reported;
	CHECK(checkpoint(l1, &reported) == VINE_CHECKPOINT_ADMITTED && reported == 1 && checkpoint(l2, &reported) == VINE_CHECKPOINT_ADMITTED && reported == 1, "checkpoints of 3 MB and 4 MB enter the vault directory");
	CHECK(vault_kind(l1) == 'f' && vault_kind(l2) == 'f' && T(0).bytes == 7 * MB, "both are files there");
	char *l2_sum = vault_checksum(l2);
	char *l2_path = vine_manager_data_service_vault_path(m, l2);
	int reader = open(l2_path, O_RDONLY);
	char *held = malloc(4 * MB);
	CHECK(reader >= 0 && read(reader, held, 4096) == 4096, "a reader opens the 4 MB entry and reads its start");

	CHECK(checkpoint(n1, &reported) == VINE_CHECKPOINT_BUSY, "a 2 MB checkpoint that does not fit is refused with BUSY");
	CHECK(T(0).evicting == 4 * MB && T(0).bytes == 7 * MB && T(1).bytes == 0, "the 4 MB entry, the largest, is being displaced");
	CHECK(checkpoint(n1, &reported) == VINE_CHECKPOINT_BUSY && checkpoint(n2, &reported) == VINE_CHECKPOINT_BUSY && T(0).evicting == 4 * MB && T(0).reserved == 0, "requests during the copy are refused with BUSY and choose no second victim");
	wait_for_displacements();
	CHECK(T(0).displaced_entries == 1 && T(0).displaced_bytes == 4 * MB && T(1).bytes == 4 * MB && T(1).entries == 1 && T(0).bytes == 3 * MB && T(0).evicting == 0, "the displacement moved 4 MB to the lower tier");
	CHECK(links_into(l2, run) && vault_kind(l1) == 'f' && count_tree(run) == 1, "the 4 MB entry is a link to the one file of the run directory, and the 3 MB entry stayed");
	char *l2_sum_after = vault_checksum(l2);
	CHECK(l2_sum && l2_sum_after && !strcmp(l2_sum, l2_sum_after), "its content is unchanged");
	free(l2_sum_after);
	int64_t rest = 0;
	ssize_t piece;
	while ((piece = read(reader, held + 4096 + rest, 4 * MB - 4096 - rest)) > 0) {
		rest += piece;
	}
	CHECK(rest == 4 * MB - 4096, "the reader that held the old file reads it to the end");
	close(reader);
	free(held);
	free(l2_path);
	CHECK(checkpoint(n1, &reported) == VINE_CHECKPOINT_ADMITTED && reported == 1 && vault_kind(n1) == 'f', "the 2 MB checkpoint, requested again, enters the vault directory");
	CHECK(checkpoint(n2, &reported) == VINE_CHECKPOINT_ADMITTED && reported == 1 && vault_kind(n2) == 'f' && T(0).bytes == 7 * MB, "and so does the second, which fits now");

	/* Equal sizes: the new file goes down, and the entry of its size stays. */
	CHECK(checkpoint(equal, &reported) == VINE_CHECKPOINT_ADMITTED && reported == 1 && links_into(equal, run) && vault_kind(l1) == 'f' && T(0).displaced_entries == 1, "a 3 MB checkpoint, as large as the largest entry, goes to the lower tier itself");

	/* An entry removed while it is copied. */
	vine_prune_file(m, l1);
	vine_prune_file(m, n1);
	vine_prune_file(m, n2);
	settle();
	vine_manager_data_service_vault_set_limit(m->ds, 50 * MB);
	CHECK(checkpoint(big, &reported) == VINE_CHECKPOINT_ADMITTED && reported == 1 && vault_kind(big) == 'f', "a 48 MB checkpoint enters the vault directory under a 50 MB limit");
	int files_before = count_tree(run);
	CHECK(checkpoint(little, &reported) == VINE_CHECKPOINT_BUSY && T(0).evicting == 48 * MB, "a 4 MB checkpoint starts its displacement");
	char *big_path = vine_manager_data_service_vault_path(m, big);
	vine_prune_file(m, big);
	CHECK(T(0).evicting == 0 && T(0).bytes == 0 && !vine_manager_data_service_vault_contains(m, big), "removing the entry during the copy returns its bytes at once");
	settle();
	CHECK(count_tree(run) == files_before && access(big_path, F_OK) != 0 && log_count("displacement cancelled") == 1, "the cancelled copy leaves no file and no link");
	free(big_path);
	CHECK(checkpoint(little, &reported) == VINE_CHECKPOINT_ADMITTED && reported == 1 && vault_kind(little) == 'f', "the 4 MB checkpoint, requested again, enters the vault directory");

	/* The worker that holds every file is lost. A new worker reads the displaced entry from the vault. */
	stop_worker(worker);
	wait_for_no_workers();
	worker = start_worker(scratch, "worker-2");
	int hits;
	char *output = read_with(l2, "md5sum < in", &hits);
	CHECK(output && l2_sum && !strcmp(output, l2_sum) && hits == 1, "a new worker reads the displaced entry from the vault with its content");
	free(output);
	free(l2_sum);

	/* A failing lower tier: one failed displacement and seven failed receives, eight failures in a row. */
	struct vine_file *victim = make_file(6 * MB);
	struct vine_file *newcomer = make_file(1 * MB);
	struct vine_file *beyond[8];
	for (int i = 0; i < 8; i++) {
		beyond[i] = make_file(9 * MB);
	}
	if (failures) {
		stop_worker(worker);
		return;
	}
	vine_manager_data_service_vault_set_limit(m->ds, 4 * MB + 6 * MB + MB / 2);
	CHECK(checkpoint(victim, &reported) == VINE_CHECKPOINT_ADMITTED && reported == 1 && vault_kind(victim) == 'f', "a 6 MB checkpoint enters the vault directory");
	char *command = string_format("chmod 0500 '%s'/??", run);
	CHECK(system(command) == 0, "the run directory of the lower tier is made unwritable");
	free(command);
	CHECK(checkpoint(newcomer, &reported) == VINE_CHECKPOINT_BUSY && T(0).evicting == 6 * MB, "a 1 MB checkpoint starts a displacement");
	wait_for_displacements();
	settle();
	CHECK(T(0).displacements_failed == 1 && vault_kind(victim) == 'f' && T(1).state == 1, "the displacement fails, and its entry stays in the vault directory");
	int admitted = 0, failed = 0;
	for (int i = 0; i < 7; i++) {
		if (checkpoint(beyond[i], &reported) == VINE_CHECKPOINT_ADMITTED) {
			admitted++;
			failed += reported == 0;
		}
	}
	CHECK(admitted == 7 && failed == 7, "seven 9 MB checkpoints into the lower tier are admitted and fail (%d admitted, %d failed)", admitted, failed);
	CHECK(T(1).state == -1 && log_count("so the vault stops using it") == 1, "after eight failures in a row the vault stops using the tier, with one notice");
	CHECK(checkpoint(beyond[7], &reported) == VINE_CHECKPOINT_FULL && checkpoint(newcomer, &reported) == VINE_CHECKPOINT_FULL, "checkpoints that do not fit are refused with FULL from then on");
	command = string_format("chmod 0700 '%s'/??", run);
	int restored = system(command) == 0;
	char *readable = vault_checksum(l2);
	CHECK(restored && readable && strlen(readable) > 0 && T(1).entries == 2, "the entries that the tier holds stay");
	free(readable);
	free(command);
	CHECK(count_tree(run) == 2, "the failures left no file in the run directory (%d files)", count_tree(run));
	CHECK(limit_exceeded == 0, "memory and the vault directory never exceeded the limit (%lld checks)", (long long)steps_checked);

	stop_worker(worker);
	vine_delete(m);
	m = NULL;
	CHECK(access(run, F_OK) != 0, "deleting the manager removes the run directory");
	free(run);
}

static void check_chain(const char *scratch, const char *middle, const char *lower)
{
	limit_exceeded = 0;
	steps_checked = 0;
	if (!create_manager()) {
		return;
	}
	CHECK(vine_add_vault_tier(m, middle, 40 * MB, 0) && vine_add_vault_tier(m, lower, 0, 0), "chain: a 40 MB tier and an unlimited one are added below an 8 MB vault");
	errno = 0;
	CHECK(!vine_add_vault_tier(m, middle, 0, 0) && errno == EINVAL, "chain: no tier is added below an unlimited one");
	char *run1 = find_run_directory(middle);
	char *run2 = find_run_directory(lower);

	pid_t worker = start_worker(scratch, "worker-3");
	struct vine_file *a = make_file(6 * MB);
	struct vine_file *p = make_file(30 * MB);
	struct vine_file *b = make_file(5 * MB);
	struct vine_file *d = make_file(4 * MB);
	if (failures) {
		stop_worker(worker);
		return;
	}
	int reported;
	CHECK(checkpoint(a, &reported) == VINE_CHECKPOINT_ADMITTED && reported == 1 && vault_kind(a) == 'f', "chain: a 6 MB checkpoint enters the vault directory");
	CHECK(checkpoint(p, &reported) == VINE_CHECKPOINT_ADMITTED && reported == 1 && links_into(p, run1) && T(1).bytes == 30 * MB, "chain: a 30 MB checkpoint, larger than it, is received into tier 1");
	CHECK(checkpoint(b, &reported) == VINE_CHECKPOINT_BUSY && T(0).evicting == 6 * MB && T(1).reserved == 6 * MB, "chain: a 5 MB checkpoint displaces the 6 MB entry to tier 1");
	wait_for_displacements();
	CHECK(checkpoint(b, &reported) == VINE_CHECKPOINT_ADMITTED && reported == 1 && vault_kind(b) == 'f' && links_into(a, run1) && T(1).bytes == 36 * MB, "chain: the 5 MB checkpoint, requested again, enters the vault directory");

	/* Tier 0 holds 5 of 8 MB, tier 1 holds 36 of 40 MB. */
	char *p_sum = vault_checksum(p);
	CHECK(checkpoint(d, &reported) == VINE_CHECKPOINT_BUSY && T(1).evicting == 30 * MB && T(2).reserved == 30 * MB && T(0).evicting == 0, "chain: a 4 MB checkpoint makes tier 1 first displace its own largest entry to tier 2");
	wait_for_displacements();
	CHECK(links_into(p, run2) && T(1).bytes == 6 * MB && T(2).bytes == 30 * MB && T(1).displaced_entries == 1, "chain: the 30 MB entry moved from tier 1 to tier 2");
	CHECK(checkpoint(d, &reported) == VINE_CHECKPOINT_BUSY && T(0).evicting == 5 * MB && T(1).reserved == 5 * MB, "chain: the request, made again, displaces the 5 MB entry to tier 1");
	wait_for_displacements();
	CHECK(checkpoint(d, &reported) == VINE_CHECKPOINT_ADMITTED && reported == 1 && vault_kind(d) == 'f' && links_into(b, run1), "chain: the 4 MB checkpoint, requested a third time, enters the vault directory");
	settle();
	char *sum = vault_checksum(p);
	CHECK(sum && p_sum && !strcmp(sum, p_sum) && count_tree(run1) == 2 && count_tree(run2) == 1, "chain: the entry that moved twice has its content, and the old copy in tier 1 was deleted");
	free(sum);
	free(p_sum);
	CHECK(log_count("tier=1 tier_used=") > 0 && log_count("displaced from tier 1 to tier 2") == 1, "chain: the log names the tiers");
	CHECK(limit_exceeded == 0, "chain: no tier ever exceeded its limit (%lld checks)", (long long)steps_checked);

	stop_worker(worker);
	vine_delete(m);
	m = NULL;
	CHECK(access(run1, F_OK) != 0 && access(run2, F_OK) != 0 && access(middle, F_OK) == 0, "chain: deleting the manager removes both run directories");
	free(run1);
	free(run2);
}

int main(int argc, char *argv[])
{
	if (argc != 5) {
		fprintf(stderr, "usage: %s <worker scratch directory> <tier 1 directory> <tier 2 directory> <worker binary>\n", argv[0]);
		return 1;
	}
	worker_binary = argv[4];
	check_one_tier(argv[1], argv[2]);
	check_chain(argv[1], argv[2], argv[3]);
	fprintf(stderr, failures ? "FAIL\n" : "PASS\n");
	return failures ? 1 : 0;
}
