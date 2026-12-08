/*
Copyright (C) 2026 The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

/*
Checks how the vault chooses the source of a large checkpoint among the workers that hold the file. Two workers run on
hosts of their own names (a UTS namespace each) and both hold two 8 MB files and a small one. Transfers to other
workers are recorded directly in the transfer table, so a host stays busy as long as the test wants:
- a checkpoint leaves from the holder whose host sends nothing, also when another worker of the busy host holds
  nothing of the file;
- with both hosts busy, a checkpoint waits (BUSY) and logs it once, and a small file comes inline from either;
- the waiting checkpoint does not wait for a transfer that started after it first waited: once the transfers of one
  host that were in progress then end, it leaves from that host although a newer transfer runs there.
- once hosta's sends of large files took 400 times as long as hostb's (sends recorded in the table and finished as
  successes), hosta is slow: a checkpoint leaves from hostb although both hosts send nothing, a checkpoint that only
  hosta holds leaves from it while it sends nothing and no other checkpoint, and otherwise waits for a moment in which
  it sends nothing, also for transfers that started after its first refusal, until it waited VINE_DATA_SLOW_HOST_WAIT
  (10 s).

Usage: vine_manager_checkpoint_source <worker binary>
*/

#include "taskvine.h"
#include "vine_current_transfers.h"
#include "vine_file.h"
#include "vine_file_replica_table.h"
#include "vine_manager.h"
#include "vine_manager_data_service.h"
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

#define MANAGER_PORT 9251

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

/* Start a worker on a host of its own name, with a feature of the same name. */
static pid_t start_worker(const char *host)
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
		char *command = string_format("hostname %s && exec %s --cores=1 --timeout=120 --feature %s localhost %d", host, worker_binary, host, MANAGER_PORT);
		execlp("unshare", "unshare", "-r", "-u", "sh", "-c", command, (char *)NULL);
		_exit(127);
	}
	return pid;
}

static void stop_worker(pid_t pid)
{
	kill(-pid, SIGKILL);
	waitpid(pid, NULL, 0);
}

/* Finish a recorded transfer as a success, as a cache-update from its destination does. */
static void finish_transfer(char *id)
{
	vine_current_transfers_set_success(m, id);
	vine_current_transfers_remove(m, id);
	free(id);
}

/* Record sends of the file of the given cache name from worker source to worker dest, four at once for the given
 * microseconds, and finish them as successes. */
static void record_sends(struct vine_worker_info *source, struct vine_worker_info *dest, const char *name, useconds_t duration)
{
	char *ids[4];
	for (int i = 0; i < 4; i++) {
		ids[i] = vine_current_transfers_add(m, dest, source, source->transfer_url, name);
	}
	usleep(duration);
	for (int i = 0; i < 4; i++) {
		finish_transfer(ids[i]);
	}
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

static struct vine_worker_info *worker_on(const char *host)
{
	char *key;
	struct vine_worker_info *w;
	HASH_TABLE_ITERATE(m->worker_table, key, w)
	{
		if (!strcmp(w->hostname, host)) {
			return w;
		}
	}
	return NULL;
}

/* Count the workers that reported their hosts and transfer ports. */
static int ready_workers(void)
{
	char *key;
	struct vine_worker_info *w;
	int count = 0;
	HASH_TABLE_ITERATE(m->worker_table, key, w)
	{
		if (strcmp(w->hostname, "unknown") && w->transfer_port_active) {
			count++;
		}
	}
	return count;
}

static int wait_for_workers(int count, int seconds)
{
	time_t stop = time(0) + seconds;
	while (ready_workers() < count && time(0) < stop) {
		vine_wait(m, 1);
	}
	return ready_workers() >= count;
}

/* Run a task on the worker of the given feature, reading or writing the given files under the names one, two, tiny. */
static char *names[3] = {"one", "two", "tiny"};

static int run_on(const char *feature, const char *command, struct vine_file **inputs, int ninputs, struct vine_file **outputs, int noutputs)
{
	struct vine_task *t = vine_task_create(command);
	vine_task_add_feature(t, feature);
	for (int i = 0; i < ninputs; i++) {
		vine_task_add_input(t, inputs[i], names[i], 0);
	}
	for (int i = 0; i < noutputs; i++) {
		vine_task_add_output(t, outputs[i], names[i], 0);
	}
	vine_submit(m, t);
	int ok = wait_for(t, 60) && vine_task_get_result(t) == VINE_RESULT_SUCCESS;
	vine_task_delete(t);
	return ok;
}

int main(int argc, char *argv[])
{
	if (argc != 2) {
		fprintf(stderr, "usage: %s <worker binary>\n", argv[0]);
		return 1;
	}
	worker_binary = argv[1];
	vine_enable_debug_log("checkpoint_source.debug");
	debug_flags_set("vine");
	m = vine_create(MANAGER_PORT);
	if (!m) {
		fprintf(stderr, "could not create the manager\n");
		return 1;
	}
	pid_t a_pid = start_worker("hosta.local");
	pid_t b_pid = start_worker("hostb.local");
	pid_t c_pid = 0;
	CHECK(wait_for_workers(2, 60), "the workers did not connect");
	struct vine_worker_info *a = worker_on("hosta.local");
	struct vine_worker_info *b = worker_on("hostb.local");
	CHECK(a && b, "no workers on hosta and hostb");
	if (!a || !b) {
		goto out;
	}

	struct vine_file *files[3] = {vine_declare_temp(m), vine_declare_temp(m), vine_declare_temp(m)};
	CHECK(run_on("hosta.local", "yes a | head -c 8388608 > one && yes b | head -c 8388608 > two && echo tiny > tiny", NULL, 0, files, 3), "the producer on hosta failed");
	CHECK(run_on("hostb.local", "cat one two tiny > /dev/null", files, 3, NULL, 0), "the reader on hostb failed");
	struct vine_file *one = files[0], *two = files[1], *tiny = files[2];
	CHECK(vine_file_replica_table_lookup(b, one->cached_name) && vine_file_replica_table_lookup(b, two->cached_name), "hostb holds no copies");

	/* A third worker on hosta, which holds nothing, makes its host busy with a transfer to hostb. */
	c_pid = start_worker("hosta.local");
	CHECK(wait_for_workers(3, 60), "the second worker of hosta did not connect");
	struct vine_worker_info *c = NULL;
	char *key;
	struct vine_worker_info *w;
	HASH_TABLE_ITERATE(m->worker_table, key, w)
	{
		if (w != a && w != b) {
			c = w;
		}
	}
	CHECK(c && !strcmp(c->hostname, "hosta.local"), "the third worker is not on hosta");
	if (!c) {
		goto out;
	}
	char *busy_a = vine_current_transfers_add(m, b, c, c->transfer_url, "elsewhere");
	for (int i = 0; i < 3; i++) {
		/* Holders are tried from a random start, so every try must choose hostb. */
		struct outcome outcome = {0, 0};
		vine_manager_checkpoint_result_t result = vine_manager_data_service_checkpoint(m, one, on_checkpoint, &outcome);
		CHECK(result == VINE_CHECKPOINT_ADMITTED, "one: refused (%d) while hostb sends nothing", result);
		CHECK(b->outgoing_checkpoints == 1 && a->outgoing_checkpoints == 0, "one: sent by hosta (%d) instead of hostb (%d)", a->outgoing_checkpoints, b->outgoing_checkpoints);
		pump(&outcome.done, 30);
		CHECK(outcome.value == 1, "one: not checkpointed (%d)", outcome.value);
		vine_undeclare_file(m, one);
		if (i == 2) {
			break;
		}
		/* Make the file again on both hosts. */
		one = vine_declare_temp(m);
		files[0] = one;
		CHECK(run_on("hosta.local", "yes a | head -c 8388608 > one", NULL, 0, files, 1), "the producer on hosta failed");
		CHECK(run_on("hostb.local", "cat one > /dev/null", files, 1, NULL, 0), "the reader on hostb failed");
	}

	/* Both hosts busy: a checkpoint waits, and a small file comes inline. */
	char *busy_b = vine_current_transfers_add(m, a, b, b->transfer_url, "elsewhere");
	struct outcome two_outcome = {0, 0};
	vine_manager_checkpoint_result_t result = vine_manager_data_service_checkpoint(m, two, on_checkpoint, &two_outcome);
	CHECK(result == VINE_CHECKPOINT_BUSY, "two: admitted (%d) while both hosts send", result);
	timestamp_t deferred = two->checkpoint_deferred;
	CHECK(deferred > 0, "two: no time of its first refusal");
	vine_wait(m, 0);
	result = vine_manager_data_service_checkpoint(m, two, on_checkpoint, &two_outcome);
	CHECK(result == VINE_CHECKPOINT_BUSY && two->checkpoint_deferred == deferred, "two: admitted (%d) or its first refusal moved", result);
	struct outcome tiny_outcome = {0, 0};
	result = vine_manager_data_service_checkpoint(m, tiny, on_checkpoint, &tiny_outcome);
	CHECK(result == VINE_CHECKPOINT_ADMITTED, "tiny: refused (%d) while both hosts send", result);
	pump(&tiny_outcome.done, 30);
	CHECK(tiny_outcome.value == 1, "tiny: not checkpointed (%d)", tiny_outcome.value);

	/* A transfer that starts on hosta after the first refusal does not hold the checkpoint back once the one before it
	 * ended there; hostb still sends its older one. */
	usleep(10000);
	char *later_a = vine_current_transfers_add(m, b, c, c->transfer_url, "later");
	result = vine_manager_data_service_checkpoint(m, two, on_checkpoint, &two_outcome);
	CHECK(result == VINE_CHECKPOINT_BUSY, "two: admitted (%d) while the transfers of its first refusal run", result);
	vine_current_transfers_remove(m, busy_a);
	result = vine_manager_data_service_checkpoint(m, two, on_checkpoint, &two_outcome);
	CHECK(result == VINE_CHECKPOINT_ADMITTED, "two: refused (%d) after the transfers of its first refusal ended on hosta", result);
	CHECK(a->outgoing_checkpoints == 1 && b->outgoing_checkpoints == 0, "two: not sent by hosta (%d, %d)", a->outgoing_checkpoints, b->outgoing_checkpoints);
	CHECK(two->checkpoint_deferred == 0, "two: its first refusal was kept after admission");
	pump(&two_outcome.done, 30);
	CHECK(two_outcome.value == 1, "two: not checkpointed (%d)", two_outcome.value);
	vine_undeclare_file(m, two);

	struct vine_file *three = vine_declare_temp(m);
	files[0] = three;
	CHECK(run_on("hosta.local", "yes c | head -c 8388608 > one", NULL, 0, files, 1), "the producer of three failed");
	vine_current_transfers_remove(m, busy_a);
	vine_current_transfers_remove(m, busy_b);
	vine_current_transfers_remove(m, later_a);
	free(busy_a);
	free(busy_b);
	free(later_a);

	/* hosta's sends of 8 MB files take 2 s, hostb's 5 ms. */
	CHECK(!vine_current_transfers_host_is_slow(m, a), "hosta is slow before its slow sends");
	/* The producer of three ran on either worker of hosta. */
	record_sends(vine_file_replica_table_lookup(a, three->cached_name) ? a : c, b, three->cached_name, 2000000);
	CHECK(vine_file_replica_table_lookup(b, three->cached_name) || run_on("hostb.local", "cat one > /dev/null", files, 1, NULL, 0), "the reader of three on hostb failed");
	record_sends(b, a, three->cached_name, 5000);
	CHECK(vine_current_transfers_host_is_slow(m, a), "hosta is not slow");
	CHECK(!vine_current_transfers_host_is_slow(m, b), "hostb is slow");
	CHECK(vine_current_transfers_host_is_slow(m, c), "the other worker of hosta is not slow");

	/* Both hosts send nothing, and the file leaves from hostb, also from a random start. */
	for (int i = 0; i < 2; i++) {
		struct vine_file *four = vine_declare_temp(m);
		files[0] = four;
		CHECK(run_on("hosta.local", "yes d | head -c 8388608 > one", NULL, 0, files, 1), "the producer of four failed");
		CHECK(run_on("hostb.local", "cat one > /dev/null", files, 1, NULL, 0), "the reader of four failed");
		CHECK(vine_current_transfers_host_is_slow(m, a), "hosta is not slow after a real send");
		struct outcome four_outcome = {0, 0};
		result = vine_manager_data_service_checkpoint(m, four, on_checkpoint, &four_outcome);
		CHECK(result == VINE_CHECKPOINT_ADMITTED, "four: refused (%d) while both hosts send nothing", result);
		CHECK(b->outgoing_checkpoints == 1 && a->outgoing_checkpoints + c->outgoing_checkpoints == 0, "four: sent by the slow hosta (%d) instead of hostb (%d)", a->outgoing_checkpoints + c->outgoing_checkpoints, b->outgoing_checkpoints);
		pump(&four_outcome.done, 30);
		CHECK(four_outcome.value == 1, "four: not checkpointed (%d)", four_outcome.value);
		vine_undeclare_file(m, four);
	}

	/* A file that only hosta holds leaves from it at once while it sends nothing, and another waits for it. */
	struct vine_file *five = vine_declare_temp(m);
	files[0] = five;
	CHECK(run_on("hosta.local", "yes e | head -c 8388608 > one", NULL, 0, files, 1), "the producer of five failed");
	struct vine_file *six = vine_declare_temp(m);
	files[0] = six;
	CHECK(run_on("hosta.local", "yes f | head -c 8388608 > one", NULL, 0, files, 1), "the producer of six failed");
	struct outcome five_outcome = {0, 0};
	result = vine_manager_data_service_checkpoint(m, five, on_checkpoint, &five_outcome);
	CHECK(result == VINE_CHECKPOINT_ADMITTED && a->outgoing_checkpoints + c->outgoing_checkpoints == 1, "five: refused (%d) while its slow host sends nothing", result);
	struct outcome six_outcome = {0, 0};
	result = vine_manager_data_service_checkpoint(m, six, on_checkpoint, &six_outcome);
	CHECK(result == VINE_CHECKPOINT_BUSY, "six: admitted (%d) while its slow host sends another checkpoint", result);
	pump(&five_outcome.done, 30);
	CHECK(five_outcome.value == 1, "five: not checkpointed (%d)", five_outcome.value);
	vine_undeclare_file(m, five);

	/* While hosta sends, such a file waits, also for a transfer that starts after its first refusal. */
	six->checkpoint_deferred = 0;
	char *first = vine_current_transfers_add(m, b, c, c->transfer_url, "first");
	result = vine_manager_data_service_checkpoint(m, six, on_checkpoint, &six_outcome);
	CHECK(result == VINE_CHECKPOINT_BUSY && six->checkpoint_deferred, "six: admitted (%d) while its slow host sends", result);
	usleep(10000);
	char *second = vine_current_transfers_add(m, b, c, c->transfer_url, "second");
	vine_current_transfers_remove(m, first);
	free(first);
	result = vine_manager_data_service_checkpoint(m, six, on_checkpoint, &six_outcome);
	CHECK(result == VINE_CHECKPOINT_BUSY, "six: admitted (%d) while its slow host sends a transfer that started after the first refusal", result);
	vine_current_transfers_remove(m, second);
	free(second);
	result = vine_manager_data_service_checkpoint(m, six, on_checkpoint, &six_outcome);
	CHECK(result == VINE_CHECKPOINT_ADMITTED && a->outgoing_checkpoints + c->outgoing_checkpoints == 1, "six: refused (%d) once its slow host sends nothing", result);
	pump(&six_outcome.done, 30);
	CHECK(six_outcome.value == 1, "six: not checkpointed (%d)", six_outcome.value);
	vine_undeclare_file(m, six);

	/* After 10 s of waiting it no longer waits for transfers that started after its first refusal. */
	struct vine_file *seven = vine_declare_temp(m);
	files[0] = seven;
	CHECK(run_on("hosta.local", "yes g | head -c 8388608 > one", NULL, 0, files, 1), "the producer of seven failed");
	first = vine_current_transfers_add(m, b, c, c->transfer_url, "first");
	struct outcome seven_outcome = {0, 0};
	result = vine_manager_data_service_checkpoint(m, seven, on_checkpoint, &seven_outcome);
	CHECK(result == VINE_CHECKPOINT_BUSY, "seven: admitted (%d) while its slow host sends", result);
	usleep(10000);
	second = vine_current_transfers_add(m, b, c, c->transfer_url, "second");
	vine_current_transfers_remove(m, first);
	free(first);
	result = vine_manager_data_service_checkpoint(m, seven, on_checkpoint, &seven_outcome);
	CHECK(result == VINE_CHECKPOINT_BUSY, "seven: admitted (%d) while its slow host sends", result);
	seven->checkpoint_deferred -= 11000000;
	result = vine_manager_data_service_checkpoint(m, seven, on_checkpoint, &seven_outcome);
	CHECK(result == VINE_CHECKPOINT_ADMITTED && a->outgoing_checkpoints + c->outgoing_checkpoints == 1, "seven: refused (%d) after waiting 10 s", result);
	pump(&seven_outcome.done, 30);
	CHECK(seven_outcome.value == 1, "seven: not checkpointed (%d)", seven_outcome.value);
	vine_current_transfers_remove(m, second);
	free(second);
	vine_undeclare_file(m, seven);

out:
	vine_delete(m);
	stop_worker(a_pid);
	stop_worker(b_pid);
	if (c_pid) {
		stop_worker(c_pid);
	}
	if (failures) {
		fprintf(stderr, "%d checks failed\n", failures);
		return 1;
	}
	printf("PASS: a large checkpoint leaves from a host that sends nothing to other workers, waits only for transfers in progress when it first waited, and leaves a slow host only while it sends nothing, for up to 10 s\n");
	return 0;
}
