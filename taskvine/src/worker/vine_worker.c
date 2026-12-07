/*
Copyright (C) 2022- The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

#include "vine_cache.h"
#include "vine_cache_file.h"
#include "vine_catalog.h"
#include "vine_file.h"
#include "vine_manager.h"
#include "vine_mount.h"
#include "vine_process.h"
#include "vine_protocol.h"
#include "vine_resources.h"
#include "vine_sandbox.h"
#include "vine_transfer.h"
#include "vine_transfer_receive.h"
#include "vine_transfer_server.h"
#include "vine_watcher.h"
#include "vine_worker_options.h"
#include "vine_workspace.h"

#include "address.h"
#include "budget.h"
#include "catalog_query.h"
#include "cctools.h"
#include "change_process_title.h"
#include "copy_stream.h"
#include "create_dir.h"
#include "debug.h"
#include "domain_name_cache.h"
#include "envtools.h"
#include "full_io.h"
#include "gpu_info.h"
#include "hash_cache.h"
#include "hash_table.h"
#include "host_disk_info.h"
#include "host_memory_info.h"
#include "itable.h"
#include "jx.h"
#include "jx_eval.h"
#include "jx_parse.h"
#include "jx_print.h"
#include "link.h"
#include "link_writer.h"
#include "link_auth.h"
#include "list.h"
#include "load_average.h"
#include "macros.h"
#include "md5.h"
#include "path.h"
#include "path_disk_size_info.h"
#include "round_timer.h"
#include "pattern.h"
#include "priority_queue.h"
#include "process.h"
#include "random.h"
#include "stringtools.h"
#include "trash.h"
#include "unlink_recursive.h"
#include "url_encode.h"
#include "xpu_tracker.h"
#include "xxmalloc.h"

#include <assert.h>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <math.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include <sys/mman.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>

/***************************************************************/
/* Primary Worker Data Structures for Tracking Tasks and Files */
/***************************************************************/

/* The workspace is the top level directory under which all worker state is stored. */
struct vine_workspace *workspace;

/* Table of all processes in any state, indexed by task_id. */
/* Processes should be created/deleted when added/removed from this table. */
static struct itable *procs_table = NULL;

/* Table of all processes currently running, indexed by task_id. */
/* These are additional pointers into procs_table and should not be deleted */
static struct itable *procs_running = NULL;

/*
Time limits of running processes, a min-heap keyed by monotonic deadline in microseconds (stored negated, since the
priority queue returns the highest priority first). Each entry is a struct process_deadline. An entry whose process
ended, or whose serial no longer matches the process, is stale and skipped when popped. A round thus peeks the nearest
deadline in O(1) and pays O(log n) only for entries that come due.
*/
static struct priority_queue *procs_deadlines = NULL;

/* The serial of the newest deadline entry, so entries of an ended process are told from those of its successor. */
static uint64_t procs_deadline_serial = 0;

static void schedule_process_deadline(struct vine_process *p);

/* List of all procs that are waiting to be run. */
/* These are additional pointers into procs_table and should not be deleted */
static struct list *procs_waiting = NULL;

/* Everything sent to the manager, written only as the link takes it, so the worker and a manager that writes to it at
 * the same time never wait for each other. */
static struct link_writer *manager_lw = NULL;
static struct link *manager_link = NULL; /* The link that manager_lw writes to. */

/* The probe link to the manager and its writer, open while the worker declares X (see open_probe_link()), else null. */
static struct link *probe_link = NULL;
static struct link_writer *probe_lw = NULL;

/* The manager's own response time X_M and the bound of a stalled control queue, in seconds, as the manager declared
 * them on the probe link (response-timeout), or zero: the worker then judges the manager by its probe link (see
 * probe_manager()). manager_check_sent is when the outstanding check of the manager was handed to probe_lw, or zero. */
static int manager_response_timeout = 0;
static int manager_stall_timeout = 0;
static timestamp_t manager_check_sent = 0;

/* Processes that do_kill() signalled and dropped before they exited, indexed by pid. Their tasks are gone, so only
 * their exit status remains to be collected, which the main loop does without waiting and a disconnect does waiting. */
static struct itable *procs_killed = NULL;

/* Table of all processes with results to be sent back, indexed by task_id. */
/* These are additional pointers into procs_table and should not be deleted */
static struct itable *procs_complete = NULL;

/* Processes that ended and whose outputs are moving into the cache, in the order they ended. A process is in no other
 * table but procs_table until continue_stageout() moves it to procs_complete, so it is neither running nor reported.
 * These are additional pointers into procs_table and should not be deleted. */
static struct list *procs_stageout = NULL;

/* A killed function call still running in its library, which keeps the call's slots, and the cores and memory it takes
 * from the worker in pool mode, until the library confirms the end. */
struct killed_function {
	/* The library process that runs the call. */
	struct vine_process *library;
	/* The number of slots of the library the call occupies. */
	int slots;
	/* The cores and memory of the worker the call holds, zero unless its library is in pool mode. */
	int64_t cores;
	int64_t memory;
};

/* Table of killed function calls still running in their library, indexed by task_id, with a struct killed_function as
 * value. */
static struct itable *procs_killed_functions = NULL;

/* Table of current transfers and their id. */
static struct hash_table *current_transfers = NULL;

/* The cache manager object keeping track of files stored by the worker. */
struct vine_cache *cache_manager = 0;

/* The watcher object is responsible for periodically checking whether */
/* files marked with VINE_WATCH have been modified and should be streamed back. */
static struct vine_watcher *watcher = 0;

/***************************************************************/
/*         Machine Resources Managed by the Worker             */
/***************************************************************/

/* The resources measured and available at this worker. */
static struct vine_resources *total_resources = 0;

/* The resources currently allocated to running tasks. */
static int64_t cores_allocated = 0;
static int64_t memory_allocated = 0;
static int64_t disk_allocated = 0;
static int64_t gpus_allocated = 0;

/* Trackers for specific cores and gpus units in use. */
struct xpu_tracker *gpu_tracker = 0;
struct xpu_tracker *core_tracker = 0;

/***************************************************************/
/*     State of Interactions Between Manager and Worker        */
/***************************************************************/

/* A complete description of the address of a manager and how to connect. */
struct manager_address {
	char host[DOMAIN_NAME_MAX];
	int port;
	char addr[DOMAIN_NAME_MAX];
};

/* The list of matching manager addresses obtained from the catalog server. */
static struct list *manager_addresses;

/* The address of the current manager we are (attempting to) talk to. */
static struct manager_address *current_manager_address;

/* The worker ID is a unique string generated by the worker to uniquely identify  */
/* to the manager, even across multiple connections. */
static char *worker_id;

/* True when the worker has informed the manager that there are results pending. */
static int results_to_be_sent_msg = 0;

/* If flag is set, then the worker proceeds to immediately cleanup and shut down. */
/* This can be set by Ctrl-C or by any condition that prevents further progress.  */
static int abort_flag = 0;

/* Record the signal received, to inform the manager if appropiate. */
static int abort_signal_received = 0;

/* Flag used to indicate a child must be waited for. */
static int sigchld_received_flag = 0;

/* True if manager sent explicit message to release worker from its service. */
static int released_by_manager = 0;

/***************************************************************/
/*       Accumulated Statistics Tracked by Worker              */
/***************************************************************/

/* Tracks the most recent taskid recevied from the manager. */
/* This is used to signal the "freshness" of status data given back to the manager. */
static int64_t last_task_received = 0;

// Unique counter for generating unique mini task ids and sandboxes
static int mini_task_id = 0;

/* The timestamp at which the worker began executing. */
static timestamp_t worker_start_time = 0;

/* The accumulated time of all task executions. */
static timestamp_t total_task_execution_time = 0;

/* Total count of tasks executed. */
static int total_tasks_executed = 0;

/* Total number of files counted when measuring worker disk. */
static int64_t files_counted = 0;

/***************************************************************/
/*       Configuration Options Given on the Command Line       */
/***************************************************************/

struct vine_worker_options *options = 0;

extern int vine_hack_do_not_compute_cached_name;

static void finish_running_task(struct vine_process *p, vine_result_t result);

/* Queue a line and the bytes that follow it as one entry, so a partly written message is finished whole. */

static void send_message_data(const char *line, size_t line_length, const char *data, size_t length)
{
	if (!manager_lw) {
		return;
	}
	debug(D_VINE, "tx: %.*s", (int)line_length, line);
	if (length == 0) {
		link_writer_push(manager_lw, line, line_length);
	} else {
		char *message = xxmalloc(line_length + length);
		memcpy(message, line, line_length);
		memcpy(message + line_length, data, length);
		link_writer_push(manager_lw, message, line_length + length);
		free(message);
	}
}

/* Queue a printf-formatted message to the current manager. */

__attribute__((format(printf, 1, 2))) void send_message(const char *fmt, ...)
{
	va_list va;
	va_start(va, fmt);
	int length = vsnprintf(NULL, 0, fmt, va);
	va_end(va);
	if (length < 0) {
		return;
	}

	char *message = xxmalloc(length + 1);
	va_start(va, fmt);
	vsnprintf(message, length + 1, fmt, va);
	va_end(va);

	send_message_data(message, length, NULL, 0);
	free(message);
}

/*
Answer a manager request for the data of a cached file over the control link: "inline-data <name> <length> <mode>"
followed by the bytes, or "inline-error <name> <errno>". The manager asks only for small files, so a connection of
their own, which costs more than the file and occupies an entry of the host's connection tracking table for minutes,
is not needed. A file larger than limit or not a regular file, such as a directory, is refused with EFBIG or EISDIR,
and the manager then fetches it over a connection, as it does larger files. The reply goes through the manager queue, ordered
with the other messages of the worker, and the manager reads it without waiting for the rest of a partial reply.
*/

static int do_inline_get(struct link *manager, const char *cachename, int64_t limit)
{
	char cachename_encoded[VINE_LINE_MAX];
	url_encode(cachename, cachename_encoded, sizeof(cachename_encoded));

	int error = 0;
	int fd = -1;
	struct stat info;
	char *data = NULL;

	if (!cachename[0] || strchr(cachename, '/') || !strcmp(cachename, ".") || !strcmp(cachename, "..")) {
		error = EACCES;
	} else {
		char *path = vine_cache_data_path(cache_manager, cachename);
		/* A FIFO would block the open until a writer comes, which never does. */
		fd = open(path, O_RDONLY | O_CLOEXEC | O_NONBLOCK);
		free(path);
		if (fd < 0 || fstat(fd, &info) < 0) {
			error = errno;
		} else if (!S_ISREG(info.st_mode)) {
			error = EISDIR;
		} else if (info.st_size > limit) {
			error = EFBIG;
		} else {
			data = xxmalloc(info.st_size + 1);
			if (full_read(fd, data, info.st_size) != info.st_size) {
				error = EIO;
			}
		}
	}
	if (fd >= 0) {
		close(fd);
	}

	if (error) {
		debug(D_VINE, "cannot send %s inline: %s", cachename, strerror(error));
		send_message("inline-error %s %d\n", cachename_encoded, error);
	} else {
		char line[VINE_LINE_MAX];
		int length = snprintf(line, sizeof(line), "inline-data %s %lld %o\n", cachename_encoded, (long long)info.st_size, (unsigned)(info.st_mode & 0777));
		send_message_data(line, length, data, info.st_size);
	}
	free(data);
	return 1;
}

/* A store of a cache file into the Manager's shared vault tier, which a forked process copies while the main loop
 * goes on. Indexed by the pid of that process in vault_stores. */
struct vault_store {
	char *cachename; /* Own the cache name of the stored file. */
	int64_t size;	 /* Bytes of the file when the store started, reported on success. */
};

/* Stores into the shared vault tier in progress, by pid. The Manager bounds their number per Worker. */
static struct itable *vault_stores = NULL;

/* Copy a cache file to a path in the Manager's shared vault tier, in a forked process: write a temporary name beside
 * the path, then rename it in the same directory. reap_vault_stores() answers "vault-stored <name> <errno> <size>". */
static int do_vault_store(const char *cachename, const char *path)
{
	char cachename_encoded[VINE_LINE_MAX];
	url_encode(cachename, cachename_encoded, sizeof(cachename_encoded));
	int error = 0;
	struct stat info;
	char *source = NULL;
	if (!cachename[0] || strchr(cachename, '/') || !strcmp(cachename, ".") || !strcmp(cachename, "..") || path[0] != '/') {
		error = EACCES;
	} else {
		source = vine_cache_data_path(cache_manager, cachename);
		if (stat(source, &info) < 0) {
			error = errno;
		} else if (!S_ISREG(info.st_mode)) {
			error = EISDIR;
		}
	}
	pid_t pid = error ? -1 : fork();
	if (pid == 0) {
		char *temporary = string_format("%s.tmp.%d", path, (int)getpid());
		int result = copy_file_to_file(source, temporary) == info.st_size ? 0 : (errno ? errno : EIO);
		if (!result && chmod(temporary, info.st_mode & 0777) < 0) {
			result = errno;
		}
		if (!result && rename(temporary, path) < 0) {
			result = errno;
		}
		if (result) {
			unlink(temporary);
		}
		_exit(MIN(result, 255));
	} else if (pid < 0 && !error) {
		error = errno;
	}
	free(source);
	if (error) {
		debug(D_VINE, "cannot store %s in the vault: %s", cachename, strerror(error));
		send_message("vault-stored %s %d 0\n", cachename_encoded, error);
		return 1;
	}
	struct vault_store *store = xxmalloc(sizeof(*store));
	store->cachename = xxstrdup(cachename);
	store->size = info.st_size;
	itable_insert(vault_stores, pid, store);
	debug(D_VINE, "storing %s in the vault at %s (pid %d)", cachename, path, (int)pid);
	return 1;
}

/* Answer the stores into the shared vault tier whose processes ended. They are few, at most the Manager's bound per
 * Worker, so each round looks at each of them once without waiting. */
static void reap_vault_stores(void)
{
	if (!vault_stores || itable_size(vault_stores) < 1) {
		return;
	}
	struct list *ended = list_create();
	uint64_t pid;
	struct vault_store *store;
	ITABLE_ITERATE(vault_stores, pid, store)
	{
		int status;
		if (waitpid((pid_t)pid, &status, WNOHANG) == (pid_t)pid) {
			int error = WIFEXITED(status) ? WEXITSTATUS(status) : EINTR;
			char cachename_encoded[VINE_LINE_MAX];
			url_encode(store->cachename, cachename_encoded, sizeof(cachename_encoded));
			debug(D_VINE, "stored %s in the vault: %s", store->cachename, error ? strerror(error) : "success");
			send_message("vault-stored %s %d %" PRId64 "\n", cachename_encoded, error, error ? (int64_t)0 : store->size);
			list_push_tail(ended, (void *)(uintptr_t)pid);
		}
	}
	void *key;
	while ((key = list_pop_head(ended))) {
		store = itable_remove(vault_stores, (uintptr_t)key);
		free(store->cachename);
		free(store);
	}
	list_delete(ended);
}

/* Send asynchronous task completion messages for current complete processes */

void send_complete_tasks(struct link *l)
{
	int size = itable_size(procs_complete);
	int visited;
	struct vine_process *p;
	for (visited = 0; visited < size; visited++) {
		p = itable_remove_any(procs_complete);
		if (p->output_length <= 1024 && p->output_length > 0) {

			char *output = xxmalloc(p->output_length + 1);
			int output_file = open(p->output_file_name, O_RDONLY);
			ssize_t length = output_file >= 0 ? full_read(output_file, output, p->output_length) : -1;
			if (output_file >= 0) {
				close(output_file);
			}
			/* The manager reads exactly the length sent, so a short read or a NUL byte shortens the output. */
			output[MAX(length, 0)] = '\0';
			length = strlen(output);
			send_message("complete %d %d %lld %lld %llu %llu %" PRId64 " %d\n%s",
					p->result,
					p->exit_code,
					(long long)length,
					(long long)length,
					(unsigned long long)p->execution_start,
					(unsigned long long)p->execution_end,
					p->sandbox_size,
					p->task->task_id,
					output);
			free(output);
		} else {
			send_message("complete %d %d %lld %lld %llu %llu %" PRId64 " %d\n",
					p->result,
					p->exit_code,
					(long long)p->output_length,
					0LL,
					(unsigned long long)p->execution_start,
					(unsigned long long)p->execution_end,
					p->sandbox_size,
					p->task->task_id);
		}
	}
}

/*
Queue the changes of watched files, followed by "end". If the data of a change cannot be sent in full, because the
file shrank before the queue read it or the link failed, the queue fails, because the manager would read anything sent
next as part of that data, and the worker disconnects. Return false if the queue refused the changes.
*/

static int report_changes(struct link *manager)
{
	results_to_be_sent_msg = 0;

	/* The changes follow the messages already queued, and the queue sends each one's data whole. */
	if (!vine_watcher_send_changes(watcher, manager_lw)) {
		debug(D_VINE, "failed to send the changes of watched files");
		return 0;
	}

	send_message("end\n");
	return 1;
}

/*
Receive a single-line message from the current manager. The main loop calls it only for a line that is whole in the
link's buffer, so it never waits there: the worker makes no blocking read of a manager message once it serves the
manager (see "Whole-message rule" above ROUND_BUDGET), and a message of its own that the link took only in part
continues in the next round instead of before a read (the deadlock rule of link_writer.h).
*/

int recv_message(struct link *l, char *line, int length, time_t stoptime)
{
	int result = link_readline(l, line, length, stoptime);
	if (result)
		debug(D_VINE, "rx: %s", line);
	return result;
}

/*
We track how much time has elapsed since the manager assigned a task.
If time(0) > idle_stoptime, then the worker will disconnect.
*/

static void reset_idle_timer()
{
	options->idle_stoptime = time(0) + options->idle_timeout;
}

/*
Disk measurement runs on the main loop in pieces, each limited by the budget of a round. A measurement starts at most
every check_resources_interval seconds. It measures the cache directory, then the sandbox of every task that requested
disk and was running when the measurement started, and resumes in the next round where the budget stopped it. A large
cache or sandbox, or a slow disk, then never keeps the main loop from reading the manager.
*/

/* Non-zero while a measurement is in progress. */
static int disk_measurement_active = 0;

/* State of the cache directory measurement between rounds. NULL when it has not started or has completed. */
static struct path_disk_size_info *cache_disk_state = NULL;

/* Non-zero once the current measurement completed the cache directory and moved on to sandboxes. */
static int cache_disk_measured_now = 0;

/* Ids of the tasks whose sandboxes the current measurement has yet to measure. The head is the one in progress. */
static struct list *disk_measurement_tasks = NULL;

/* Megabytes and files of the cache directory, from the last complete measurement. */
static int64_t cache_disk_measured = 0;
static int64_t cache_files_measured = 0;

static void start_disk_measurement()
{
	if (disk_measurement_active || !cache_manager) {
		return;
	}

	disk_measurement_active = 1;
	cache_disk_measured_now = 0;

	struct vine_process *p;
	uint64_t task_id;
	ITABLE_ITERATE(procs_running, task_id, p)
	{
		if (p->task->resources_requested->disk >= 1) {
			list_push_tail(disk_measurement_tasks, (void *)(uintptr_t)task_id);
		}
	}
}

/* Abandon a measurement in progress, as when the worker disconnects from its manager. */

static void stop_disk_measurement()
{
	path_disk_size_info_delete_state(cache_disk_state);
	cache_disk_state = NULL;
	while (list_pop_head(disk_measurement_tasks)) {
	}
	disk_measurement_active = 0;
	cache_disk_measured_now = 0;
}

/* Measure the cache directory until the budget expires. Return 1 once the measurement of the cache completed. */

static int measure_cache_disk(const struct budget *b)
{
	char *cache_dir = vine_cache_data_path(cache_manager, ".");
	int result = path_disk_size_info_get_budget(cache_dir, b, &cache_disk_state, NULL);
	free(cache_dir);

	if (result == 0 && !cache_disk_state->complete_measurement) {
		return 0;
	}

	if (result == 0 && cache_disk_state->last_byte_size_complete >= 0) {
		cache_disk_measured = (int64_t)ceil(cache_disk_state->last_byte_size_complete / (1.0 * MEGA));
		cache_files_measured = cache_disk_state->last_file_count_complete;
		debug(D_VINE, "disk measurement: cache uses %" PRId64 " MB in %" PRId64 " files", cache_disk_measured, cache_files_measured);
	} else {
		debug(D_VINE, "disk measurement of the cache did not complete");
	}

	path_disk_size_info_delete_state(cache_disk_state);
	cache_disk_state = NULL;
	return 1;
}

/*
Continue the disk measurement until the budget expires, and end each running task whose sandbox went over the disk
it requested once its measurement completes. Return 0 if a task was ended.
*/

static int continue_disk_measurement(const struct budget *b)
{
	if (!disk_measurement_active) {
		return 1;
	}

	if (!cache_disk_measured_now) {
		if (!measure_cache_disk(b)) {
			return 1;
		}
		cache_disk_measured_now = 1;
	}

	int ok = 1;
	void *item;
	while ((item = list_peek_head(disk_measurement_tasks))) {
		if (budget_expired(b)) {
			return ok;
		}

		/* The task may have ended since the measurement began. */
		struct vine_process *p = itable_lookup(procs_running, (uint64_t)(uintptr_t)item);
		if (p && !vine_process_measure_disk(p, b)) {
			return ok;
		}
		list_pop_head(disk_measurement_tasks);

		if (p && p->sandbox_size > p->task->resources_requested->disk) {
			debug(D_VINE,
					"Task %d went over its disk size limit: %s > %s\n",
					p->task->task_id,
					rmsummary_resource_to_str("disk", p->sandbox_size, /* with units */ 1),
					rmsummary_resource_to_str("disk", p->task->resources_requested->disk, 1));
			finish_running_task(p, VINE_RESULT_SANDBOX_EXHAUSTION);
			trash_move(p->sandbox);
			ok = 0;
		}
	}

	disk_measurement_active = 0;
	cache_disk_measured_now = 0;
	return ok;
}

/*
Measure the disk used by the worker: start a new measurement unless one is in progress, and return the usage of the
cache directory from the last complete measurement and of task sandboxes from their latest measurements.
*/

static int64_t measure_worker_disk()
{
	if (!cache_manager) {
		return 0;
	}

	start_disk_measurement();

	int64_t disk_measured = cache_disk_measured;
	files_counted = cache_files_measured;

	struct vine_process *p;
	uint64_t task_id;

	ITABLE_ITERATE(procs_table, task_id, p)
	{
		if (p->sandbox_size > 0) {
			disk_measured += p->sandbox_size;
			files_counted += p->sandbox_file_count;
		}
	}

	return disk_measured;
}

/*
Measure the resources associated with this worker
and apply any local options that override it.
*/

static void measure_worker_resources()
{
	static int disk_set = 0;
	static time_t last_resources_measurement = 0;
	if (time(0) < last_resources_measurement + options->check_resources_interval) {
		return;
	}

	struct vine_resources *r = total_resources;

	vine_resources_measure_locally(r, workspace->workspace_dir);

	if (options->cores_total > 0)
		r->cores.total = options->cores_total;
	if (options->memory_total > 0)
		r->memory.total = options->memory_total;
	if (options->gpus_total > -1)
		r->gpus.total = options->gpus_total;

	if (options->disk_total > 0) {
		r->disk.total = MIN(r->disk.total, options->disk_total);
	} else if (!disk_set) {
		/* XXX If no disk is specified we will allocate half of the worker disk available
		   at startup. We will not update the allocation since it should remain static.
		   If something else is consuming disk on the machine it would cause issues with tasks which
		   request the whole available worker disk. Leaving half of the disk to other processes
		   should leave the worker free to use the other half without the need to re measure. */
		r->disk.total = ceil(r->disk.total * options->disk_percent / 100) + r->disk.inuse;
		disk_set = 1;
	}

	r->disk.inuse = measure_worker_disk();
	r->tag = last_task_received;

	/* Create a tracker for specific gpus and cores, if not already created. */
	if (!gpu_tracker)
		gpu_tracker = xpu_tracker_create("gpus", r->gpus.total);
	if (!core_tracker)
		core_tracker = xpu_tracker_create("cores", r->cores.total);

	last_resources_measurement = time(0);
}

/*
Send a message to the manager with user defined features.
*/

static void send_features(struct link *manager)
{
	char *f;
	void *dummy;

	HASH_TABLE_ITERATE(options->features, f, dummy)
	{
		char feature_encoded[VINE_LINE_MAX];
		url_encode(f, feature_encoded, VINE_LINE_MAX);
		send_message("feature %s\n", feature_encoded);
	}
}

static void vine_resources_send(struct link *manager, struct vine_resources *r)
{
	debug(D_VINE, "Sending resource description to manager:");
	vine_resources_debug(r);

	send_message("resources\ncores %lf\nmemory %lf\ndisk %lf\ngpus %lf\nworkers %lf\ntag %" PRId64 "\nend\n",
			r->cores.total,
			r->memory.total,
			r->disk.total,
			r->gpus.total,
			r->workers.total,
			r->tag);
}

/*
Send a message to the manager with my current resources.
*/

static void send_resource_update(struct link *manager)
{
	// if workers are set to expire in some time, send the expiration time to manager
	if (options->manual_wall_time_option > 0) {
		options->end_time = worker_start_time + (options->manual_wall_time_option * 1e6);
	}

	vine_resources_send(manager, total_resources);
}

/*
Send a message to the manager with my current statistics information.
*/

static void send_stats_update(struct link *manager)
{
	send_message("info tasks_running %lld\n", (long long)itable_size(procs_running));
}

/*
Send a periodic keepalive message to the manager, otherwise it will
think that the worker has crashed and gone away.
*/

/*
Rounds of the main loop, measured by a round timer (round_timer.h). The report window holds the rounds since the last
answer to a check of the manager, the summary window those since the last round summary in the debug log.
*/
static struct round_window round_report;
static struct round_window round_summary;

/* Seconds between round summaries in the debug log. */
#define ROUND_SUMMARY_INTERVAL 60

/*
With the timeout framework on, each answer to a check also reports the rounds since the last answer, so the manager
sees the worker's response time X as it is: info round-stats <rounds> <longest round> <its slowest step> <that step>
<window>, durations in microseconds. A manager that does not know the field ignores it.
*/
static void send_round_stats(struct link_writer *lw)
{
	if (options->response_timeout <= 0) {
		return;
	}
	struct round_window *w = &round_report;
	char line[VINE_LINE_MAX];
	int length = snprintf(line, sizeof(line), "info round-stats %" PRId64 " %" PRIu64 " %s %" PRIu64 " %" PRIu64 "\n", w->rounds, (uint64_t)w->longest, w->step, (uint64_t)w->step_time, (uint64_t)round_window_length(w));
	round_window_reset(w);
	if (length <= 0 || length >= (int)sizeof(line)) {
		return;
	}
	if (lw == probe_lw) {
		debug(D_VINE, "tx probe: %.*s", length - 1, line);
		link_writer_push(lw, line, length);
	} else {
		send_message_data(line, length, NULL, 0);
	}
}

static int send_keepalive(struct link *manager, int force_resources)
{
	send_message("alive\n");
	send_resource_update(manager);
	return 1;
}

/*
Send an asynchronmous message to the manager indicating that an item was successfully loaded into the cache, along with
its size in bytes and transfer time in usec.
*/

void vine_worker_send_cache_update(struct link *manager, const char *cachename, struct vine_cache_file *f)
{
	if (!manager) {
		return;
	}

	char *transfer_id = hash_table_remove(current_transfers, cachename);
	if (!transfer_id) {
		transfer_id = xxstrdup("X");
	}

	send_message("cache-update %s %d %d %lld %lld %lld %lld %s\n",
			cachename,
			f->original_type,
			f->cache_level,
			(long long)f->size,
			(long long)f->mtime,
			(long long)f->transfer_time,
			(long long)f->start_time,
			transfer_id);

	free(transfer_id);
}

/*
Send an asynchronous message to the manager indicating that an item previously queued in the cache is invalid because it
could not be loaded.  Accompanied by a corresponding error message.
*/

void vine_worker_send_cache_invalid(struct link *manager, const char *cachename, const char *message)
{
	if (!manager) {
		return;
	}

	int length = strlen(message);
	char *transfer_id = hash_table_remove(current_transfers, cachename);
	if (transfer_id) {
		debug(D_VINE, "Sending Cache invalid transfer id: %s", transfer_id);
		send_message("cache-invalid %s %d %s\n%s", cachename, length, transfer_id, message);
		free(transfer_id);
	} else {
		send_message("cache-invalid %s %d\n%s", cachename, length, message);
	}
}

/*
Send an asynchronous message to the manager indicating where the worker is listening for transfers.
*/

static void send_transfer_address(struct link *manager)
{
	if (!vine_transfer_server_running()) {
		send_message("info transfer_port_bind_failed %d-%d\n", options->transfer_port_min, options->transfer_port_max);
		return;
	}
	char addr[LINK_ADDRESS_MAX];
	int port;

	vine_transfer_server_address(addr, &port);
	if (options->reported_transfer_port > 0) {
		port = options->reported_transfer_port;
	}

	if (options->reported_transfer_host) {
		send_message("transfer-hostport %s %d\n", options->reported_transfer_host, port);
	} else {
		send_message("transfer-port %d\n", port);
	}
}

/*
Send the initial "ready" message to the manager with the version and so forth.
The manager will not start sending tasks until this message is recevied.
*/

static void report_worker_ready(struct link *manager)
{
	/*
	The hostname is useful for troubleshooting purposes, but not required.
	If there are naming problems, just use "unknown".
	*/

	char hostname[DOMAIN_NAME_MAX];
	if (!domain_name_cache_guess(hostname)) {
		strcpy(hostname, "unknown");
	}

	send_message("taskvine %d %s %s %s %d.%d.%d\n",
			VINE_PROTOCOL_VERSION,
			hostname,
			options->os_name,
			options->arch_name,
			CCTOOLS_VERSION_MAJOR,
			CCTOOLS_VERSION_MINOR,
			CCTOOLS_VERSION_MICRO);
	send_message("info worker-id %s\n", worker_id);
	vine_cache_scan(cache_manager, manager);

	send_features(manager);
	send_transfer_address(manager);
	if (options->connect_back) {
		send_message("info connect-back 1\n");
	}
	send_message("info worker-end-time %" PRId64 "\n", (int64_t)DIV_INT_ROUND_UP(options->end_time, USECOND));

	if (options->response_timeout > 0) {
		/* Declare the response time X, which turns the timeout framework on at the manager for this worker. */
		send_message("info response-timeout %d\n", options->response_timeout);
	}

	if (options->factory_name) {
		send_message("info from-factory %s\n", options->factory_name);
	}

	send_keepalive(manager, 1);
}

/*
Return the number of library slots a function task occupies, which the manager sends as its function_slots line.
*/

static int function_slots_needed(struct vine_task *t)
{
	return MAX(1, t->function_slots_total);
}

/*
Start executing the given process on the local host,
accounting for the resources as necessary.
Should maintain parallel structure to reap_process() above.
*/

static int start_process(struct vine_process *p, struct link *manager)
{
	struct vine_task *t = p->task;

	/* Create the sandbox environment for the task. */
	if (!vine_sandbox_stagein(p, cache_manager)) {
		p->execution_start = p->execution_end = timestamp_get();
		p->result = VINE_RESULT_FORSAKEN;
		p->exit_code = 1;
		itable_insert(procs_complete, p->task->task_id, p);
		return 0;
	}

	/* Mark the resources claimed by this task as in use. */
	cores_allocated += t->resources_requested->cores;
	memory_allocated += t->resources_requested->memory;
	disk_allocated += t->resources_requested->disk;
	gpus_allocated += t->resources_requested->gpus;

	/* Mark which specific cores and gpus are assigned. */
	if (t->resources_requested->cores > 0) {
		xpu_tracker_alloc(core_tracker, t->resources_requested->cores, t->task_id);
	}

	if (t->resources_requested->gpus > 0) {
		xpu_tracker_alloc(gpu_tracker, t->resources_requested->gpus, t->task_id);
	}

	/* Now start the process (or function) running. */
	if (vine_process_execute(p)) {

		/* If this process represents a library, notify the manager that it is running.
		 * Also set the sigchld flag so the worker will immediately check for the library
		 * startup instead of sleeping and waiting for the manager. */
		if (p->task->provides_library) {
			send_message("info library-update %d %d\n", p->task->task_id, VINE_LIBRARY_STARTED);
			sigchld_received_flag = 1;
		}

		/* If this process represents a function, occupy its slots of the library. */
		if (t->needs_library) {
			p->library_process->function_slots_inuse += function_slots_needed(t);
		}
	} else {
		fatal("unable to start task_id %d!", p->task->task_id);
	}

	itable_insert(procs_running, p->task->task_id, p);
	schedule_process_deadline(p);

	return 1;
}

/*
This process has ended so mark it complete and
account for the resources as necessary.
Should maintain parallel structure to start_process() above.
With a manager, its outputs are moved into the cache by continue_stageout(), which then reports it complete.
*/

/* Measure the standard output after stage-out, which moves it into the cache when it is also a task output. */

static void complete_process(struct vine_process *p)
{
	struct stat info;
	if (!stat(p->output_file_name, &info)) {
		p->output_length = info.st_size;
	} else {
		p->output_length = 0;
	}
	itable_insert(procs_complete, p->task->task_id, p);
}

static void reap_process(struct vine_process *p, struct link *manager)
{
	p->execution_end = timestamp_get();

	cores_allocated -= p->task->resources_requested->cores;
	memory_allocated -= p->task->resources_requested->memory;
	disk_allocated -= p->task->resources_requested->disk;
	gpus_allocated -= p->task->resources_requested->gpus;

	xpu_tracker_free(gpu_tracker, p->task->task_id);
	xpu_tracker_free(core_tracker, p->task->task_id);

	if (p->type == VINE_PROCESS_TYPE_FUNCTION) {
		p->library_process->function_slots_inuse -= function_slots_needed(p->task);
	}

	itable_remove(procs_running, p->task->task_id);
	if (manager) {
		list_push_tail(procs_stageout, p);
	} else {
		complete_process(p);
	}

	total_task_execution_time += (p->execution_end - p->execution_start);
	total_tasks_executed++;
}

/*
Move the outputs of ended processes into the cache, in the order the processes ended, until the budget expires, and
then report each process complete. Measuring a directory output resumes in the next round where the budget stopped
it. Each call makes progress even with an expired budget, so a process whose outputs are regular files is reported in
the round it ended.
*/

static void continue_stageout(struct link *manager, const struct budget *b)
{
	struct vine_process *p;
	while ((p = list_peek_head(procs_stageout))) {
		if (!vine_sandbox_stageout(p, cache_manager, manager, b)) {
			return;
		}
		list_pop_head(procs_stageout);
		complete_process(p);
		if (budget_expired(b)) {
			return;
		}
	}
}

/*
Find any processes that have overrun their declared absolute end time,
and send a kill signal.  The actual exit of the process will be detected at a later time.
*/

/* An entry of procs_deadlines: the process by task id, and the serial it had when the entry was pushed. */
struct process_deadline {
	uint64_t task_id;
	uint64_t serial;
};

static timestamp_t monotonic_usec()
{
	struct timespec ts;
	clock_gettime(CLOCK_MONOTONIC, &ts);
	return (timestamp_t)ts.tv_sec * USECOND + ts.tv_nsec / 1000;
}

/*
The monotonic deadline in microseconds of the next time limit of a running process not yet acted on, or 0 without
one. The absolute end time and the wall time are given in the realtime clock, and are converted once here.
*/
static timestamp_t process_next_deadline(struct vine_process *p)
{
	timestamp_t now = timestamp_get();
	timestamp_t mono = monotonic_usec();
	timestamp_t deadline = 0;

	/* A process killed for a time limit has none left to act on. */
	if (p->result & (VINE_RESULT_MAX_END_TIME | VINE_RESULT_MAX_WALL_TIME)) {
		return 0;
	}

	double end = p->task->resources_requested->end;
	if (end > 0) {
		double left = end * USECOND - (double)now;
		deadline = mono + (left > 0 ? (timestamp_t)left : 0);
	}

	double wall_time = p->task->resources_requested->wall_time;
	if (wall_time >= 1 && !p->wall_time_cancelled) {
		double left = (double)p->execution_start + wall_time * USECOND - (double)now;
		timestamp_t d = mono + (left > 0 ? (timestamp_t)left : 0);
		if (deadline == 0 || d < deadline) {
			deadline = d;
		}
	}

	return deadline;
}

/* Drop stale entries once they outnumber running processes, so the heap stays O(running processes). */
static void compact_process_deadlines()
{
	int size = priority_queue_size(procs_deadlines);
	if (size < 2 * itable_size(procs_running) + 64) {
		return;
	}

	struct priority_queue *fresh = priority_queue_create(itable_size(procs_running) + 1);
	if (!fresh) {
		return;
	}

	struct process_deadline *d;
	while (priority_queue_size(procs_deadlines) > 0) {
		double priority = priority_queue_get_top_priority(procs_deadlines);
		d = priority_queue_pop(procs_deadlines);
		struct vine_process *p = itable_lookup(procs_running, d->task_id);
		if (p && p->deadline_serial == d->serial) {
			priority_queue_push(fresh, d, priority);
		} else {
			free(d);
		}
	}
	priority_queue_delete(procs_deadlines);
	procs_deadlines = fresh;
}

/* Push the next time limit of a running process, replacing (lazily) any earlier entry it had. */
static void schedule_process_deadline(struct vine_process *p)
{
	p->deadline_serial = ++procs_deadline_serial;

	timestamp_t deadline = process_next_deadline(p);
	if (deadline == 0) {
		return;
	}

	struct process_deadline *d = malloc(sizeof(*d));
	if (!d) {
		return;
	}
	d->task_id = p->task->task_id;
	d->serial = p->deadline_serial;
	priority_queue_push(procs_deadlines, d, -(double)deadline);

	compact_process_deadlines();
}

/*
Milliseconds until the nearest time limit of a running process, at least 0, or max_msec when none comes sooner. The
top entry may be stale, which only wakes the worker early once.
*/
static int process_deadline_wait_msec(int max_msec)
{
	if (priority_queue_size(procs_deadlines) == 0) {
		return max_msec;
	}

	timestamp_t deadline = (timestamp_t)(-priority_queue_get_top_priority(procs_deadlines));
	timestamp_t now = monotonic_usec();
	if (deadline <= now) {
		return 0;
	}

	timestamp_t msec = (deadline - now + 999) / 1000;
	return msec < (timestamp_t)max_msec ? (int)msec : max_msec;
}

/*
Act on a process past its time limits. Past its absolute end time it is killed. Past its wall time a standard task is
killed, and a function call is handed to its library to stop. The actual exit is detected later.
*/
static void expire_process(struct vine_process *p)
{
	timestamp_t now = timestamp_get();

	double end = p->task->resources_requested->end;
	if (end > 0 && !(p->result & VINE_RESULT_MAX_END_TIME) && now / (double)USECOND > end) {
		p->result = VINE_RESULT_MAX_END_TIME;
		vine_process_kill(p);
		return;
	}

	double wall_time = p->task->resources_requested->wall_time;
	if (wall_time < 1 || p->wall_time_cancelled) {
		return;
	}
	if (now <= p->execution_start + (1e6 * wall_time)) {
		return;
	}

	debug(D_VINE,
			"Task %d went over its running time limit: %s > %s\n",
			p->task->task_id,
			rmsummary_resource_to_str("wall_time", (now - p->execution_start) / 1e6, 1),
			rmsummary_resource_to_str("wall_time", wall_time, 1));
	if (p->type == VINE_PROCESS_TYPE_FUNCTION) {
		/* A call runs in a child of its library, which kills the child on request. The call keeps its slots and
		 * resources until the library reports its end. A library that cannot stop a call (direct mode) lets it run
		 * to its end, which is reported as it ended. */
		p->wall_time_cancelled = 1;
		if (p->library_process && p->library_process->library_can_cancel) {
			vine_process_cancel_function(p);
		} else {
			debug(D_VINE, "function call %d is past its wall time, but its library cannot stop it", p->task->task_id);
		}
		return;
	}
	p->result = VINE_RESULT_MAX_WALL_TIME;
	vine_process_kill(p);
}

/*
Act on every process whose time limit has come, popping due entries from procs_deadlines in O(log n) each. A process
with a later limit not yet acted on is pushed again.
*/
static void expire_procs_running()
{
	timestamp_t now = monotonic_usec();

	while (priority_queue_size(procs_deadlines) > 0) {
		timestamp_t deadline = (timestamp_t)(-priority_queue_get_top_priority(procs_deadlines));
		if (deadline > now) {
			break;
		}

		struct process_deadline *d = priority_queue_pop(procs_deadlines);
		struct vine_process *p = itable_lookup(procs_running, d->task_id);
		if (p && p->deadline_serial == d->serial) {
			expire_process(p);
			schedule_process_deadline(p);
		}
		free(d);
	}
}

/* Force a single running task to finish with the given result flag. */

static void finish_running_task(struct vine_process *p, vine_result_t result)
{
	p->result |= result;
	vine_process_kill(p);
}

/* Force all running tasks to finish with the given result flag. */

static void finish_running_tasks(vine_result_t result)
{
	struct vine_process *p;
	uint64_t task_id;

	ITABLE_ITERATE(procs_running, task_id, p)
	{
		finish_running_task(p, result);
	}
}

/* Release what a killed function call held once its library confirmed its end or ended itself. */
static void release_killed_function(struct killed_function *killed)
{
	killed->library->function_slots_inuse -= killed->slots;
	cores_allocated -= killed->cores;
	memory_allocated -= killed->memory;
	free(killed);
}

/*
Reap the functions running in a library process that ends. They run in children of the library and end with it, so
they are forsaken, and the manager runs them again. A function thus never runs without its library, and no process
refers to a library process after it is gone.
*/

static void reap_library_functions(struct vine_process *library)
{
	struct vine_process *p;
	uint64_t task_id;

	ITABLE_ITERATE(procs_running, task_id, p)
	{
		if (p->library_process == library) {
			debug(D_VINE, "killing function task %d running on library task %d", (int)task_id, library->task->task_id);
			finish_running_task(p, VINE_RESULT_FORSAKEN);
			reap_process(p, /* do not stage out */ NULL);
			p->library_process = NULL;
		}
	}

	struct killed_function *killed;
	ITABLE_ITERATE(procs_killed_functions, task_id, killed)
	{
		if (killed->library == library) {
			itable_remove(procs_killed_functions, task_id);
			release_killed_function(killed);
		}
	}
}

/*
Kill a failed library process.
This library process may either not existent or no longer responses.
*/

static void handle_failed_library_process(struct vine_process *p, struct link *manager)
{
	if (p->type != VINE_PROCESS_TYPE_LIBRARY) {
		return;
	}

	p->library_ready = 0;
	p->exit_code = 1;

	/* Mark this library as failed */
	finish_running_task(p, VINE_RESULT_LIBRARY_EXIT);

	/* Forsake the tasks that are running on this library */
	/* It no available libraries on this worker, tasks waiting for this library will be forsaken */
	reap_library_functions(p);

	reap_process(p, manager);
}

/*
Scan over all of the processes known by the worker,
and if they have exited, move them into the procs_complete table
for later processing.
*/

static int handle_completed_tasks(struct link *manager)
{
	struct vine_process *p;
	struct vine_process *fp;
	uint64_t task_id;
	uint64_t done_task_id;
	int done_exit_code;

	struct list *failed_libraries = list_create();

	ITABLE_ITERATE(procs_running, task_id, p)
	{
		/* Check to see if this process itself is completed. */

		if (vine_process_is_complete(p)) {
			if (p->type == VINE_PROCESS_TYPE_LIBRARY) {
				/* Kill the library process if it completes. */
				debug(D_VINE, "Library %s task id %d is detected to be failed. Killing it.", p->task->provides_library, p->task->task_id);

				/* collect the library process here as we need to iterate procs_running */
				list_push_tail(failed_libraries, p);
			} else {
				reap_process(p, manager);
			}
		}

		/* If p is a library, check to see if any results waiting. */
		while (vine_process_library_get_result(p, &done_task_id, &done_exit_code)) {
			struct killed_function *killed = itable_lookup(procs_killed_functions, done_task_id);
			if (killed && killed->library == p) {
				itable_remove(procs_killed_functions, done_task_id);
				release_killed_function(killed);
				continue;
			}
			fp = itable_lookup(procs_table, done_task_id);
			if (fp) {
				fp->exit_code = done_exit_code;
				/* A call stopped at its wall time ran past it only if the library killed it. One that ended first
				 * is reported as it ended. */
				if (fp->wall_time_cancelled && WIFSIGNALED(done_exit_code) && WTERMSIG(done_exit_code) == SIGKILL) {
					fp->result = VINE_RESULT_MAX_WALL_TIME;
				}
				reap_process(fp, manager);
			}
		}
	}

	while ((p = list_pop_head(failed_libraries))) {
		handle_failed_library_process(p, manager);
	}

	list_delete(failed_libraries);

	return 1;
}

/*
For a task run locally, if the resources are all set to -1,
then assume that the task occupies all worker resources.
Otherwise, just make sure all values are non-zero.
*/

static void normalize_resources(struct vine_process *p)
{
	struct vine_task *t = p->task;

	if (t->resources_requested->cores < 0 && t->resources_requested->memory < 0 && t->resources_requested->disk < 0 && t->resources_requested->gpus < 0) {
		t->resources_requested->cores = total_resources->cores.total;
		t->resources_requested->memory = total_resources->memory.total;
		t->resources_requested->disk = total_resources->disk.total;
		t->resources_requested->gpus = total_resources->gpus.total;
	} else {
		t->resources_requested->cores = MAX(t->resources_requested->cores, 0);
		t->resources_requested->memory = MAX(t->resources_requested->memory, 0);
		t->resources_requested->disk = MAX(t->resources_requested->disk, 0);
		t->resources_requested->gpus = MAX(t->resources_requested->gpus, 0);
	}
}

/*
A message of the manager whose body follows its first line: the lines of a task or a mini task up to their end line,
with the bodies that cmd and env lines announce, or the item of a put. The main loop reads the body in pieces as it
arrives, within the budget of each round (see "Whole-message rule" above ROUND_BUDGET), so a large file or task never
keeps the worker from answering. The protocol is in order and the manager's messages are read one at a time, so at
most one body is in progress, and the messages after it wait in the link until it completes.
*/
struct manager_body {
	struct vine_task *task;                  /* The task or mini task whose lines are arriving, or NULL for a put. */
	int mini_task;                           /* Non-zero when task is a mini task, which produces cache_name. */
	char *data;                              /* The body of a cmd or env line that is arriving, or NULL. */
	int data_is_env;                         /* Non-zero when data is the body of an env line. */
	int64_t data_length;                     /* The bytes of data that the line announced. */
	int64_t data_received;                   /* The bytes of data received so far. */
	struct vine_transfer_receiver *receiver; /* The receive of the item of a put, or NULL for a task. */
	char *transfer_path;                     /* Where a put arrives before it enters the cache. */
	char *cache_name;                        /* The cache name of a put or of the file that a mini task produces. */
	char *source;                            /* The file in the mini task's sandbox that becomes cache_name. */
	vine_cache_level_t cache_level;          /* The cache level of a put or mini task. */
	int mode;                                /* The mode of the file of a mini task. */
	int64_t size;                            /* The size the manager gave for the file of a mini task. */
	timestamp_t start;                       /* When the put started, for the cache's transfer time. */
};

/* The message whose body is in progress, or NULL. */
static struct manager_body *manager_body = NULL;

static void manager_body_delete(struct manager_body *b)
{
	if (!b) {
		return;
	}
	if (b->task) {
		vine_task_delete(b->task);
	}
	vine_transfer_receiver_delete(b->receiver);
	free(b->data);
	free(b->transfer_path);
	free(b->cache_name);
	free(b->source);
	free(b);
}

/* Drop a body that will not complete, with what a put had written. */
static void abandon_manager_body(void)
{
	if (!manager_body) {
		return;
	}
	if (manager_body->transfer_path) {
		/* Close the file before it goes to the trash. */
		vine_transfer_receiver_delete(manager_body->receiver);
		manager_body->receiver = NULL;
		trash_move(manager_body->transfer_path);
	}
	manager_body_delete(manager_body);
	manager_body = NULL;
}

/* Start reading the lines of a task, or of a mini task that produces cache_name from source. Returns zero when out of
 * memory. */
static int start_task_body(int64_t task_id, const char *cache_name, const char *source, vine_cache_level_t cache_level, int64_t size, int mode)
{
	struct manager_body *b = calloc(1, sizeof(*b));
	if (!b) {
		return 0;
	}
	b->task = vine_task_create(0);
	b->task->task_id = task_id;
	if (cache_name) {
		b->mini_task = 1;
		b->cache_name = xxstrdup(cache_name);
		b->source = xxstrdup(source);
		b->cache_level = cache_level;
		b->size = size;
		b->mode = mode;
	}
	manager_body = b;
	return 1;
}

/*
Handle a request to put a file by receiving the file stream into a temporary transfer path, and then (if successful)
add the file to the cache manager. Returns zero when out of memory.
*/
static int start_put(const char *cache_name, vine_cache_level_t cache_level)
{
	struct manager_body *b = calloc(1, sizeof(*b));
	if (!b) {
		return 0;
	}
	char *transfer_dir = vine_cache_transfer_path(cache_manager, ".");
	b->receiver = vine_transfer_receiver_create(transfer_dir);
	free(transfer_dir);
	if (!b->receiver) {
		free(b);
		return 0;
	}
	b->transfer_path = vine_cache_transfer_path(cache_manager, cache_name);
	b->cache_name = xxstrdup(cache_name);
	b->cache_level = cache_level;
	b->start = timestamp_get();
	manager_body = b;
	return 1;
}

/* Handle one line of a task. Returns 1 for a line that may be followed by more, 2 for the end line, and 0 for an
 * invalid line. A cmd or env line leaves its body in b->data, which arrives next. */
static int task_body_line(struct manager_body *b, const char *line)
{
	char localname[VINE_LINE_MAX];
	char taskname[VINE_LINE_MAX];
	char taskname_encoded[VINE_LINE_MAX];
	char library_name[VINE_LINE_MAX];
	char category[VINE_LINE_MAX];
	int flags, length, groupid;
	int64_t n;
	timestamp_t nt;
	struct vine_task *task = b->task;

	if (!strcmp(line, "end")) {
		return 2;
	} else if (sscanf(line, "category %s", category)) {
		vine_task_set_category(task, category);
	} else if (sscanf(line, "cmd %d", &length) == 1 && length >= 0) {
		b->data = malloc(length + 1);
		if (!b->data) {
			return 0;
		}
		b->data_is_env = 0;
		b->data_length = length;
		b->data_received = 0;
	} else if (sscanf(line, "needs_library %s", library_name) == 1) {
		vine_task_set_library_required(task, library_name);
	} else if (sscanf(line, "provides_library %s", library_name) == 1) {
		vine_task_set_library_provided(task, library_name);
	} else if (sscanf(line, "function_slots %" PRId64, &n) == 1) {
		/* Set the number of slots requested by the user. */
		task->function_slots_requested = n;
		/* Also set the total number determined by the manager. */
		task->function_slots_total = n;
	} else if (sscanf(line, "library_pool %" PRId64, &n) == 1) {
		vine_task_set_library_pool(task, n);
	} else if (sscanf(line, "func_exec_mode %" PRId64, &n) == 1) {
		vine_task_func_exec_mode_t func_exec_mode = n;
		if (func_exec_mode == VINE_TASK_FUNC_EXEC_MODE_INVALID) {
			debug(D_VINE | D_NOTICE, "invalid func_exec_mode from manager: %s", line);
			return 0;
		}
		task->func_exec_mode = func_exec_mode;
	} else if (sscanf(line, "infile %s %s %d", localname, taskname_encoded, &flags)) {
		url_decode(taskname_encoded, taskname, VINE_LINE_MAX);
		vine_hack_do_not_compute_cached_name = 1;
		vine_task_add_input_file(task, localname, taskname, flags);
	} else if (sscanf(line, "outfile %s %s %d", localname, taskname_encoded, &flags)) {
		url_decode(taskname_encoded, taskname, VINE_LINE_MAX);
		vine_hack_do_not_compute_cached_name = 1;
		vine_task_add_output_file(task, localname, taskname, flags);
	} else if (sscanf(line, "cores %" PRId64, &n)) {
		vine_task_set_cores(task, n);
	} else if (sscanf(line, "memory %" PRId64, &n)) {
		vine_task_set_memory(task, n);
	} else if (sscanf(line, "disk %" PRId64, &n)) {
		vine_task_set_disk(task, n);
	} else if (sscanf(line, "gpus %" PRId64, &n)) {
		vine_task_set_gpus(task, n);
	} else if (sscanf(line, "groupid %d", &groupid)) {
		task->group_id = groupid;
	} else if (sscanf(line, "wall_time %" PRIu64, &nt)) {
		vine_task_set_time_max(task, nt);
	} else if (sscanf(line, "end_time %" PRIu64, &nt)) {
		vine_task_set_time_end(task, nt * USECOND); // end_time needs it usecs
	} else if (sscanf(line, "env %d", &length) == 1 && length >= 0) {
		/* The body ends with a newline. */
		b->data = malloc(length + 2);
		if (!b->data) {
			return 0;
		}
		b->data_is_env = 1;
		b->data_length = length + 1;
		b->data_received = 0;
	} else {
		debug(D_VINE | D_NOTICE, "invalid command from manager: %s", line);
		return 0;
	}
	return 1;
}

/* Apply the body of a cmd or env line that has all arrived. */
static void task_body_data(struct manager_body *b)
{
	if (b->data_is_env) {
		b->data[b->data_length - 1] = 0; /* replace \n with \0 */
		char *value = strchr(b->data, '=');
		if (value) {
			*value = 0;
			value++;
			vine_task_set_env_var(b->task, b->data, value);
		}
	} else {
		b->data[b->data_length] = 0;
		vine_task_set_command(b->task, b->data);
		debug(D_VINE, "rx: %s", b->data);
	}
	free(b->data);
	b->data = NULL;
}

/* Handle a task whose lines have all arrived by adding it to the proper data structures. Returns zero on failure. */
static int finish_task(struct vine_task *task)
{
	int64_t task_id = task->task_id;
	last_task_received = task_id;

	vine_process_type_t type = VINE_PROCESS_TYPE_STANDARD;

	if (task->needs_library) {
		type = VINE_PROCESS_TYPE_FUNCTION;
	} else if (task->provides_library) {
		type = VINE_PROCESS_TYPE_LIBRARY;
		/* A library in pool mode has one slot per core of this worker, and its calls hold their own cores. */
		if (task->library_pool && task->func_exec_mode != VINE_TASK_FUNC_EXEC_MODE_DIRECT) {
			task->function_slots_total = MAX(1, (int)total_resources->cores.total);
		}
	} else {
		type = VINE_PROCESS_TYPE_STANDARD;
	}

	struct vine_process *p = vine_process_create(task, type);
	if (!p) {
		return 0;
	}

	itable_insert(procs_table, task_id, p);

	normalize_resources(p);

	list_push_tail(procs_waiting, p);
	vine_watcher_add_process(watcher, p);

	return 1;
}

/* Read what has arrived of the lines of a task, while the budget lasts and at least one piece. Returns zero when the
 * task is invalid, 2 when it is complete, and 1 while more is to come. */
static int continue_task_body(struct link *manager, struct manager_body *b, const struct budget *round)
{
	int pieces = 0;
	while (pieces == 0 || !budget_expired(round)) {
		pieces++;
		if (b->data) {
			/* At most 64 KB per piece, so a large command that keeps arriving still yields to the budget. */
			int64_t wanted = MIN(b->data_length - b->data_received, 1 << 16);
			ssize_t n = wanted > 0 ? link_read_avail(manager, b->data + b->data_received, wanted, LINK_NOWAIT) : 0;
			if (n < 0 && (errno == ETIMEDOUT || errno_is_temporary(errno))) {
				return 1;
			}
			if (wanted > 0 && n <= 0) {
				debug(D_VINE, "failed to read the body of a task line from the manager");
				return 0;
			}
			b->data_received += n;
			if (b->data_received == b->data_length) {
				task_body_data(b);
			}
			continue;
		}
		if (link_buffer_has_line(manager) != 1) {
			return 1;
		}
		char line[VINE_LINE_MAX];
		if (!recv_message(manager, line, sizeof(line), LINK_NOWAIT)) {
			debug(D_VINE, "failed to read a task line from the manager");
			return 0;
		}
		int r = task_body_line(b, line);
		if (r != 1) {
			return r;
		}
	}
	return 1;
}

/*
Continue the message whose body is in progress with what has arrived, while the budget lasts and at least one piece.
Once the body is complete, its message is handled and manager_body is NULL. Returns zero when the message failed, which
disconnects the manager as a failed message always did.
*/
static int continue_manager_body(struct link *manager, const struct budget *round)
{
	struct manager_body *b = manager_body;
	int r = 1;

	if (b->receiver) {
		vine_transfer_receive_status_t status = vine_transfer_receiver_continue(b->receiver, manager, round);
		if (status == VINE_TRANSFER_RECEIVE_PENDING) {
			return 1;
		}
		/* The cache records the bytes that arrived, which for a directory differ from the size the manager gave. */
		if (status == VINE_TRANSFER_RECEIVE_COMPLETE) {
			timestamp_t stop = timestamp_get();
			struct vine_transfer_receiver *receiver = b->receiver;
			vine_cache_add_file(cache_manager, b->cache_name, b->transfer_path, b->cache_level, vine_transfer_receiver_mode(receiver), vine_transfer_receiver_size(receiver), vine_transfer_receiver_mtime(receiver), b->start, stop - b->start, manager);
		} else {
			vine_transfer_receiver_delete(b->receiver);
			b->receiver = NULL;
			trash_move(b->transfer_path);
			r = 0;
		}
		reset_idle_timer();
	} else {
		r = continue_task_body(manager, b, round);
		if (r == 1) {
			return 1;
		}
		if (r == 2) {
			struct vine_task *task = b->task;
			b->task = NULL;
			if (b->mini_task) {
				r = vine_cache_add_mini_task(cache_manager, b->cache_name, b->source, task, b->cache_level, b->mode, b->size);
			} else {
				r = finish_task(task);
			}
		}
	}

	manager_body_delete(b);
	manager_body = NULL;
	return r;
}

/*
Accept a url specification and queue it for later transfer.
*/

static int do_put_url(const char *cache_name, vine_cache_level_t cache_level, int64_t size, int mode, const char *source)
{
	return vine_cache_add_transfer(cache_manager, cache_name, source, cache_level, mode, size, VINE_CACHE_FLAGS_ON_TASK);
}

/*
Accept a url specification and transfer immediately.
*/

static int do_put_url_now(const char *cache_name, vine_cache_level_t cache_level, int64_t size, int mode, const char *source)
{
	return vine_cache_add_transfer(cache_manager, cache_name, source, cache_level, mode, size, VINE_CACHE_FLAGS_NOW);
}

/*
The manager has requested the deletion of a file in the cache
directory.  If the request is valid, then move the file to the
trash and deal with it there.
*/

static int do_unlink(struct link *manager, const char *path)
{
	char *cached_path = vine_cache_data_path(cache_manager, path);

	int result = 0;

	/* A cache name of one path component names an entry of the cache directory, which is within the workspace.
	 * Other names are checked by resolving their parents, which takes a system call per path component. */
	int plain_name = !strchr(path, '/') && strcmp(path, ".") && strcmp(path, "..");

	if (plain_name || path_within_dir(cached_path, workspace->workspace_dir)) {
		vine_cache_remove(cache_manager, path, manager);
		result = 1;
	} else {
		debug(D_VINE, "%s is not within workspace %s", cached_path, workspace->workspace_dir);
		result = 0;
	}

	free(cached_path);
	return result;
}

/*
do_kill removes a process currently known by the worker.
Note that a kill message from the manager is used for every case
where a task is to be removed, whether it is waiting, running,
of finished.  Regardless of the state, we kill the process and
remove all of the associated files and other state.
*/

static int do_kill(int task_id)
{
	struct vine_process *p;

	p = itable_remove(procs_table, task_id);

	if (!p) {
		debug(D_VINE, "manager requested kill of task %d which does not exist!", task_id);
		return 1;
	}

	if (itable_remove(procs_running, task_id)) {
		/* The functions of a library end with it, so they are reaped while the library process still exists. */
		if (p->type == VINE_PROCESS_TYPE_LIBRARY) {
			reap_library_functions(p);
		}
		/* The process is not waited for here, which would stop the main loop until it exits. Its sandbox goes to the
		 * trash below, so a task sent again under the same id gets a new one, and its exit status is collected later. */
		vine_process_kill(p);
		if (p->pid > 0) {
			itable_insert(procs_killed, p->pid, (void *)(uintptr_t)p->pid);
		}
		reap_process(p, /* do not stage out */ NULL);
		if (p->type == VINE_PROCESS_TYPE_FUNCTION) {
			/* The library keeps running the call until it confirms its end, so its slots, and its cores and memory in
			 * pool mode, stay occupied. */
			struct killed_function *killed = xxmalloc(sizeof(*killed));
			killed->library = p->library_process;
			killed->slots = function_slots_needed(p->task);
			killed->cores = p->task->resources_requested->cores;
			killed->memory = p->task->resources_requested->memory;
			p->library_process->function_slots_inuse += killed->slots;
			cores_allocated += killed->cores;
			memory_allocated += killed->memory;
			itable_insert(procs_killed_functions, task_id, killed);
			if (p->library_process->library_can_cancel) {
				vine_process_cancel_function(p);
			}
		}
	}

	itable_remove(procs_complete, p->task->task_id);
	list_remove(procs_waiting, p);
	list_remove(procs_stageout, p);

	vine_watcher_remove_process(watcher, p);

	vine_process_delete(p);

	return 1;
}

/*
Collect the exit status of processes that do_kill() dropped. Without waiting, collect only those that exited. With
waiting, as when disconnecting, wait for each, which is short because each was sent SIGKILL.
*/

static void reap_killed_processes(int wait)
{
	uint64_t pid;
	void *dummy;
	ITABLE_ITERATE(procs_killed, pid, dummy)
	{
		pid_t result;
		do {
			result = waitpid((pid_t)pid, NULL, wait ? 0 : WNOHANG);
		} while (wait && result < 0 && errno == EINTR);
		/* An error other than an interruption means the process is no longer a child to wait for. */
		if (result != 0) {
			itable_remove(procs_killed, pid);
		}
	}
}

/*
Kill off all known tasks by iterating over the complete
procs_table and calling do_kill.  This should result in
all empty procs_* structures and zero resources allocated.
If this failed to bring the system back to a fresh state,
then we need to abort to clean things up.
*/

static void kill_all_tasks()
{
	struct vine_process *p;
	uint64_t task_id;

	ITABLE_ITERATE(procs_table, task_id, p)
	{
		do_kill(task_id);
	}

	assert(itable_size(procs_table) == 0);
	assert(itable_size(procs_running) == 0);
	assert(itable_size(procs_complete) == 0);
	assert(list_size(procs_waiting) == 0);
	assert(list_size(procs_stageout) == 0);
	assert(cores_allocated == 0);
	assert(memory_allocated == 0);
	assert(disk_allocated == 0);
	assert(gpus_allocated == 0);

	debug(D_VINE, "all data structures are clean");
}

/* Handle a release message from the manager, asking the worker to cleanly exit. */

static int do_release()
{
	debug(D_VINE, "released by manager %s:%d.\n", current_manager_address->addr, current_manager_address->port);
	released_by_manager = 1;
	return 0;
}

/* Close the probe link and drop what its queue still holds. */

static void close_probe_link(void)
{
	link_writer_delete(probe_lw);
	probe_lw = NULL;
	if (probe_link) {
		link_close(probe_link);
	}
	probe_link = NULL;
	manager_response_timeout = 0;
	manager_stall_timeout = 0;
	manager_check_sent = 0;
}

/* Close the link to the manager and drop what its queue still holds, and the probe link with it. */

static void close_manager_link(struct link *manager)
{
	abandon_manager_body();
	link_writer_delete(manager_lw);
	manager_lw = NULL;
	manager_link = NULL;
	link_close(manager);
	close_probe_link();
}

/* The most lines that one round reads from the probe link. The manager sends one check at a time. */
#define PROBE_LINES 8

/* The timeout of a check of the manager is this many times X_M, as the manager's timeout of a check of a worker is
 * VINE_PROBE_ROUNDS times the worker's X (vine_manager.c). */
#define MANAGER_PROBE_ROUNDS 2

/*
Answer the manager's checks on the probe link in this round: info round-stats (with the framework on) and alive go out
on the probe link at once, and the resource update that a check on the control link also brings goes on the control
link. The same link brings the manager's answers to the worker's own checks (alive) and its declaration of X_M
(response-timeout <X_M> <stall bound>). Lines are read only when whole in the buffer, so the round never waits for the
manager. A probe link that fails or carries anything else is closed, and the worker goes on: the manager judges the
loss of its half, and the control link the rest.
*/
static void serve_probe_link(struct link *manager, struct budget *round)
{
	int lines = 0;
	while (lines < PROBE_LINES && link_buffer_has_line(probe_link) == 1) {
		char line[VINE_LINE_MAX];
		if (link_readline(probe_link, line, sizeof(line), LINK_NOWAIT) <= 0) {
			debug(D_VINE, "the probe link to the manager closed");
			close_probe_link();
			return;
		}
		lines++;
		debug(D_VINE, "rx probe: %s", line);
		int x, bound;
		if (!strcmp(line, "alive")) {
			manager_check_sent = 0;
			continue;
		} else if (sscanf(line, "response-timeout %d %d", &x, &bound) == 2) {
			manager_response_timeout = MAX(0, x);
			manager_stall_timeout = MAX(0, bound);
			manager_check_sent = 0;
			continue;
		} else if (strcmp(line, "check")) {
			debug(D_NOTICE, "unexpected message on the probe link to the manager: %s", line);
			close_probe_link();
			return;
		}
		send_round_stats(probe_lw);
		debug(D_VINE, "tx probe: alive");
		link_writer_push(probe_lw, "alive\n", 6);
		send_resource_update(manager);
	}
	if (!link_writer_empty(probe_lw) && !link_writer_send_async(probe_lw, round->end)) {
		debug(D_VINE, "failed to answer on the probe link to the manager");
		close_probe_link();
	}
}

/* The timeout T_M of a check of the manager on the probe link, or zero while the manager declared no X_M. */
static int manager_probe_timeout(void)
{
	return (probe_link && manager_response_timeout > 0) ? MANAGER_PROBE_ROUNDS * manager_response_timeout : 0;
}

/* When the worker last read a byte of the manager on either link. */
static timestamp_t manager_last_heard(struct link *manager)
{
	return probe_link ? MAX(link_last_read(manager), link_last_read(probe_link)) : link_last_read(manager);
}

/*
Judge the manager by the probe link, as the manager judges the worker (see "Workers judge the manager" in
vine_manager.c), once the manager declared X_M. A check goes out on the probe link when nothing came from the manager
on either link for T_M / 2, one at a time, and any byte of the manager on either link ends it. When a check stays
unanswered for T_M with nothing read since, the worker reads the probe link once more, so an answer that waited for
this round counts, and then leaves the manager. Returns zero when it does. The time of the next action of this
judgment bounds the wait of the main loop (manager_probe_wait()), so the worker notices it within a round.
*/
static int probe_manager(struct link *manager, struct budget *round)
{
	int timeout = manager_probe_timeout();
	if (!timeout) {
		return 1;
	}
	timestamp_t now = timestamp_monotonic();
	timestamp_t heard = manager_last_heard(manager);
	if (manager_check_sent && heard >= manager_check_sent) {
		manager_check_sent = 0;
	}
	if (!manager_check_sent) {
		if (now - heard >= (timestamp_t)timeout * USECOND / 2) {
			debug(D_VINE, "tx probe: check");
			link_writer_push(probe_lw, "check\n", 6);
			if (!link_writer_send_async(probe_lw, round->end)) {
				debug(D_VINE, "failed to send a check on the probe link to the manager");
				close_probe_link();
				return 1;
			}
			manager_check_sent = now;
		}
		return 1;
	}
	if (now - manager_check_sent < (timestamp_t)timeout * USECOND) {
		return 1;
	}
	serve_probe_link(manager, round);
	if (!probe_link || !manager_check_sent || manager_last_heard(manager) >= manager_check_sent) {
		manager_check_sent = 0;
		return 1;
	}
	debug(D_NOTICE, "the manager answered no check on the probe link and sent nothing on either link for %d s (X_M %d s), disconnecting", timeout, manager_response_timeout);
	return 0;
}

/* The longest wait in milliseconds of the main loop before probe_manager() has something to do, or the given wait. */
static int manager_probe_wait(struct link *manager, int msec)
{
	int timeout = manager_probe_timeout();
	if (!timeout) {
		return msec;
	}
	timestamp_t next = manager_check_sent ? manager_check_sent + (timestamp_t)timeout * USECOND : manager_last_heard(manager) + (timestamp_t)timeout * USECOND / 2;
	timestamp_t now = timestamp_monotonic();
	int until = next > now ? (int)((next - now + 999) / 1000) : 0;
	return msec < 0 ? until : MIN(msec, until);
}

/*
The control queue to the manager has taken and sent no data for its bound. With the probe link judging the manager,
the bound is the stall bound that the manager declared, much longer than T, because the answers on the probe link show
that the manager's loop runs and the queue then waits only for room that the manager's kernel has not shown yet (see
vine_manager_queue_stall_timeout() in vine_manager.c). Otherwise it is T of the worker (vine_worker_made_no_progress()).
*/
int vine_worker_made_no_progress(struct link_writer *lw, struct link *link);

static int manager_queue_stalled(struct link *manager)
{
	if (!manager_probe_timeout()) {
		return vine_worker_made_no_progress(manager_lw, manager);
	}
	if (!manager_stall_timeout || link_writer_empty(manager_lw)) {
		return 0;
	}
	timestamp_t progress = MAX(link_writer_last_progress(manager_lw), link_last_read(manager));
	return timestamp_monotonic() - progress >= (timestamp_t)manager_stall_timeout * USECOND;
}

/* Handle an unexpected disconnection by the current manager, and clean up everything. */

static void disconnect_manager(struct link *manager)
{
	debug(D_VINE, "disconnecting from manager %s:%d", current_manager_address->addr, current_manager_address->port);

	/* Queued messages, such as info vacating, go out before the link closes, unless the link fails. Messages that this
	 * manager did not take belong to its session, and a partly sent one would corrupt the next. */
	link_writer_send_sync(manager_lw, timestamp_monotonic() + options->active_timeout * 1000000LL, 0);
	close_manager_link(manager);

	debug(D_VINE, "killing all outstanding tasks");
	kill_all_tasks();
	reap_killed_processes(1);

	if (released_by_manager) {
		released_by_manager = 0;
	} else if (abort_flag) {
		// Bail out quickly
	} else {
		sleep(5);
	}
}

static void send_stdout(int64_t task_id)
{
	char line[VINE_LINE_MAX];
	struct vine_process *p = itable_lookup(procs_table, task_id);
	if (!p) {
		strcpy(line, "process unknown: no stdout");
		errno = ESRCH;
		send_message("error %s %d\n", line, errno);
		return;
	}

	int output_file = open(p->output_file_name, O_RDONLY);
	if (output_file < 0) {
		send_message("error %s %d\n", p->output_file_name, errno);
		return;
	}

	send_message("stdout %" SCNd64 " %lld\n", task_id, (long long)p->output_length);
	/* The queue owns the descriptor and reads the output as the link takes it. */
	link_writer_push_fd(manager_lw, output_file, 0, p->output_length);
}

/* The number of the loss of the session's state in progress, which "lost" answers once its files are removed, or zero
 * when no loss is in progress. */
static int64_t lose_sequence = 0;

/*
Lose the state of the manager's session on its request, as a worker that loses its manager does, while it stays
connected: kill the tasks and libraries, end the transfers that the transfer server serves, kill the transfers and
copies in progress, and remove the cached files of workflow level or less and every file not yet ready. The kills
never wait, and the files are removed in budgeted pieces (continue_lose()). A loss that comes while another is in
progress replaces it. See vine_lose_worker().
*/

static int do_lose(struct link *manager, int64_t sequence)
{
	debug(D_VINE, "losing the state of this session (%" PRId64 ")", sequence);

	kill_all_tasks();

	if (!vine_transfer_server_restart(cache_manager, manager)) {
		debug(D_VINE, "could not restart the transfer server");
		return 0;
	}

	vine_cache_lose_start(cache_manager, manager);
	hash_table_clear(current_transfers, free);
	lose_sequence = sequence;

	return 1;
}

/* Remove more files of the loss in progress. Once all are removed, the answer "lost <sequence>" tells the manager that
 * whatever follows describes only the empty worker, and the files kept are reported again. */

static void continue_lose(struct link *manager, const struct budget *b)
{
	if (!lose_sequence || !vine_cache_lose_continue(cache_manager, b)) {
		return;
	}
	send_message("lost %" PRId64 "\n", lose_sequence);
	vine_cache_scan(cache_manager, manager);
	lose_sequence = 0;
}

/* Handle the next incoming message from the currently connected manager. */

static int handle_manager(struct link *manager)
{
	char line[VINE_LINE_MAX];
	char filename_encoded[VINE_LINE_MAX];
	char filename[VINE_LINE_MAX];
	char source_encoded[VINE_LINE_MAX];
	char source[VINE_LINE_MAX];
	char transfer_id[VINE_LINE_MAX];
	int64_t length;
	int64_t task_id = 0;
	uint64_t token;
	int mode, n;
	int r = 0;
	int cache_level;

	if (recv_message(manager, line, sizeof(line), options->idle_stoptime)) {
		if (sscanf(line, "task %" SCNd64, &task_id) == 1) {
			r = start_task_body(task_id, NULL, NULL, 0, 0, 0);
		} else if (sscanf(line, "connect-back %" SCNu64, &token) == 1) {
			/* A failure only fails this receive, which the manager retries. */
			vine_transfer_server_connect_back(cache_manager, manager, token);
			r = 1;
		} else if (sscanf(line, "manager_transfer_port %" SCNd64, &length) == 1) {
			char manager_ip[LINK_ADDRESS_MAX];
			int manager_port;
			r = length > 0 && length <= 65535 && link_address_remote(manager, manager_ip, &manager_port) &&
				vine_cache_set_manager_transfer(cache_manager, manager_ip, (int)length);
		} else if (sscanf(line, "put %s %d %" SCNd64, filename_encoded, &cache_level, &length) == 3) {
			url_decode(filename_encoded, filename, sizeof(filename));
			r = start_put(filename, cache_level);
			reset_idle_timer();
		} else if (sscanf(line, "puturl %s %s %d %" SCNd64 " %o %s", source_encoded, filename_encoded, &cache_level, &length, &mode, transfer_id) == 6) {
			url_decode(filename_encoded, filename, sizeof(filename));
			url_decode(source_encoded, source, sizeof(source));
			r = do_put_url(filename, cache_level, length, mode, source);
			reset_idle_timer();
			hash_table_insert(current_transfers, filename, strdup(transfer_id));
		} else if (sscanf(line, "puturl_now %s %s %d %" SCNd64 " %o %s", source_encoded, filename_encoded, &cache_level, &length, &mode, transfer_id) == 6) {
			url_decode(filename_encoded, filename, sizeof(filename));
			url_decode(source_encoded, source, sizeof(source));
			r = do_put_url_now(filename, cache_level, length, mode, source);
			reset_idle_timer();
			hash_table_insert(current_transfers, filename, strdup(transfer_id));
		} else if (sscanf(line, "mini_task %s %s %d %" SCNd64 " %o", source_encoded, filename_encoded, &cache_level, &length, &mode) == 5) {
			url_decode(source_encoded, source, sizeof(source));
			url_decode(filename_encoded, filename, sizeof(filename));
			mini_task_id++;
			r = start_task_body(mini_task_id, filename, source, cache_level, length, mode);
			reset_idle_timer();
		} else if (sscanf(line, "unlink %s", filename_encoded) == 1) {
			url_decode(filename_encoded, filename, sizeof(filename));
			r = do_unlink(manager, filename);
		} else if (sscanf(line, "inline-get %s %" SCNd64, filename_encoded, &length) == 2) {
			url_decode(filename_encoded, filename, sizeof(filename));
			r = do_inline_get(manager, filename, length);
		} else if (sscanf(line, "vault-store %s %s", filename_encoded, source_encoded) == 2) {
			url_decode(filename_encoded, filename, sizeof(filename));
			url_decode(source_encoded, source, sizeof(source));
			r = do_vault_store(filename, source);
		} else if (sscanf(line, "getfile %s", filename_encoded) == 1) {
			url_decode(filename_encoded, filename, sizeof(filename));
			r = vine_transfer_put_any(manager_lw, cache_manager, filename, VINE_TRANSFER_MODE_FILE_ONLY);
		} else if (sscanf(line, "get %s", filename_encoded) == 1) {
			url_decode(filename_encoded, filename, sizeof(filename));
			r = vine_transfer_put_any(manager_lw, cache_manager, filename, VINE_TRANSFER_MODE_ANY);
		} else if (sscanf(line, "kill %" SCNd64, &task_id) == 1) {
			if (task_id >= 0) {
				r = do_kill(task_id);
			} else {
				kill_all_tasks();
				r = 1;
			}
		} else if (sscanf(line, "lose %" SCNd64, &length) == 1) {
			r = do_lose(manager, length);
		} else if (!strncmp(line, "release", 8)) {
			r = do_release();
		} else if (!strncmp(line, "exit", 5)) {
			abort_flag = 1;
			r = 1;
		} else if (!strncmp(line, "check", 6)) {
			send_round_stats(manager_lw);
			r = send_keepalive(manager, 0);
		} else if (!strncmp(line, "auth", 4)) {
			fprintf(stderr, "vine_worker: this manager requires a password. (use the -P option)\n");
			r = 0;
		} else if (sscanf(line, "send_results %d", &n) == 1) {
			r = report_changes(manager);
		} else if (sscanf(line, "send_stdout %" SCNd64 "", &task_id) == 1) {
			send_stdout(task_id);
			r = 1;
		} else {
			debug(D_VINE, "Unrecognized manager message: %s.\n", line);
			r = 0;
		}
	} else {
		debug(D_VINE, "Failed to read from manager.\n");
		r = 0;
	}

	return r;
}

/*
Return true if this task can run with the resources currently available.
*/

static int task_resources_fit_now(struct vine_task *t)
{
	return (cores_allocated + t->resources_requested->cores <= total_resources->cores.total) &&
	       (memory_allocated + t->resources_requested->memory <= total_resources->memory.total) &&
	       ((t->needs_library || disk_allocated + t->resources_requested->disk <= total_resources->disk.total)) && (gpus_allocated + t->resources_requested->gpus <= total_resources->gpus.total);
	// XXX Disk is constantly shrinking, and library disk requests are currently static. Once we generate some files things will hang.
	// Known limitation: the disk check above is skipped entirely whenever t->needs_library is
	// true, so library/function-call tasks are never weighed against total_resources->disk.total.
	// As functions write output/temp files, worker disk keeps shrinking with no enforcement for
	// this task class. A real fix needs a real (even approximate) per-function disk accounting
	// so this branch can re-enable the disk.total check for library/function tasks instead of
	// bypassing it. Left as a known gap rather than a tracked issue for now.
}

/*
Return true if this task can eventually run with the resources available. For
example, this is needed for when the worker is launched without the --memory
option, and the free available memory of the system is consumed by some other
process.
*/

static int task_resources_fit_eventually(struct vine_task *t)
{
	struct vine_resources *r;

	r = total_resources;

	return (t->resources_requested->cores <= r->cores.total) && (t->resources_requested->memory <= r->memory.total) && (t->resources_requested->disk <= r->disk.total) &&
	       (t->resources_requested->gpus <= r->gpus.total);
}

/*
Find a suitable library process that has enough free slots to run this function right NOW.
*/

static struct vine_process *find_running_library_for_function(const char *library_name, int slots)
{
	uint64_t task_id;
	struct vine_process *p;

	ITABLE_ITERATE(procs_running, task_id, p)
	{
		if (p->task->provides_library && !strcmp(p->task->provides_library, library_name)) {
			if (p->library_ready && p->function_slots_inuse + slots <= p->task->function_slots_total) {
				return p;
			}
		}
	}

	return 0;
}

/*
Return true if this process is ready to run at this moment, and match to a library process if needed.
*/

static int process_ready_to_run_now(struct vine_process *p, struct vine_cache *cache, struct link *manager)
{
	if (!task_resources_fit_now(p->task))
		return 0;

	if (p->task->needs_library) {
		if (itable_lookup(procs_killed_functions, p->task->task_id)) {
			return 0;
		}

		/* Here is where we attach a function to a specific library. */
		p->library_process = find_running_library_for_function(p->task->needs_library, function_slots_needed(p->task));
		if (!p->library_process)
			return 0;
	}

	vine_cache_status_t status = vine_sandbox_ensure(p, cache, manager, procs_table);
	if (status != VINE_CACHE_STATUS_READY)
		return 0;

	return 1;
}

/*
Find a suitable library process that could serve this function in the future.
*/

static struct vine_process *find_future_library_for_function(const char *library_name)
{
	uint64_t task_id;
	struct vine_process *p;

	ITABLE_ITERATE(procs_table, task_id, p)
	{
		if (p->task->provides_library && !strcmp(p->task->provides_library, library_name)) {
			return p;
		}
	}
	return 0;
}

/*
Return true if this process can run eventually, supposing that other processes will complete.
*/

static int process_can_run_eventually(struct vine_process *p, struct vine_cache *cache, struct link *manager)
{
	if (!task_resources_fit_eventually(p->task)) {
		debug(D_VINE, "task %d does not fit the total resources", p->task->task_id);
		return 0;
	}

	if (p->task->needs_library) {
		/* Note that we check for *some* library but do not bind to it. */
		struct vine_process *p_future = find_future_library_for_function(p->task->needs_library);
		if (!p_future || p_future->result == VINE_RESULT_LIBRARY_EXIT) {
			debug(D_VINE, "task %d does not match any library \"%s\"", p->task->task_id, p->task->needs_library);
			return 0;
		}
	}

	vine_cache_status_t status = vine_sandbox_ensure(p, cache, manager, procs_table);
	switch (status) {
	case VINE_CACHE_STATUS_FAILED:
	case VINE_CACHE_STATUS_UNKNOWN:
		debug(D_VINE, "task %d requires failed input cache transfers", p->task->task_id);
		return 0;
	default:
		break;
	}

	return 1;
}

void forsake_waiting_process(struct link *manager, struct vine_process *p)
{
	/* the task cannot run in this worker */
	p->result = VINE_RESULT_FORSAKEN;
	itable_insert(procs_complete, p->task->task_id, p);

	debug(D_VINE, "Waiting task %d has been forsaken.", p->task->task_id);

	/* we also send updated resources to the manager. */
	send_keepalive(manager, 1);
}

/*
If 0, the worker is using more resources than promised. 1 if resource usage holds that promise.
*/

static int enforce_worker_limits(struct link *manager)
{
	if (options->disk_total > 0 && total_resources->disk.inuse > options->disk_total) {
		fprintf(stderr,
				"vine_worker: %s used more than declared disk space (--disk - < disk used) %" PRIu64 " < %lf MB\n",
				workspace->workspace_dir,
				options->disk_total,
				total_resources->disk.inuse);

		if (manager) {
			send_message("info disk_exhausted %lf\n", total_resources->disk.inuse);
		}

		return 0;
	}

	if (options->memory_total > 0 && total_resources->memory.inuse > options->memory_total) {
		fprintf(stderr,
				"vine_worker: used more than declared memory (--memory < memory used) %" PRIu64 " < %lf MB\n",
				options->memory_total,
				total_resources->memory.inuse);

		if (manager) {
			send_message("info memory_exhausted %lf\n", total_resources->memory.inuse);
		}

		return 0;
	}

	return 1;
}

/*
If 0, the worker has less resources than promised. 1 otherwise.
*/

static int enforce_worker_promises(struct link *manager)
{
	if (options->end_time > 0 && timestamp_get() > ((uint64_t)options->end_time)) {
		warn(D_NOTICE, "vine_worker: reached the wall time limit %" PRIu64 " s\n", (uint64_t)options->manual_wall_time_option);
		if (manager) {
			send_message("info wall_time_exhausted %" PRIu64 "\n", (uint64_t)options->manual_wall_time_option);
		}
		return 0;
	}

	if (options->disk_total > 0 && total_resources->disk.total < options->disk_total) {
		fprintf(stderr,
				"vine_worker: has less than the promised disk space (--disk > disk total) %" PRIu64 " < %lf MB\n",
				options->disk_total,
				total_resources->disk.total);

		if (manager) {
			send_message("info disk_error %lf\n", total_resources->disk.total);
		}

		return 0;
	}

	return 1;
}

/*
Given a freshly started process, wait for it to initialize and send
back the library startup message with JSON containing the name of
the library, which should match the task's provides_library label.
*/

/* What a read of a library's startup message found (read_library_startup()). */
typedef enum {
	LIBRARY_STARTUP_FAILED,	  /* the message is invalid, or the library closed its pipe or failed to send it */
	LIBRARY_STARTUP_READY,	  /* the message is complete and names the library this worker started */
	LIBRARY_STARTUP_NOTHING,  /* the library sent nothing yet */
	LIBRARY_STARTUP_PARTIAL,  /* the library began its message, and the rest has not arrived */
} library_startup_t;

/* Check the startup message of a library, a JX object that names it. */
static int check_library_startup(struct vine_process *p, const char *message)
{
	struct jx *response = jx_parse_string(message);

	const char *name = jx_lookup_string(response, "name");
	int taskid = jx_lookup_integer(response, "taskid");
	const char *exec_mode = jx_lookup_string(response, "exec_mode");

	int ok = 1;

	if (!name || !taskid || !exec_mode) {
		ok = 0;
	} else {
		vine_task_func_exec_mode_t converted_exec_mode = vine_task_func_exec_mode_from_string(exec_mode);

		if (!p->task->provides_library || strcmp(name, p->task->provides_library)) {
			ok = 0;
		}
		if (taskid != p->task->task_id) {
			ok = 0;
		}
		if (p->task->func_exec_mode && converted_exec_mode != p->task->func_exec_mode) {
			ok = 0;
		}
		p->library_can_cancel = jx_lookup_boolean(response, "cancel");
	}
	if (response) {
		jx_delete(response);
	}
	return ok;
}

/* Read what arrived of a library's startup message, a line with the length of the message and then the message,
 * without waiting: the library's pipe does not block, and the parts already read are kept in the process, so a
 * library that stops in the middle of its message never holds the main loop. */
static library_startup_t read_library_startup(struct vine_process *p)
{
	struct link *l = p->library_read_link;
	if (!p->library_startup) {
		int line = link_buffer_has_line(l);
		if (line == 0) {
			return LIBRARY_STARTUP_NOTHING;
		}
		if (line < 0) {
			return LIBRARY_STARTUP_PARTIAL;
		}
		char header[VINE_LINE_MAX];
		int length = -1;
		if (!link_readline(l, header, sizeof(header), LINK_NOWAIT) || sscanf(header, "%d", &length) != 1 || length < 0) {
			return LIBRARY_STARTUP_FAILED;
		}
		p->library_startup = malloc(length + 1);
		if (!p->library_startup) {
			return LIBRARY_STARTUP_FAILED;
		}
		p->library_startup_length = length;
		p->library_startup_received = 0;
	}
	while (p->library_startup_received < p->library_startup_length) {
		ssize_t n = link_read_avail(l, p->library_startup + p->library_startup_received, p->library_startup_length - p->library_startup_received, LINK_NOWAIT);
		if (n > 0) {
			p->library_startup_received += n;
		} else if (n < 0 && (errno_is_temporary(errno) || errno == ETIMEDOUT)) {
			/* Nothing more arrived: a read that may not wait reports an expired stoptime as ETIMEDOUT. */
			return LIBRARY_STARTUP_PARTIAL;
		} else {
			return LIBRARY_STARTUP_FAILED;
		}
	}
	p->library_startup[p->library_startup_length] = 0;
	return check_library_startup(p, p->library_startup) ? LIBRARY_STARTUP_READY : LIBRARY_STARTUP_FAILED;
}

/* Check whether all known libraries are ready to execute functions.
 * A library starts up and tells the vine_worker it's ready by reporting
 * back its library name. */

static void check_libraries_ready(struct link *manager)
{
	uint64_t library_task_id;
	struct vine_process *library_process;
	struct list *failed_libraries = list_create();

	/* A library that began its message and sent nothing more for this long fails: X with the timeout framework on,
	 * since the main loop must answer the manager within X, and otherwise active_timeout, the bound of every other
	 * read from a library. */
	timestamp_t stall = (timestamp_t)(options->response_timeout > 0 ? options->response_timeout : options->active_timeout) * USECOND;

	/* Loop through all processes to find libraries and check if they are alive. */
	ITABLE_ITERATE(procs_running, library_task_id, library_process)
	{
		/* Skip non-library processes or libraries that are already ready */
		if (library_process->type != VINE_PROCESS_TYPE_LIBRARY || library_process->library_ready)
			continue;

		/* A library that has not started sends nothing, which costs one read that finds nothing. Until the library
		 * sends its message or ends, which handle_completed_tasks() detects, there is nothing to do. */
		library_startup_t state = read_library_startup(library_process);
		if (state == LIBRARY_STARTUP_READY) {
			debug(D_VINE, "Library %s reports ready to execute functions.", library_process->task->provides_library);
			library_process->library_ready = 1;
			free(library_process->library_startup);
			library_process->library_startup = NULL;
		} else if (state == LIBRARY_STARTUP_FAILED) {
			/* Collect failed libraries so procs_running is not re-iterated here. */
			debug(D_VINE,
					"Library %s task id %" PRIu64 " verification failed (unexpected response). Killing it.",
					library_process->task->provides_library,
					library_task_id);
			list_push_tail(failed_libraries, library_process);
		} else if (state == LIBRARY_STARTUP_PARTIAL && timestamp_monotonic() - link_last_read(library_process->library_read_link) > stall) {
			debug(D_NOTICE,
					"Library %s task id %" PRIu64 " verification failed (sent part of its startup message and nothing for %" PRIu64 " s). Killing it.",
					library_process->task->provides_library,
					library_task_id,
					(uint64_t)(stall / USECOND));
			list_push_tail(failed_libraries, library_process);
		}
	}

	while ((library_process = list_pop_head(failed_libraries))) {
		handle_failed_library_process(library_process, manager);
	}

	list_delete(failed_libraries);
}

/* Signal handlers write a byte here, so a signal that arrives just before the main loop waits still ends the wait. */
static int wake_pipe[2] = {-1, -1};
static struct link *wake_link = NULL;

/* Close both ends of the wake pipe at exit. The write end is marked closed first, so a signal that arrives meanwhile
 * fails its write instead of writing to a descriptor that was reused. */
static void close_wake_pipe()
{
	int write_end = wake_pipe[1];
	wake_pipe[1] = -1;
	if (write_end >= 0) {
		close(write_end);
	}
	/* The link owns the read end and closes it. */
	if (wake_link) {
		link_close(wake_link);
		wake_link = NULL;
	} else if (wake_pipe[0] >= 0) {
		close(wake_pipe[0]);
	}
	wake_pipe[0] = -1;
}

static void wake_main_loop(void)
{
	int saved_errno = errno;
	/* A failed write means the pipe is full, which already wakes the loop. */
	if (write(wake_pipe[1], "", 1) < 0) {
	}
	errno = saved_errno;
}

/*
Each round of the main loop waits for the manager, and then works for at most a budget of one second before it waits
again. A step that may take long, such as measuring the disk, measuring outputs as they move into the cache, emptying
the trash, or reading many buffered messages, checks the budget between items and continues in the next round, so a
request of the manager never waits long behind background work. When a round leaves work, the next round does not wait
for the manager.

Some steps remain unbounded by design: hard-linking a directory input into a sandbox (file_link_recursive) and single
system calls.

Whole-message rule: the loop handles a message of the manager only once its first line is whole in the link's buffer
(link_buffer_has_line), so a manager that stops in the middle of a line never holds the loop. Such a line is judged
like a silent manager: after T without a byte (framework on) or after the idle timeout (off, the old bound of that
read), the worker disconnects. The rest of a message whose first line announces more, the lines of a task up to its
end line (task, mini_task) and the item of a put, may be larger than the link's buffer, so it cannot wait whole there:
it is read in pieces of at most 64 KB as it arrives, within the budget of each round, into its destination (the
cache's transfer path for a put, the task for a task), and the message completes in a later round (manager_body). The
messages after it wait in the link until then. A body that makes no progress is judged as a part of a line is, after T
(on) or the active timeout (off, the old bound of its blocking reads). The worker therefore never waits for the manager
in this loop, and the probe link, served first, is answered in every round, also in the middle of a large put.
*/
#define ROUND_BUDGET USECOND

/*
With the timeout framework on (--response-timeout), judge another party, the manager or a library, by the progress on
its link while this worker waits on it, that is, while the writer to it holds data: the party has failed when neither
a byte written to it nor a byte read from it moved for T. This is the worker's one judgment of a party by progress;
blocking reads and writes on its links fail after T without progress by the links' idle timeouts. Off, nothing is
judged here.
*/
int vine_worker_made_no_progress(struct link_writer *lw, struct link *link)
{
	int timeout = vine_worker_options_timeout(options, 0);
	if (!timeout || !lw || link_writer_empty(lw)) {
		return 0;
	}
	timestamp_t progress = MAX(link_writer_last_progress(lw), link_last_read(link));
	return timestamp_monotonic() - progress >= (timestamp_t)timeout * USECOND;
}

/* Start working for the (newly connected) manager on this given link. */

static void vine_worker_serve_manager(struct link *manager)
{
	debug(D_VINE, "working for manager at %s:%d.\n", current_manager_address->addr, current_manager_address->port);

	reset_idle_timer();

	/* Non-zero when the last round left work that continues in the next round, which then does not wait. */
	int work_remains = 0;

	/* What link_buffer_has_line() last said of the manager's link: minus one while only the start of a line is
	 * buffered, which then waits in the buffer for the rest. */
	int line = 0;

	round_window_reset(&round_report);
	round_window_reset(&round_summary);

	// Start serving managers
	while (!abort_flag) {

		/* Propose a disconnect from the manager, but do not do it until requested */
		if (time(0) > options->idle_stoptime) {
			debug(D_NOTICE,
					"requesting disconnect from %s:%d because I did not receive any task in %d seconds (--idle-timeout).\n",
					current_manager_address->addr,
					current_manager_address->port,
					options->idle_timeout);
			send_message("info idle-disconnect-request %lld\n", (long long)options->idle_timeout);
			reset_idle_timer();
		}

		if (options->initial_ppid != 0 && getppid() != options->initial_ppid) {
			debug(D_NOTICE, "parent process exited, shutting down\n");
			break;
		}

		/* Wait for the manager or a signal. A flag set before the wait skips it, and the wake pipe ends it for a
		 * signal that arrives in between. Work left by the last round also skips it. */
		int wait_msec = 5000;

		/* Wake at the nearest time limit of a running process. */
		wait_msec = process_deadline_wait_msec(wait_msec);

		if (sigchld_received_flag) {
			wait_msec = 0;
			sigchld_received_flag = 0;
		}
		if (work_remains) {
			wait_msec = 0;
		}
		wait_msec = manager_probe_wait(manager, wait_msec);

		/* Before the poll, because a read may wait for a manager that waits for these messages. */
		if (!link_writer_send_async(manager_lw, timestamp_monotonic() + ROUND_BUDGET)) {
			debug(D_VINE, "failed to send to the manager");
			break;
		}

		/* Queued messages also wait for the manager to make room for them, and calls queued to libraries for room in
		 * their pipes. */
		int manager_events = LINK_READ | (link_writer_empty(manager_lw) ? 0 : LINK_WRITE);
		struct link_info waits[3 + vine_process_libraries_sending()];
		int nwaits = 0;
		waits[nwaits++] = (struct link_info){manager, manager_events, 0};
		if (wake_link) {
			waits[nwaits++] = (struct link_info){wake_link, LINK_READ, 0};
		}
		/* The probe link is read in every round that it has input. */
		int probe_index = -1;
		if (probe_link) {
			probe_index = nwaits;
			waits[nwaits++] = (struct link_info){probe_link, LINK_READ | (link_writer_empty(probe_lw) ? 0 : LINK_WRITE), 0};
		}
		vine_process_libraries_poll(waits + nwaits);
		nwaits += vine_process_libraries_sending();
		int ready = link_poll(waits, nwaits, wait_msec);
		char drain[64];
		while (wake_link && read(wake_pipe[0], drain, sizeof(drain)) > 0) {
		}
		/* Messages that an earlier round left in the link's buffer do not make the socket readable. */
		int manager_activity = (ready > 0 && (waits[0].revents & LINK_READ)) || !link_buffer_empty(manager);

		struct budget round;
		budget_start(&round, ROUND_BUDGET);
		struct round_timer timer;
		round_timer_start(&timer);

		/* Checks first: an answer never waits behind the manager's messages or the round's other work. */
		if (probe_link && ((probe_index >= 0 && ready > 0 && waits[probe_index].revents) || !link_buffer_empty(probe_link) || !link_writer_empty(probe_lw))) {
			serve_probe_link(manager, &round);
		}
		if (!probe_manager(manager, &round)) {
			break;
		}
		round_timer_step(&timer, "probe");

		/* Handle the messages already in the link's buffer until the budget expires, as the manager does, so that a
		 * long task, such as one with thousands of inputs, is read at once rather than one line per round. A message
		 * is handled only once its first line is whole in the buffer, and its body, if any, is read as it arrives, so
		 * the loop never waits for the manager (whole-message rule, see "Timeouts" above ROUND_BUDGET). */
		int ok = 1;
		while (ok && !abort_flag && manager_activity) {
			if (manager_body) {
				ok = continue_manager_body(manager, &round);
				if (manager_body) {
					break;
				}
			} else {
				line = link_buffer_has_line(manager);
				if (line != 1) {
					break;
				}
				ok = handle_manager(manager);
				line = 0;
			}
			if (budget_expired(&round)) {
				break;
			}
		}
		if (ok && (manager_body || line == -1)) {
			/* While the probe link judges the manager, a message stalled on the control link waits for the stall
			 * bound, as a stalled queue does (manager_queue_stalled()). */
			int timeout = vine_worker_options_timeout(options, manager_body ? options->active_timeout : options->idle_timeout);
			if (manager_probe_timeout() && manager_stall_timeout) {
				timeout = manager_stall_timeout;
			}
			if (timestamp_monotonic() - link_last_read(manager) >= (timestamp_t)timeout * USECOND) {
				debug(D_NOTICE, "the manager sent part of a message and nothing more for %d s, disconnecting", timeout);
				break;
			}
		}

		round_timer_step(&timer, "manager-messages");

		/* Replies leave at once. */
		if (!link_writer_send_async(manager_lw, round.end)) {
			debug(D_VINE, "failed to send to the manager");
			break;
		}
		if (manager_queue_stalled(manager)) {
			int stall = manager_probe_timeout() ? manager_stall_timeout : vine_worker_options_timeout(options, 0);
			debug(D_NOTICE, "the manager took and sent nothing on the control link for %d s, disconnecting", stall);
			break;
		}
		vine_process_libraries_send(round.end);
		round_timer_step(&timer, "send");

		expire_procs_running();

		ok &= handle_completed_tasks(manager);
		reap_killed_processes(0);
		reap_vault_stores();
		round_timer_step(&timer, "completed-tasks");

		continue_stageout(manager, &round);
		round_timer_step(&timer, "stage-out");

		continue_lose(manager, &round);
		round_timer_step(&timer, "lose");

		ok &= vine_cache_check_xfer_files(cache_manager, manager);
		round_timer_step(&timer, "finished-transfers");

		measure_worker_resources();

		if (!enforce_worker_promises(manager)) {
			finish_running_tasks(VINE_RESULT_FORSAKEN);
			abort_flag = 1;
			break;
		}

		/* end a running processes if goes above its declared limits.
		 * Mark offending process as RESOURCE_EXHASTION. */
		round_timer_step(&timer, "resources");
		continue_disk_measurement(&round);
		round_timer_step(&timer, "disk-measurement");

		/* end running processes if worker resources are exhasusted, and marked
		 * them as FORSAKEN, so they can be resubmitted somewhere else. */
		if (!enforce_worker_limits(manager)) {
			finish_running_tasks(VINE_RESULT_FORSAKEN);
			// finish all tasks, disconnect from manager, but don't kill the worker (no abort_flag = 1)
			break;
		}

		/* Periodically start some pending transfers. */
		vine_cache_start_transfers(cache_manager);

		/* Check all known libraries if they are ready to execute functions. */
		check_libraries_ready(manager);
		round_timer_step(&timer, "transfers-libraries");

		int task_event = 0;
		if (ok) {
			struct vine_process *p;
			int visited;
			int waiting = list_size(procs_waiting);

			for (visited = 0; visited < waiting; visited++) {
				p = list_pop_head(procs_waiting);
				if (!p) {
					break;
				} else if (process_ready_to_run_now(p, cache_manager, manager)) {
					start_process(p, manager);
					task_event++;
				} else if (process_can_run_eventually(p, cache_manager, manager)) {
					list_push_tail(procs_waiting, p);
				} else {
					forsake_waiting_process(manager, p);
					task_event++;
				}
			}
		}

		round_timer_step(&timer, "task-start");

		if (ok) {
			if (vine_watcher_check(watcher)) {
				send_message("available_results\n");
			}
			if (itable_size(procs_complete) > 0) {
				send_complete_tasks(manager);
			}
			if (task_event > 0) {
				send_stats_update(manager);
			}
		}

		round_timer_step(&timer, "task-reports");

		/* Delete what was moved to the trash, after everything else this round. */
		int trash_done = trash_empty_budget(&round);
		timestamp_t round_length = round_timer_finish(&timer, "trash", &round_report, &round_summary);

		if (!ok) {
			break;
		}

		work_remains = !link_buffer_empty(manager) || list_size(procs_stageout) > 0 || lose_sequence || disk_measurement_active || !trash_done;

		// Reset options->idle_stoptime if something interesting is happening at this worker.
		if (list_size(procs_waiting) > 0 || itable_size(procs_table) > 0 || itable_size(procs_complete) > 0) {
			reset_idle_timer();
		}

		/* A round longer than X breaks the response time that this worker declared to the manager. */
		if (options->response_timeout > 0 && round_length > (timestamp_t)options->response_timeout * USECOND) {
			debug(D_NOTICE, "a round of the main loop took %.3f s, longer than the response time %d s; its slowest step was %s (%.3f s)", round_length / 1e6, options->response_timeout, timer.slowest, timer.slowest_time / 1e6);
		}

		/* The longest round of each interval, and its slowest step, for measurements of the response time. */
		if (round_window_length(&round_summary) >= (timestamp_t)ROUND_SUMMARY_INTERVAL * USECOND) {
			struct round_window *w = &round_summary;
			debug(D_VINE, "round summary: seconds=%.1f rounds=%" PRId64 " round_max_us=%" PRIu64 " step=%s step_us=%" PRIu64, round_window_length(w) / 1e6, w->rounds, (uint64_t)w->longest, w->step, (uint64_t)w->step_time);
			round_window_reset(w);
		}
	}
}

/*
Open the probe link of a worker that declares its response time X (see "Probe link" in vine_manager.c): a second
connection to the manager's port, set up as the control link is (TLS, password), whose first line names this worker,
probe <worker-id>. It carries only the manager's checks and the answers to them, so a check never waits behind other
data, and the main loop reads it in every round. Setting it up waits like the control link's handshake, before the
main loop starts. If it cannot be opened, the checks stay on the control link.
*/
static void open_probe_link(int port, const char *host, int use_ssl)
{
	struct link *link = link_connect(current_manager_address->addr, port, options->idle_stoptime);
	if (!link) {
		debug(D_NOTICE, "could not open the probe link to %s:%d: %s; checks stay on the control link", current_manager_address->addr, port, strerror(errno));
		return;
	}
	link_set_idle_timeout(link, vine_worker_options_timeout(options, 0));

	if (options->ssl_requested || use_ssl) {
		const char *sni_host = options->tls_sni ? options->tls_sni : host;
		if (link_ssl_wrap_connect(link, sni_host) < 1) {
			debug(D_NOTICE, "could not set up ssl on the probe link; checks stay on the control link");
			link_close(link);
			return;
		}
	}

	link_tune(link, LINK_TUNE_INTERACTIVE);

	if (options->password && !link_auth_password(link, options->password, options->idle_stoptime)) {
		debug(D_NOTICE, "the manager refused the password on the probe link; checks stay on the control link");
		link_close(link);
		return;
	}

	struct link_writer *lw = link_writer_create(link);
	if (!lw) {
		link_close(link);
		return;
	}
	char line[VINE_LINE_MAX];
	int length = snprintf(line, sizeof(line), "probe %s\n", worker_id);
	debug(D_VINE, "tx probe: probe %s", worker_id);
	link_writer_push(lw, line, length);
	timestamp_t deadline = timestamp_monotonic() + (options->idle_stoptime > time(0) ? (timestamp_t)(options->idle_stoptime - time(0)) * 1000000 : 0);
	if (!link_writer_send_sync(lw, deadline, 0)) {
		debug(D_NOTICE, "could not identify the probe link to the manager; checks stay on the control link");
		link_writer_delete(lw);
		link_close(link);
		return;
	}

	probe_link = link;
	probe_lw = lw;
	debug(D_VINE, "opened the probe link to the manager");
}

/* Attempt to connect, authenticate, and work with the manager at this specific host and port. */

static int vine_worker_serve_manager_by_hostport(const char *host, int port, const char *verify_project, int use_ssl)
{
	if (!domain_name_cache_lookup(host, current_manager_address->addr)) {
		fprintf(stderr, "couldn't resolve hostname %s", host);
		return 0;
	}

	/*
	For the preliminary steps of password and project verification, we use the
	idle timeout, because we have not yet been assigned any work and should
	leave if the manager is not responsive.

	It is tempting to use a short timeout here, but DON'T. The name and
	password messages are ayncronous; if the manager is busy handling other
	workers, a short window is not enough for a response to come back.
	*/

	reset_idle_timer();

	struct link *manager = link_connect(current_manager_address->addr, port, options->idle_stoptime);

	if (!manager) {
		fprintf(stderr, "couldn't connect to %s:%d: %s\n", current_manager_address->addr, port, strerror(errno));
		return 0;
	}

	/* With the timeout framework on, every wait on the manager fails when it makes no progress for T, within the
	 * stoptime of each call, from the TLS handshake on. */
	link_set_idle_timeout(manager, vine_worker_options_timeout(options, 0));

	if (options->ssl_requested && !use_ssl) {
		fprintf(stderr, "vine_worker: --ssl was given, but manager %s:%d is not using ssl.\n", host, port);
		link_close(manager);
		return 0;
	} else if (options->ssl_requested || use_ssl) {
		const char *sni_host = options->tls_sni;
		if (!sni_host) {
			sni_host = host;
		}

		if (link_ssl_wrap_connect(manager, sni_host) < 1) {
			fprintf(stderr, "vine_worker: could not setup ssl connection.\n");
			link_close(manager);
			return 0;
		}
	}

	link_tune(manager, LINK_TUNE_INTERACTIVE);

	manager_lw = link_writer_create(manager);
	manager_link = manager;
	if (!manager_lw) {
		fprintf(stderr, "vine_worker: cannot allocate memory for the manager connection\n");
		link_close(manager);
		return 0;
	}

	char local_addr[LINK_ADDRESS_MAX];
	int local_port;
	link_address_local(manager, local_addr, &local_port);

	printf("connected to manager %s:%d via local address %s:%d\n", host, port, local_addr, local_port);
	debug(D_VINE, "connected to manager %s:%d via local address %s:%d", host, port, local_addr, local_port);

	if (options->password) {
		debug(D_VINE, "authenticating to manager");
		if (!link_auth_password(manager, options->password, options->idle_stoptime)) {
			fprintf(stderr, "vine_worker: wrong password for manager %s:%d\n", host, port);
			close_manager_link(manager);
			return 0;
		}
	}

	if (verify_project) {
		char line[VINE_LINE_MAX];
		debug(D_VINE, "verifying manager's project name");
		send_message("name\n");
		if (!link_writer_send_sync(manager_lw, timestamp_monotonic() + (options->idle_stoptime > time(0) ? (timestamp_t)(options->idle_stoptime - time(0)) * 1000000 : 0), 0) || !recv_message(manager, line, sizeof(line), options->idle_stoptime)) {
			debug(D_VINE, "no response from manager while verifying name");
			close_manager_link(manager);
			return 0;
		}

		if (strcmp(line, verify_project)) {
			fprintf(stderr, "vine_worker: manager has project %s instead of %s\n", line, verify_project);
			close_manager_link(manager);
			return 0;
		}
	}

	/* Setup the various directories in the workspace. */
	vine_workspace_prepare(workspace);

	/* Start the cache manager and scan for existing files. */
	cache_manager = vine_cache_create(workspace->cache_dir, options->max_transfer_procs);
	vine_cache_load(cache_manager);

	/* Start the transfer server, which serves up the cache directory. */
	if (!vine_transfer_server_start(cache_manager, manager, options->transfer_port_min, options->transfer_port_max)) {
		fprintf(stderr, "vine_worker: unable to bind transfer port (check --transfer-port or cluster permissions)\n");
	}

	measure_worker_resources();

	report_worker_ready(manager);

	if (options->response_timeout > 0) {
		open_probe_link(port, host, use_ssl);
	}

	vine_worker_serve_manager(manager);

	if (abort_signal_received) {
		send_message("info vacating %d\n", abort_signal_received);
	}

	last_task_received = 0;
	results_to_be_sent_msg = 0;
	lose_sequence = 0;

	disconnect_manager(manager);
	printf("disconnected from manager %s:%d\n", host, port);

	/* Do these in the opposite order of setup: */

	/* Stop the transfer server from serving the cache directory. */
	vine_transfer_server_stop();

	/* A disk measurement in progress belongs to this manager's cache. */
	stop_disk_measurement();

	/* Remove all cached files of workflow or less. */
	vine_cache_prune(cache_manager, VINE_CACHE_LEVEL_WORKFLOW);

	/* Stop the cache manager. */
	vine_cache_delete(cache_manager);
	cache_manager = 0;

	/* Clean up the workspace and remove state from this manager. */
	vine_workspace_cleanup(workspace);

	return 1;
}

/* Attempt to connect and work with any opf the managers in this list. */

static int vine_worker_serve_manager_by_hostport_list(struct list *manager_addresses, int use_ssl)
{
	int result = 0;

	/* keep trying managers in the list, until all manager addresses
	 * are tried, or a succesful connection was done */
	LIST_ITERATE(manager_addresses, current_manager_address)
	{
		result = vine_worker_serve_manager_by_hostport(current_manager_address->host,
				current_manager_address->port,
				/*verify name*/ 0,
				use_ssl);
		if (result) {
			break;
		}
	}

	return result;
}

static struct list *interfaces_to_list(const char *canonical_host_or_addr, int port, struct jx *host_aliases)
{
	struct list *l = list_create();
	struct jx *host_alias;

	int found_canonical = 0;

	if (host_aliases) {
		for (void *i = NULL; (host_alias = jx_iterate_array(host_aliases, &i));) {
			const char *address = jx_lookup_string(host_alias, "address");

			if (!address) {
				warn(D_NOTICE, "Skipping interface entry with missing or invalid 'address' field.");
				continue;
			}

			if (strcmp(canonical_host_or_addr, address) == 0) {
				found_canonical = 1;
			}

			// copy ip addr to hostname to work as if the user had entered a particular ip
			// for the manager.
			struct manager_address *m = calloc(1, sizeof(*m));
			strncpy(m->host, address, DOMAIN_NAME_MAX - 1);
			m->port = port;

			list_push_tail(l, m);
		}
	}

	if (host_aliases && !found_canonical) {
		warn(D_NOTICE, "Did not find the manager address '%s' in the list of interfaces.", canonical_host_or_addr);
	}

	if (!found_canonical) {
		/* We get here if no interfaces were defined, or if canonical_host_or_addr was not found in the
		 * interfaces. */

		struct manager_address *m = calloc(1, sizeof(*m));
		strncpy(m->host, canonical_host_or_addr, DOMAIN_NAME_MAX - 1);
		m->port = port;

		list_push_tail(l, m);
	}

	return l;
}

/* Attempt to connect and work with managers found in the catalog matching a project regex. */

static int vine_worker_serve_manager_by_name(const char *catalog_hosts, const char *project_regex)
{
	struct list *managers_list = vine_catalog_query_cached(catalog_hosts, -1, project_regex);

	debug(D_VINE, "project name %s matches %d managers", project_regex, list_size(managers_list));

	if (list_size(managers_list) == 0)
		return 0;

	// shuffle the list by r items to distribute the load across managers
	int r = rand() % list_size(managers_list);
	int i;
	for (i = 0; i < r; i++) {
		list_push_tail(managers_list, list_pop_head(managers_list));
	}

	static struct manager_address *last_addr = NULL;

	while (1) {
		struct jx *jx = list_peek_head(managers_list);

		const char *project = jx_lookup_string(jx, "project");
		const char *name = jx_lookup_string(jx, "name");
		const char *addr = jx_lookup_string(jx, "address");
		const char *pref = jx_lookup_string(jx, "manager_preferred_connection");
		struct jx *host_aliases = jx_lookup(jx, "network_interfaces");
		int port = jx_lookup_integer(jx, "port");
		int use_ssl = jx_lookup_boolean(jx, "ssl");

		// give priority to worker's preferred connection option
		if (options->preferred_connection) {
			pref = options->preferred_connection;
		}

		if (last_addr) {
			if (time(0) > options->idle_stoptime && strcmp(addr, last_addr->host) == 0 && port == last_addr->port) {
				if (list_size(managers_list) < 2) {
					free(last_addr);
					last_addr = NULL;

					/* convert options->idle_stoptime into connect_stoptime (e.g., time already
					 * served). */
					options->connect_stoptime = options->idle_stoptime;
					debug(D_VINE, "Previous idle disconnection from only manager available project=%s name=%s addr=%s port=%d", project, name, addr, port);

					return 0;
				} else {
					list_push_tail(managers_list, list_pop_head(managers_list));
					continue;
				}
			}
		}

		int result;

		if (pref && strcmp(pref, "by_hostname") == 0) {
			debug(D_VINE, "selected manager with project=%s hostname=%s addr=%s port=%d", project, name, addr, port);
			manager_addresses = interfaces_to_list(name, port, NULL);
		} else if (pref && strcmp(pref, "by_apparent_ip") == 0) {
			debug(D_VINE, "selected manager with project=%s apparent_addr=%s port=%d", project, addr, port);
			manager_addresses = interfaces_to_list(addr, port, NULL);
		} else {
			debug(D_VINE, "selected manager with project=%s addr=%s port=%d", project, addr, port);
			manager_addresses = interfaces_to_list(addr, port, host_aliases);
		}

		result = vine_worker_serve_manager_by_hostport_list(manager_addresses, use_ssl);

		struct manager_address *m;
		while ((m = list_pop_head(manager_addresses))) {
			free(m);
		}
		list_delete(manager_addresses);
		manager_addresses = NULL;

		if (result) {
			free(last_addr);
			last_addr = calloc(1, sizeof(*last_addr));
			strncpy(last_addr->host, addr, DOMAIN_NAME_MAX - 1);
			last_addr->port = port;
		}

		return result;
	}
}

static void vine_worker_serve_managers()
{
	int backoff_interval = options->init_backoff_interval;

	while (1) {
		int result = 0;

		if (options->initial_ppid != 0 && getppid() != options->initial_ppid) {
			debug(D_NOTICE, "parent process exited, shutting down\n");
			break;
		}

		measure_worker_resources();
		if (!enforce_worker_promises(NULL)) {
			abort_flag = 1;
			break;
		}

		if (options->project_regex) {
			result = vine_worker_serve_manager_by_name(options->catalog_hosts, options->project_regex);
		} else {
			result = vine_worker_serve_manager_by_hostport_list(manager_addresses, /* use ssl only if --ssl */ options->ssl_requested);
		}

		/*
		If the last attempt was a succesful connection, then reset the backoff_interval,
		and the connect timeout, then try again if a project name was given.
		If the connect attempt failed, then slow down the retries.
		*/

		if (result) {
			if (options->single_shot_mode) {
				debug(D_DEBUG, "stopping: single shot mode");
				break;
			}
			backoff_interval = options->init_backoff_interval;
			options->connect_stoptime = time(0) + options->connect_timeout;

			if (!options->project_regex && (time(0) > options->idle_stoptime)) {
				debug(D_NOTICE, "stopping: no other managers available");
				break;
			}
		} else {
			backoff_interval = MIN(backoff_interval * 2, options->max_backoff_interval);
		}

		if (abort_flag) {
			debug(D_NOTICE, "stopping: abort signal received");
			break;
		}

		if (time(0) > options->connect_stoptime) {
			debug(D_NOTICE, "stopping: could not connect after %d seconds.", options->connect_timeout);
			break;
		}

		sleep(backoff_interval);
	}
}

/* Generate a unique worker ID string from local information. */

static char *make_worker_id()
{
	char *salt_and_pepper = string_format("%d%d%d", getpid(), getppid(), rand());

	unsigned char digest[MD5_DIGEST_LENGTH];
	md5_buffer(salt_and_pepper, strlen(salt_and_pepper), digest);

	char *id = string_format("worker-%s", md5_to_string(digest));

	free(salt_and_pepper);

	return id;
}

static void handle_abort(int sig)
{
	abort_flag = 1;
	abort_signal_received = sig;
	wake_main_loop();
}

static void handle_sigchld(int sig)
{
	sigchld_received_flag = 1;
	wake_main_loop();
}

struct list *parse_manager_addresses(const char *specs, int default_port)
{
	struct list *managers = list_create();

	char *managers_args = xxstrdup(specs);

	char *next_manager = strtok(managers_args, ";");
	while (next_manager) {
		char host[DOMAIN_NAME_MAX];
		int port = default_port;

		if (!address_parse_hostport(next_manager, host, &port, default_port)) {
			fatal("Invalid manager address '%s'", next_manager);
		}

		if (port < 1) {
			fatal("Invalid port for manager '%s'", next_manager);
		}

		struct manager_address *m = calloc(1, sizeof(*m));
		snprintf(m->host, sizeof(m->host), "%s", host);
		m->port = port;

		list_push_tail(managers, m);
		next_manager = strtok(NULL, ";");
	}
	free(managers_args);

	return (managers);
}

/* Set up initial shared data structures. */

void vine_worker_create_structures()
{
	procs_table = itable_create(0);
	procs_running = itable_create(0);
	procs_deadlines = priority_queue_create(0);
	procs_waiting = list_create();
	procs_complete = itable_create(0);
	procs_stageout = list_create();
	procs_killed = itable_create(0);
	vault_stores = itable_create(0);
	procs_killed_functions = itable_create(0);
	disk_measurement_tasks = list_create();

	current_transfers = hash_table_create(0, 0);

	watcher = vine_watcher_create();

	total_resources = vine_resources_create();

	worker_id = make_worker_id();
}

/* Final cleanup of all worker structures before exiting */

static void vine_worker_delete_structures()
{
	if (worker_id)
		free(worker_id);

	if (total_resources)
		vine_resources_delete(total_resources);
	if (watcher)
		vine_watcher_delete(watcher);
	if (current_transfers)
		hash_table_delete(current_transfers);

	if (procs_table)
		itable_delete(procs_table);
	if (procs_running)
		itable_delete(procs_running);
	if (procs_deadlines) {
		struct process_deadline *d;
		while ((d = priority_queue_pop(procs_deadlines))) {
			free(d);
		}
		priority_queue_delete(procs_deadlines);
	}
	if (procs_complete)
		itable_delete(procs_complete);
	if (procs_stageout)
		list_delete(procs_stageout);
	if (procs_killed)
		itable_delete(procs_killed);
	if (procs_killed_functions) {
		itable_clear(procs_killed_functions, free);
		itable_delete(procs_killed_functions);
	}
	if (disk_measurement_tasks)
		list_delete(disk_measurement_tasks);
	if (procs_waiting)
		list_delete(procs_waiting);
}

int main(int argc, char *argv[])
{
	/* This must come first in main, allows us to change process titles in ps later. */
	change_process_title_init(argv);

	/* Pass the program name to the debug subsystem */
	debug_config(argv[0]);

	/* Start the clock on the worker operation. */
	worker_start_time = timestamp_get();

	/* The random number generator must be initialized exactly once at startup. */
	random_init();

	/* Allocate all of the data structures to track tasks an files. */
	vine_worker_create_structures();

	/* Create the options structure with defaults. */
	options = vine_worker_options_create();

	/* Now process the command line options */
	vine_worker_options_get(options, argc, argv);

	cctools_version_debug(D_DEBUG, argv[0]);

	/* Print command line when debugging output enabled */
	debug(D_VINE, "worker command line:");
	int i;
	for (i = 0; i < argc; i++) {
		debug(D_VINE, "    argv %d: %s", i, argv[i]);
	}

	/* The caller must either provide a project regex or an explicit manager host and port. */
	if (!options->project_regex) {
		if ((argc - optind) < 1 || (argc - optind) > 2) {
			vine_worker_options_show_help(argv[0], options);
			exit(1);
		}

		int default_manager_port = (argc - optind) == 2 ? atoi(argv[optind + 1]) : 0;
		manager_addresses = parse_manager_addresses(argv[optind], default_manager_port);

		if (list_size(manager_addresses) < 1) {
			vine_worker_options_show_help(argv[0], options);
			fatal("No manager has been specified");
		}
	}

	/* Set up signal handlers so that they call dummy functions that interrupt I/O operations. */
	signal(SIGTERM, handle_abort);
	signal(SIGQUIT, handle_abort);
	signal(SIGINT, handle_abort);
	// Also do cleanup on SIGUSR1 & SIGUSR2 to allow using -notify and -l s_rt= options if submitting
	// this worker process with SGE qsub. Otherwise task processes are left running when SGE
	// terminates this process with SIGKILL.
	signal(SIGUSR1, handle_abort);
	signal(SIGUSR2, handle_abort);
	signal(SIGCHLD, handle_sigchld);

	/* Neither end of the wake pipe blocks, and tasks do not inherit it. */
	if (pipe(wake_pipe) == 0) {
		for (int i = 0; i < 2; i++) {
			fcntl(wake_pipe[i], F_SETFL, O_NONBLOCK);
			fcntl(wake_pipe[i], F_SETFD, FD_CLOEXEC);
		}
		wake_link = link_attach_to_fd(wake_pipe[0]);
	}

	/* Create the workspace directory and move there. */
	workspace = vine_workspace_create(options->workspace_dir);
	if (!workspace) {
		fprintf(stderr, "vine_worker: failed to setup workspace directory.\n");
		exit(1);
	}

	/* Check that programs can actually execute in the workspace, this is an occasional problem with HPCs. */
	if (!vine_workspace_check(workspace)) {
		return 1;
	}

	/* Move to the workspace directory. */
	chdir(workspace->workspace_dir);

	/* A worker that was killed before it disconnected leaves its task sandboxes, partial transfers, and trash in a
	 * workspace given with --workspace. A task of a later worker with the same task id would then find a sandbox that
	 * holds the files of the earlier task, so everything but the cache, which vine_cache_load() checks, is removed. */
	trash_setup(workspace->trash_dir);
	vine_workspace_cleanup(workspace);

	/* If the total number of cores was not set manually, fix it to the observed number of cores. */
	if (options->cores_total < 1) {
		options->cores_total = load_average_get_cpus();
	}

	options->connect_stoptime = time(0) + options->connect_timeout;

	/* Display the available resources once at startup. */
	measure_worker_resources();
	printf("vine_worker: using %lf cores, %lf MB memory, %lf MB disk, %lf gpus\n",
			total_resources->cores.total,
			total_resources->memory.total,
			total_resources->disk.total,
			total_resources->gpus.total);

	/* If a GPU is installed, then display and describe as a feature. */
	char *gpu_name = gpu_name_get();
	if (gpu_name) {
		printf("vine_worker: gpu is called feature \"%s\"\n", gpu_name);
		hash_table_insert(options->features, gpu_name, "feature");
		free(gpu_name);
	}

	/* MAIN LOOP: get to work */
	vine_worker_serve_managers();

	/* Clean up data structures to satisfy valgrind at process exit. */

	close_wake_pipe();

	vine_workspace_delete(workspace);
	workspace = 0;
	vine_worker_delete_structures();
	vine_worker_options_delete(options);
	options = 0;

	debug_close();

	return 0;
}

/* vim: set noexpandtab tabstop=4: */
