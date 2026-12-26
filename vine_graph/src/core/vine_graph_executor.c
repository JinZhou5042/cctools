/*
Copyright (C) 2026- The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

/* The run of a graph: its creation and its end, its settings, the tasks of its nodes, the submissions and the other
 * calls that it takes from the frontend, the removal of nodes, and the loop that advances it. What the threads of the
 * frontend call during a run is in vine_graph_frontend.c, and what keeps the results of a run through lost Workers and
 * failed tasks is in vine_graph_recovery.c. */

#include "vine_graph_internal.h"

#include <dirent.h>
#include <errno.h>
#include <inttypes.h>
#include <limits.h>
#include <math.h>
#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
#include <sys/stat.h>

#include "debug.h"
#include "macros.h"
#include "mkdir_recursive.h"
#include "path_disk_size_info.h"
#include "skip_list.h"
#include "stringtools.h"
#include "unlink_recursive.h"
#include "xxmalloc.h"

#include "vine_file.h"
#include "vine_manager.h"
#include "vine_task.h"
#include "vine_temp.h"

/* Dropped nodes removed per step of the run, so a step never spends long on removals. */
#define VINE_GRAPH_REMOVALS_PER_STEP 256

/* Seconds between checks of the nodes of a profile other than the default against the largest connected Worker. A node
 * is reported when two checks in a row find it waiting while every connected Worker is smaller than its request. */
#define VINE_GRAPH_CORES_CHECK_SECONDS 5

/* Microseconds for which a step of the run handles calls of the frontend, so that a long submission does not keep the
 * Manager from its Workers. */
#define VINE_GRAPH_CALLS_PER_STEP_US 50000

/* Bytes at the end of the log of a library that failed to start which the user is shown. */
#define VINE_GRAPH_LIBRARY_LOG_TAIL 4096

/* Seconds for which the run thread waits at most before it looks whether something is due. */
#define VINE_GRAPH_STEP_SECONDS 1

/* Seconds between checks whether the run is stuck. */
#define VINE_GRAPH_STUCK_CHECK_SECONDS 1

/* A look for lost outputs waits this many times as long as the last one took, so looks take at most 5% of the time. */
#define VINE_GRAPH_LOSS_PAUSE 20

/* Gigabytes of outputs that the vault keeps by default, and the part of them in memory. */
#define VINE_GRAPH_VAULT_DISK_DEFAULT 1536
#define VINE_GRAPH_VAULT_MEMORY_DEFAULT 1

static void vine_graph_executor_undeclare_source(struct vine_graph_executor *e, struct vine_graph_source *source);
static int vine_graph_executor_intern_profile(struct vine_graph_executor *e, const struct vine_graph_profile *given);
static void vine_graph_executor_drop_node(struct vine_graph_executor *e, struct vine_graph_node *node);

/*************************************************************/
/* The lock */
/*************************************************************/

/* Counts the forks that led to this process. A child inherits the lock in whatever state the run thread had it, and no
 * run thread, so every call for an executor of another process does nothing. */
static int vine_graph_process;

static pthread_once_t vine_graph_process_once = PTHREAD_ONCE_INIT;

static void vine_graph_note_fork(void)
{
	vine_graph_process++;
}

static void vine_graph_watch_forks(void)
{
	pthread_atfork(NULL, NULL, vine_graph_note_fork);
}

/* Take the lock. Return zero without it for no executor, or for one of another process. */
int vine_graph_executor_lock(struct vine_graph_executor *e)
{
	if (!e || e->process != vine_graph_process) {
		return 0;
	}
	pthread_mutex_lock(&e->lock);
	return 1;
}

void vine_graph_executor_unlock(struct vine_graph_executor *e)
{
	pthread_mutex_unlock(&e->lock);
}

/* Take the lock for a call of the frontend, which does nothing once the executor was stopped. */
int vine_graph_executor_enter(struct vine_graph_executor *e)
{
	if (!vine_graph_executor_lock(e)) {
		return 0;
	}
	if (e->closed) {
		vine_graph_executor_unlock(e);
		return 0;
	}
	return 1;
}

/* Look up a node by id. Only the run thread may use the node after this, since it alone removes nodes. */
struct vine_graph_node *vine_graph_executor_get_node(struct vine_graph_executor *e, uint64_t node_id)
{
	if (!vine_graph_executor_lock(e)) {
		return NULL;
	}
	struct vine_graph_node *node = vine_graph_get_node(e->graph, node_id);
	vine_graph_executor_unlock(e);
	return node;
}

/*************************************************************/
/* Id queues */
/*************************************************************/

/* Append an id. A full array first drops the ids already popped when they are at least half of it, and otherwise
 * doubles, so each id is moved a constant number of times on average. */
void vine_graph_id_queue_push(struct vine_graph_id_queue *q, uint64_t id)
{
	if (q->tail == q->capacity) {
		if (q->head > 0 && q->head >= q->capacity / 2) {
			memmove(q->ids, q->ids + q->head, sizeof(*q->ids) * (q->tail - q->head));
			q->tail -= q->head;
			q->head = 0;
		} else {
			q->capacity = q->capacity ? 2 * q->capacity : 64;
			q->ids = xxrealloc(q->ids, sizeof(*q->ids) * q->capacity);
		}
	}
	q->ids[q->tail++] = id;
}

/* Remove and return the oldest id, or zero when the queue is empty. An emptied queue starts again at the front of its
 * array, which it keeps for the next ids. */
static uint64_t vine_graph_id_queue_pop(struct vine_graph_id_queue *q)
{
	if (q->head == q->tail) {
		return 0;
	}
	uint64_t id = q->ids[q->head++];
	if (q->head == q->tail) {
		q->head = q->tail = 0;
	}
	return id;
}

/*************************************************************/
/* Lifecycle and settings */
/*************************************************************/

/* Tuning of the Manager that suits the execution of graphs, which a frontend may change afterwards. */
static const struct {
	const char *name;
	double value;
} vine_graph_manager_tuning[] = {
		{"worker-source-max-transfers", 100},
		{"max-retrievals", -1},
		{"prefer-dispatch", 1},
		{"transient-error-interval", 1},
		{"temp-replica-count", 1},
		{"enforce-worker-eviction-interval", -1},
		{"shift-disk-load", 0},
		{"clean-redundant-replicas", 0},
		/* Instances of the library in a row that may die before they complete a call before the library is removed and the
		 * run fails. One that dies before it runs a task, as on a Worker without the environment that it needs, dies
		 * again on every Worker, and each death prints a notice. */
		{"max-library-retries", 3},
};

/* Create an executor whose vault keeps its copies in vault_directory, and everything else in directory. */
static struct vine_graph_executor *vine_graph_executor_make(struct vine_manager *manager, const char *directory, const char *vault_directory, int low_port, int high_port)
{
	if (manager && !directory) {
		return NULL;
	}
	struct vine_graph_executor *e = calloc(1, sizeof(*e));
	if (!e) {
		return NULL;
	}
	e->graph = vine_graph_create();
	if (!e->graph) {
		free(e);
		return NULL;
	}
	e->vault_disk_limit = VINE_GRAPH_VAULT_DISK_DEFAULT;
	e->vault_memory_limit = VINE_GRAPH_VAULT_MEMORY_DEFAULT;
	if (manager) {
		e->vault = vine_graph_vault_create(manager, vault_directory, low_port, high_port);
		if (!e->vault) {
			vine_graph_delete(e->graph);
			free(e);
			return NULL;
		}
		e->directory = xxstrdup(directory);
		/* The graph runs nodes again itself when their outputs are lost. */
		vine_disable_recovery_tasks(manager);
		for (size_t i = 0; i < sizeof(vine_graph_manager_tuning) / sizeof(vine_graph_manager_tuning[0]); i++) {
			vine_tune(manager, vine_graph_manager_tuning[i].name, vine_graph_manager_tuning[i].value);
		}
		vine_graph_vault_set_limits(e->vault, (int64_t)(e->vault_disk_limit * 1e9), (int64_t)(e->vault_memory_limit * 1e9));
	}
	e->manager = manager;
	pthread_once(&vine_graph_process_once, vine_graph_watch_forks);
	e->process = vine_graph_process;
	pthread_mutex_init(&e->lock, NULL);
	pthread_cond_init(&e->awake, NULL);
	pthread_cond_init(&e->stepped, NULL);
	e->steps = priority_queue_create(0);
	e->calls_end = &e->calls;
	e->sources = hash_table_create(0, 0);
	e->task_id_to_node = itable_create(0);
	e->fit_nodes = itable_create(0);
	e->profile_ids = hash_table_create(0, 0);
	e->attempts = itable_create(0);
	struct vine_graph_profile default_profile = {1, 0, 0, 0, 0, 0};
	vine_graph_executor_intern_profile(e, &default_profile);
	vine_graph_outputs_init(&e->outputs, e->graph);
	e->checkpoint_failed = list_create();
	e->sync_waiting = set_create(0);
	e->fetch_pending = set_create(0);
	e->fetch_ready = list_create();
	e->fetch_small = list_create();
	e->copies = itable_create(0);
	e->copy_tasks = itable_create(0);
	e->priority_mode = VINE_GRAPH_PRIORITY_LARGEST_INPUT_FIRST;
	e->max_retries = 5;
	e->time_first_task_dispatched = UINT64_MAX;
	e->cut_setting = -1;
	e->first_unfinished = 1;
	e->window.start = e->window.sampled = timestamp_get();
	return e;
}

struct vine_graph_executor *vine_graph_executor_create(struct vine_manager *manager, const char *directory, int low_port, int high_port)
{
	return vine_graph_executor_make(manager, directory, directory, low_port, high_port);
}

/* Set a variable of the environment, or remove it without a value. */
static void vine_graph_set_environment(const char *name, const char *value)
{
	if (value) {
		setenv(name, value, 1);
	} else {
		unsetenv(name);
	}
}

/* Make a directory with a name of its own in another one, which is made too. Return its owned absolute path, or NULL. */
static char *vine_graph_make_directory(const char *parent, const char *prefix)
{
	if (mkdir_recursive(parent, 0777) != 0 && errno != EEXIST) {
		return NULL;
	}
	char *path = string_format("%s/%s-XXXXXX", parent, prefix);
	char *full = mkdtemp(path) ? realpath(path, NULL) : NULL;
	free(path);
	return full;
}

/* Make a temporary key and certificate in a directory of their own. Return its owned path, or NULL. */
static char *vine_graph_make_certificate(const char *parent)
{
	char *directory = vine_graph_make_directory(parent, "ssl");
	if (!directory) {
		return NULL;
	}
	char *quoted = string_escape_shell(directory);
	char *command = string_format("cd %s && openssl req -x509 -newkey rsa:4096 -keyout key -out cert -sha256 -days 365 -nodes -batch >/dev/null 2>&1", quoted);
	int status = system(command);
	free(command);
	free(quoted);
	if (status != 0) {
		unlink_recursive(directory);
		free(directory);
		return NULL;
	}
	return directory;
}

/* Make a Manager that listens on a port of the range of the options, which link_serve() reads from the environment. */
static struct vine_manager *vine_graph_make_manager(const struct vine_graph_options *o, const char *key, const char *cert)
{
	vine_set_runtime_info_path(o->run_info_path ? o->run_info_path : "vine-run-info");
	if (o->run_info_template) {
		vine_set_runtime_info_template(o->run_info_template);
	}
	const char *names[] = {"TCP_LOW_PORT", "TCP_HIGH_PORT"};
	const int ports[] = {o->low_port, o->high_port};
	char *before[2];
	for (int i = 0; i < 2; i++) {
		const char *value = getenv(names[i]);
		before[i] = value ? xxstrdup(value) : NULL;
		char *port = string_format("%d", ports[i]);
		setenv(names[i], port, 1);
		free(port);
	}
	struct vine_manager *manager = vine_ssl_create(0, key, cert);
	for (int i = 0; i < 2; i++) {
		vine_graph_set_environment(names[i], before[i]);
		free(before[i]);
	}
	if (manager && o->name) {
		vine_set_name(manager, o->name);
	}
	return manager;
}

/* Keep a journal in the directory of the vault, and take in what an earlier run left there. Return NULL, or the owned
 * reason why it is not possible. */
static char *vine_graph_executor_open_journal(struct vine_graph_executor *e, const char *directory)
{
	char *problem = NULL;
	e->journal = vine_graph_journal_open(e->vault, directory, &problem);
	if (!e->journal) {
		return problem;
	}
	e->equal = itable_create(0);
	int done = vine_graph_journal_size(e->journal);
	if (done > 0) {
		debug(D_NOTICE | D_VINE, "going on from %s, where earlier runs completed %d tasks", directory, done);
	}
	return NULL;
}

static struct vine_graph_executor *vine_graph_executor_open_run(struct vine_graph_options *o)
{
	if (o->low_port < 0 || o->high_port > 65535 || o->low_port > o->high_port) {
		snprintf(o->error, sizeof(o->error), "%d to %d is no range of ports", o->low_port, o->high_port);
		return NULL;
	}
	char *resume_path = NULL;
	if (o->resume_path) {
		/* The program may change its working directory. */
		resume_path = mkdir_recursive(o->resume_path, 0777) == 0 || errno == EEXIST ? realpath(o->resume_path, NULL) : NULL;
		if (!resume_path) {
			snprintf(o->error, sizeof(o->error), "could not create the directory %s to resume from: %s", o->resume_path, strerror(errno));
			return NULL;
		}
	}
	char *ssl_directory = NULL;
	char *key = o->ssl_key ? xxstrdup(o->ssl_key) : NULL;
	char *cert = o->ssl_cert ? xxstrdup(o->ssl_cert) : NULL;
	if (o->ssl && !key && !cert) {
		ssl_directory = vine_graph_make_certificate(o->run_info_path ? o->run_info_path : "vine-run-info");
		if (!ssl_directory) {
			snprintf(o->error, sizeof(o->error), "could not create a temporary SSL key and certificate with openssl");
			free(resume_path);
			return NULL;
		}
		key = string_format("%s/key", ssl_directory);
		cert = string_format("%s/cert", ssl_directory);
	}
	struct vine_graph_executor *e = NULL;
	char *work_directory = NULL;
	struct vine_manager *manager = vine_graph_make_manager(o, key, cert);
	if (!manager) {
		snprintf(o->error, sizeof(o->error), "could not create a Manager on a port from %d to %d with its logs in %s", o->low_port, o->high_port, o->run_info_path ? o->run_info_path : "vine-run-info");
	} else {
		char *staging = o->staging_path ? string_format("%s/vine-staging", o->staging_path) : vine_get_path_staging(manager, NULL);
		work_directory = vine_graph_make_directory(staging, "vine-graph-work");
		char *vault = string_format("%s/vault", work_directory ? work_directory : staging);
		/* One port leaves none for the vault, which takes any then. */
		int range = o->low_port < o->high_port;
		if (work_directory && mkdir(vault, 0777) == 0) {
			e = vine_graph_executor_make(manager, vault, resume_path ? resume_path : vault, range ? o->low_port : 0, range ? o->high_port : 0);
		}
		if (!e) {
			snprintf(o->error, sizeof(o->error), "could not create the graph executor in %s: %s", staging, strerror(errno));
		}
		free(vault);
		free(staging);
	}
	free(key);
	free(cert);
	if (e) {
		e->owns_manager = 1;
		e->port = vine_port(manager);
		e->work_directory = work_directory;
		e->ssl_directory = ssl_directory;
		char *problem = resume_path ? vine_graph_executor_open_journal(e, resume_path) : NULL;
		if (problem) {
			snprintf(o->error, sizeof(o->error), "cannot resume from %s: %s", resume_path, problem);
			vine_graph_executor_delete(e);
			e = NULL;
		}
		free(problem);
		free(resume_path);
		return e;
	}
	free(resume_path);
	if (manager) {
		vine_delete(manager);
	}
	if (work_directory) {
		unlink_recursive(work_directory);
		free(work_directory);
	}
	if (ssl_directory) {
		unlink_recursive(ssl_directory);
		free(ssl_directory);
	}
	return NULL;
}

struct vine_graph_executor *vine_graph_executor_open(struct vine_graph_options *options)
{
	if (!options) {
		return NULL;
	}
	struct vine_graph_options o = *options;
	const char **strings[] = {&o.name, &o.ssl_key, &o.ssl_cert, &o.run_info_path, &o.run_info_template, &o.staging_path, &o.resume_path};
	for (size_t i = 0; i < sizeof(strings) / sizeof(strings[0]); i++) {
		*strings[i] = vine_graph_given(*strings[i]);
	}
	struct vine_graph_executor *e = vine_graph_executor_open_run(&o);
	memcpy(options->error, o.error, sizeof(o.error));
	return e;
}

/* Return non-zero for a task of this run, which may share the Manager with tasks of its caller. */
static int vine_graph_executor_owns_task(struct vine_graph_executor *e, uint64_t task_id)
{
	return itable_lookup(e->task_id_to_node, task_id) || itable_lookup(e->copy_tasks, task_id);
}

/* Stop only this run's tasks, before undeclaring their files. The Manager searches its ready list from the head for each
 * waiting task that it cancels, so these are cancelled in the order of that list, in which each one is at the head. Any
 * other order costs a pass over the list for each task. Waiting tasks of the caller that come first are still passed. */
static void vine_graph_executor_cancel_tasks(struct vine_graph_executor *e)
{
	if (!e->manager) {
		return;
	}
	struct list *tasks = list_create();
	struct vine_task *task;
	uint64_t id;
	SKIP_LIST_ITERATE(e->manager->ready_tasks, task)
	{
		if (vine_graph_executor_owns_task(e, task->task_id)) {
			list_push_tail(tasks, (void *)(uintptr_t)task->task_id);
		}
	}
	/* Then those on Workers. A Worker that is lost meanwhile returns its tasks to the ready list, which is short by then. */
	ITABLE_ITERATE(e->manager->tasks, id, task)
	{
		if (task->state != VINE_TASK_READY && vine_graph_executor_owns_task(e, id)) {
			if (task->state == VINE_TASK_RETRIEVED) {
				list_push_head(tasks, (void *)(uintptr_t)id);
			} else {
				list_push_tail(tasks, (void *)(uintptr_t)id);
			}
		}
	}
	void *item;
	LIST_ITERATE(tasks, item)
	{
		vine_cancel_by_task_id(e->manager, (int)(uintptr_t)item);
	}
	/* The Manager puts each cancelled task at the head of its retrieved list, so the newest is collected first, and those
	 * that had returned before come last. */
	while ((id = (uint64_t)(uintptr_t)list_pop_tail(tasks))) {
		task = vine_wait_for_task_id(e->manager, (int)id, 0);
		struct vine_graph_copy *copy = itable_remove(e->copy_tasks, id);
		if (copy) {
			vine_task_delete(task);
			vine_graph_copy_delete(e, copy);
		}
	}
	list_delete(tasks);
}

/* Take down everything of a stopped executor but what the frontend may still ask for: how each node ended and why. */
static void vine_graph_executor_clear(struct vine_graph_executor *e)
{
	if (e->cleared) {
		return;
	}
	e->cleared = 1;
	vine_graph_executor_refuse_reads(e);
	vine_graph_executor_cancel_tasks(e);
	if (e->journal && e->ended_well && !e->node_failed && !e->error) {
		vine_graph_journal_forget(e->journal);
	}
	/* The vault refers to files, so it goes first. */
	if (e->vault) {
		vine_graph_vault_delete(e->vault);
	}
	vine_graph_executor_note_store_error(e);
	if (e->journal) {
		vine_graph_journal_close(e->journal);
		e->journal = NULL;
		itable_delete(e->equal);
	}
	uint64_t file_id;
	struct vine_file *file;
	struct vine_graph_mount *output;
	ITABLE_ITERATE(e->graph->producers, file_id, output)
	{
		vine_undeclare_file(e->manager, output->file);
	}
	/* A library that failed too often was already removed by the Manager. */
	if (e->library_name && vine_manager_find_library_template(e->manager, e->library_name)) {
		vine_manager_remove_library(e->manager, e->library_name);
	}
	struct vine_graph_source *source;
	char *source_path;
	HASH_TABLE_ITERATE(e->sources, source_path, source)
	{
		vine_graph_executor_undeclare_source(e, source);
	}
	while ((source = e->unneeded)) {
		e->unneeded = source->next;
		vine_graph_executor_undeclare_source(e, source);
	}
	hash_table_delete(e->sources);
	struct vine_graph_node *node;
	uint64_t node_id;
	ITABLE_ITERATE(e->graph->nodes, node_id, node)
	{
		for (int i = 0; i < node->inputs.count; i++) {
			struct vine_graph_mount *mount = node->inputs.items[i];
			if (mount->owned) {
				vine_undeclare_file(e->manager, mount->file);
			}
		}
	}
	vine_graph_outputs_clear(&e->outputs);
	vine_graph_clear(e->graph);
	itable_delete(e->task_id_to_node);
	itable_delete(e->fit_nodes);
	struct vine_graph_attempts *attempts;
	ITABLE_ITERATE(e->attempts, node_id, attempts)
	{
		free(attempts->history);
		free(attempts);
	}
	itable_delete(e->attempts);
	free(e->profiles);
	hash_table_delete(e->profile_ids);
	/* Queued files hold references of their own. */
	struct list *queued[] = {e->checkpoint_failed, e->fetch_ready, e->fetch_small};
	for (size_t i = 0; i < sizeof(queued) / sizeof(queued[0]); i++) {
		while ((file = list_pop_head(queued[i]))) {
			vine_file_delete(file);
		}
		list_delete(queued[i]);
	}
	set_delete(e->sync_waiting);
	set_delete(e->fetch_pending);
	char *path;
	ITABLE_ITERATE(e->copies, file_id, path)
	{
		if (vine_graph_executor_owns_copy(e, path)) {
			unlink_recursive(path);
		}
		free(path);
	}
	itable_delete(e->copies);
	itable_delete(e->copy_tasks);
	free(e->directory);
	free(e->removable.ids);
	free(e->library_name);
	free(e->function_name);
	/* A call may still stop the executor, which must not wake a Manager that is gone. */
	pthread_mutex_lock(&e->lock);
	struct vine_manager *manager = e->manager;
	e->manager = NULL;
	pthread_mutex_unlock(&e->lock);
	if (e->owns_manager) {
		vine_delete(manager);
		unlink_recursive(e->work_directory);
		if (e->ssl_directory) {
			unlink_recursive(e->ssl_directory);
			free(e->ssl_directory);
		}
	}
}

void vine_graph_executor_delete(struct vine_graph_executor *e)
{
	vine_graph_executor_stop(e);
	/* A child of a fork cannot take down what belongs to its parent. */
	if (e && e->process == vine_graph_process) {
		vine_graph_executor_clear(e);
		vine_graph_delete(e->graph);
		vine_graph_pipes_delete(e->unused);
		vine_graph_store_close(e->store);
		priority_queue_delete(e->steps);
		free(e->error);
		free(e->work_directory);
		pthread_cond_destroy(&e->awake);
		pthread_cond_destroy(&e->stepped);
		pthread_mutex_destroy(&e->lock);
		free(e);
	}
}

/* Parse a non-negative integer setting. Return NULL, or what the setting accepts for an invalid value. */
static const char *vine_graph_parse_count(const char *value, int *count)
{
	char *end;
	long parsed = strtol(value, &end, 10);
	if (end == value || *end || parsed < 0 || parsed > INT_MAX) {
		return "it must be a non-negative integer";
	}
	*count = (int)parsed;
	return NULL;
}

/* Set one of the limits of the vault in GB. Return NULL, or what to use instead. */
static const char *vine_graph_executor_set_vault_limit(struct vine_graph_executor *e, double *limit, const char *value)
{
	char *end;
	double parsed = strtod(value, &end);
	if (end == value || *end || !(parsed >= 0 && parsed <= 1e9)) {
		return "use a number of GB, or 0 for no limit on disk or no results in memory";
	}
	*limit = parsed;
	if (e->vault) {
		vine_graph_vault_set_limits(e->vault, (int64_t)(e->vault_disk_limit * 1e9), (int64_t)(e->vault_memory_limit * 1e9));
	}
	return NULL;
}

/* Apply a setting. Return NULL, or a static explanation of what the setting accepts. */
static const char *vine_graph_executor_apply_setting(struct vine_graph_executor *e, const char *name, const char *value)
{
	if (strcmp(name, "task-priority-mode") == 0) {
		if (strcmp(value, "largest-input-first") == 0) {
			e->priority_mode = VINE_GRAPH_PRIORITY_LARGEST_INPUT_FIRST;
		} else if (strcmp(value, "depth-first") == 0) {
			e->priority_mode = VINE_GRAPH_PRIORITY_DEPTH_FIRST;
		} else if (strcmp(value, "fifo") == 0) {
			e->priority_mode = VINE_GRAPH_PRIORITY_FIFO;
		} else {
			return "use largest-input-first, depth-first, or fifo";
		}
		return NULL;
	} else if (strcmp(name, "max-retries") == 0) {
		return vine_graph_parse_count(value, &e->max_retries);
	} else if (strcmp(name, "release-outputs") == 0) {
		int release = 0;
		if (vine_graph_parse_count(value, &release) || release > 1) {
			return "use 1 to release outputs once their readers are durable, or 0 to keep every output";
		}
		e->outputs.release = release;
		return NULL;
	} else if (strcmp(name, "release-rule") == 0) {
		if (strcmp(value, "durable") == 0) {
			e->outputs.release_done = 0;
		} else if (strcmp(value, "done") == 0) {
			e->outputs.release_done = 1;
		} else {
			return "use durable to release outputs once their readers are durable, or done once their readers completed";
		}
		return NULL;
	} else if (strcmp(name, "checkpoint-outputs") == 0) {
		int checkpoint = 0;
		if (vine_graph_parse_count(value, &checkpoint) || checkpoint > 1) {
			return "use 1 to checkpoint outputs into the vault, or 0 to checkpoint none";
		}
		e->outputs.checkpoint = checkpoint;
		return NULL;
	} else if (strcmp(name, "checkpoint-sync") == 0) {
		int sync = 0;
		if (vine_graph_parse_count(value, &sync) || sync > 1) {
			return "use 1 to start the readers of an output only once it is in the vault, or 0 to start them at once";
		}
		e->outputs.sync = sync;
		return NULL;
	} else if (strcmp(name, "checkpoint-rate-limit") == 0) {
		char *end;
		double rate = strtod(value, &end);
		if (end == value || *end || !(rate >= 0 && rate <= 1e15)) {
			return "use the bytes per second of outputs whose checkpoints may start, or 0 for no limit";
		}
		e->rate_limit = rate;
		e->rate_tokens = 0;
		e->rate_time = timestamp_get();
		return NULL;
	} else if (strcmp(name, "checkpoint-cut") == 0) {
		int cut = -1;
		if (strcmp(value, "auto") != 0 && vine_graph_parse_count(value, &cut)) {
			return "use auto, 0 to anchor every output, or the number of generations per band";
		}
		e->cut_setting = cut;
		e->outputs.cut = MAX(cut, 0);
		e->overloaded_windows = 0;
		e->underloaded_windows = 0;
		return NULL;
	} else if (strcmp(name, "checkpoint-yield") == 0) {
		char *end;
		double seconds = strtod(value, &end);
		if (end == value || *end || !(seconds >= 0 && seconds <= 86400)) {
			return "use the seconds, at most 86400, that a large checkpoint waits for the readers of its node, or 0";
		}
		e->outputs.yield_us = (timestamp_t)(seconds * 1e6);
		return NULL;
	} else if (strcmp(name, "vault-disk-limit") == 0) {
		return vine_graph_executor_set_vault_limit(e, &e->vault_disk_limit, value);
	} else if (strcmp(name, "vault-memory-limit") == 0) {
		return vine_graph_executor_set_vault_limit(e, &e->vault_memory_limit, value);
	}
	return "unknown setting, neither of the graph nor tuning of the TaskVine Manager";
}

/* Apply a setting of the graph, or of the Manager that e has. Return NULL, or what is wrong with it. */
static const char *vine_graph_executor_apply(struct vine_graph_executor *e, const char *name, const char *value)
{
	if (!vine_tune_known(name)) {
		return vine_graph_executor_apply_setting(e, name, value);
	}
	char *end;
	double number = strtod(value, &end);
	if (end == value || *end || !isfinite(number)) {
		return "use a finite number, since it is tuning of the TaskVine Manager";
	}
	if (e->manager) {
		vine_tune(e->manager, name, number);
	}
	return NULL;
}

/* Return NULL, or why a setting is not possible. */
const char *vine_graph_check_setting(const char *name, const char *value)
{
	if (!name || !value) {
		return "a setting needs a name and a value";
	}
	/* Tuning only records settings, so a scratch executor applies the same rules without a Manager. */
	struct vine_graph_executor scratch = {0};
	return vine_graph_executor_apply(&scratch, name, value);
}

/*************************************************************/
/* Files of the frontend, and what a node requests */
/*************************************************************/

/* Declare the file of a source, for the first node that reads it. Return zero, or -1 when the Manager does not take
 * it. */
static int vine_graph_executor_declare_source(struct vine_graph_executor *e, struct vine_graph_source *source)
{
	if (source->file) {
		return 0;
	}
	if (source->url) {
		/* TaskVine finds the X509 proxy of an XRootD input itself (X509_USER_PROXY). */
		if (strncmp(source->path, "root://", 7) == 0) {
			source->file = vine_declare_xrootd(e->manager, source->path, NULL, NULL, VINE_CACHE_LEVEL_WORKFLOW, 0);
		} else {
			source->file = vine_declare_url(e->manager, source->path, VINE_CACHE_LEVEL_WORKFLOW, 0);
		}
		return source->file ? 0 : -1;
	}
	char *link = NULL;
	if (!source->own) {
		/* The file gets a cache name of its own from a link of its own, so late cache updates of a closed executor
		 * never satisfy the declaration of the next. */
		link = string_format("%s/input-%" PRIu64, e->directory, source->id);
		if (symlink(source->path, link) != 0) {
			free(link);
			return -1;
		}
	}
	source->file = vine_declare_file(e->manager, link ? link : source->path, VINE_CACHE_LEVEL_WORKFLOW, 0);
	free(link);
	if (!source->file) {
		return -1;
	}
	/* The cache name of a directory records the size of its inode, which says nothing of its tree, while the Manager
	 * checks a Worker's disk and bounds transfers by the size of each input. The tree is measured once, here. */
	struct stat info;
	int64_t size;
	int64_t entries;
	if (stat(source->path, &info) == 0 && S_ISDIR(info.st_mode)) {
		if (path_disk_size_info_get(source->path, &size, &entries, NULL) == 0 && size >= 0) {
			source->file->size = (size_t)size;
		}
	}
	return 0;
}

/* Undeclare and free a source that left the tables, and delete its file when it is one of the run. */
static void vine_graph_executor_undeclare_source(struct vine_graph_executor *e, struct vine_graph_source *source)
{
	struct vine_file *file = source->file;
	if (file && !source->url && !source->own) {
		unlink(vine_file_source(file)); // the link of its own
	}
	/* Declaring a path that the Manager knows already returns its file with one more reference. Whoever undeclares it
	 * first takes it out of the table, and each other one only drops its reference. */
	if (file && vine_manager_lookup_file(e->manager, vine_file_cached_name(file)) == file) {
		vine_undeclare_file(e->manager, file);
	} else {
		vine_file_delete(file);
	}
	if (source->own) {
		unlink(source->path);
	}
	free(source->path);
	free(source->stamp);
	free(source);
}

/* Count out one mount of a source, which goes when nobody needs it anymore. */
static void vine_graph_executor_release_source(struct vine_graph_executor *e, struct vine_graph_source *source)
{
	if (!vine_graph_executor_lock(e)) {
		return;
	}
	int unneeded = --source->readers == 0 && !source->held;
	if (unneeded) {
		hash_table_remove(e->sources, source->path);
	}
	vine_graph_executor_unlock(e);
	if (unneeded) {
		vine_graph_executor_undeclare_source(e, source);
	}
}

/* Give back what a node that is removed reads from the frontend: undeclare the inputs that it owns, whose mounts keep
 * references of their own, and count it out of the readers of its files, of which those that nobody needs go. */
static void vine_graph_executor_release_inputs(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	for (int i = 0; i < node->inputs.count; i++) {
		struct vine_graph_mount *mount = node->inputs.items[i];
		if (mount->owned) {
			vine_undeclare_file(e->manager, mount->file);
		}
		if (mount->source) {
			vine_graph_executor_release_source(e, mount->source);
		}
	}
}

/* Undeclare the sources that the frontend let go of while no node read them. */
static void vine_graph_executor_undeclare_unneeded(struct vine_graph_executor *e)
{
	if (!vine_graph_executor_lock(e)) {
		return;
	}
	struct vine_graph_source *source = e->unneeded;
	e->unneeded = NULL;
	vine_graph_executor_unlock(e);
	while (source) {
		struct vine_graph_source *next = source->next;
		vine_graph_executor_undeclare_source(e, source);
		source = next;
	}
}

/* Return the id of the profile equal to p, which is added when the executor has none, or -1 for a profile that nothing
 * can satisfy. */
static int vine_graph_executor_intern_profile(struct vine_graph_executor *e, const struct vine_graph_profile *given)
{
	struct vine_graph_profile p = *given;
	p.cores = MAX(p.cores, 1);
	/* The failures that retries cover say nothing without retries, and are all of them by default. */
	p.retry = p.retries > 0 ? p.retry : 0;
	if (p.retries > 0 && !p.retry) {
		p.retry = VINE_GRAPH_RETRY_TIMEOUT | VINE_GRAPH_RETRY_RESOURCES | VINE_GRAPH_RETRY_COMMAND | VINE_GRAPH_RETRY_FUNCTION;
	}
	if (given->cores < 0 || p.memory < 0 || p.gpus < 0 || p.time_limit < 0 || p.retries < 0 || e->profile_count == INT_MAX - 1) {
		return -1;
	}
	if (e->profile_count > 0 && p.cores == 1 && !p.memory && !p.gpus && !p.time_limit && !p.retries) {
		return 0;
	}
	char *key = string_format("%d:%" PRId64 ":%d:%" PRId64 ":%d:%d", p.cores, p.memory, p.gpus, p.time_limit, p.retries, p.retry);
	uintptr_t found = (uintptr_t)hash_table_lookup(e->profile_ids, key);
	if (!found) {
		if (e->profile_count == e->profile_capacity) {
			e->profile_capacity = e->profile_capacity ? 2 * e->profile_capacity : 8;
			e->profiles = xxrealloc(e->profiles, sizeof(*e->profiles) * e->profile_capacity);
		}
		e->profiles[e->profile_count] = (struct vine_graph_class){.profile = p};
		found = ++e->profile_count;
		hash_table_insert(e->profile_ids, key, (void *)found);
	}
	free(key);
	return (int)(found - 1);
}

/*************************************************************/
/* Node tasks */
/*************************************************************/

/* Return how messages name a node. */
const char *vine_graph_node_name(const struct vine_graph_node *node)
{
	return node && node->name ? node->name : "a task";
}

/* The states that may follow each state. */
static const unsigned vine_graph_next_states[VINE_GRAPH_NODE_STATES] = {
		[VINE_GRAPH_NODE_NEW] = 1 << VINE_GRAPH_NODE_WAITING,
		[VINE_GRAPH_NODE_WAITING] = 1 << VINE_GRAPH_NODE_RUNNING | 1 << VINE_GRAPH_NODE_DONE | 1 << VINE_GRAPH_NODE_FAILED,
		[VINE_GRAPH_NODE_RUNNING] = 1 << VINE_GRAPH_NODE_DONE | 1 << VINE_GRAPH_NODE_FAILED,
		[VINE_GRAPH_NODE_DONE] = 1 << VINE_GRAPH_NODE_RELEASED | 1 << VINE_GRAPH_NODE_RERUNNING,
		[VINE_GRAPH_NODE_RELEASED] = 1 << VINE_GRAPH_NODE_DONE | 1 << VINE_GRAPH_NODE_RERUNNING | 1 << VINE_GRAPH_NODE_REMOVED,
		[VINE_GRAPH_NODE_RERUNNING] = 1 << VINE_GRAPH_NODE_DONE | 1 << VINE_GRAPH_NODE_LOST,
		[VINE_GRAPH_NODE_LOST] = 1 << VINE_GRAPH_NODE_REMOVED,
		[VINE_GRAPH_NODE_FAILED] = 1 << VINE_GRAPH_NODE_REMOVED,
};

static const char *const vine_graph_state_names[VINE_GRAPH_NODE_STATES] = {"new", "waiting", "running", "done", "released", "running again", "lost", "failed", "removed"};

/* Change the state of a node. Every change goes through here, so the counts are always right, and a change that the
 * life of a node does not know ends the run instead of leaving it wrong. */
void vine_graph_executor_set_state(struct vine_graph_executor *e, struct vine_graph_node *node, vine_graph_node_state_t state)
{
	if (!(vine_graph_next_states[node->state] & 1 << state)) {
		vine_graph_executor_fail_run(e, string_format("node %" PRIu64 " cannot change from %s to %s", node->node_id, vine_graph_state_names[node->state], vine_graph_state_names[state]));
	}
	int exposed = node->outputs.count - node->stored_outputs;
	if (node->state == VINE_GRAPH_NODE_DONE) {
		e->outputs.exposed -= exposed;
	} else if (state == VINE_GRAPH_NODE_DONE) {
		e->outputs.exposed += exposed;
	}
	if (node->state != VINE_GRAPH_NODE_NEW) {
		e->state_counts[node->state]--;
	}
	node->state = state;
	e->state_counts[state]++;
}

/* Return the number of submitted nodes that neither completed nor failed. */
static uint64_t vine_graph_executor_unfinished(const struct vine_graph_executor *e)
{
	return e->state_counts[VINE_GRAPH_NODE_WAITING] + e->state_counts[VINE_GRAPH_NODE_RUNNING];
}

/* Compute the submission priority of a ready node. */
static double vine_graph_executor_priority(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	double priority = 0;
	struct vine_graph_mount *mount;
	switch (e->priority_mode) {
	case VINE_GRAPH_PRIORITY_LARGEST_INPUT_FIRST:
		for (int i = 0; i < node->inputs.count; i++) {
			mount = node->inputs.items[i];
			if (!mount->after) {
				priority += (double)vine_file_size(mount->file);
			}
		}
		break;
	case VINE_GRAPH_PRIORITY_DEPTH_FIRST:
		priority = node->depth;
		break;
	case VINE_GRAPH_PRIORITY_FIFO:
		priority = -(double)timestamp_get();
		break;
	}
	return priority;
}

/* Reset an output that a new task will write. The program may still read a copy that the vault could not take. */
static void vine_graph_executor_reset_output(struct vine_graph_executor *e, struct vine_file *file)
{
	struct vine_graph_mount *mount = vine_graph_find_output(e->graph, file);
	vine_graph_vault_remove(e->vault, file);
	vine_graph_output_withdraw(&e->outputs, mount);
	vine_temp_reset(e->manager, file);
}

/* Return non-zero when the next task of a node writes this output. A completed node runs again to restore only the
 * outputs that exist nowhere, and those that its last task wrote if that task failed. */
static int vine_graph_executor_writes_output(struct vine_graph_executor *e, struct vine_graph_node *node, struct vine_file *file)
{
	if (!vine_graph_node_completed(node)) {
		return 1;
	}
	if (node->task && file->original_producer_task_id == node->task_id) {
		return 1;
	}
	return !vine_temp_exists_somewhere(e->manager, file);
}

/* Return a failed parent of a node whose input the node misses, or NULL. Inputs are searched only when some parent
 * failed. */
static struct vine_graph_node *vine_graph_executor_find_failed_parent(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	int parent_failed = 0;
	struct vine_graph_node *parent;
	for (int i = 0; i < node->parents.count; i++) {
		parent = node->parents.items[i];
		parent_failed = parent_failed || vine_graph_node_failed(parent);
	}
	if (!parent_failed) {
		return NULL;
	}
	for (int i = 0; i < node->inputs.count; i++) {
		struct vine_graph_mount *mount = node->inputs.items[i];
		parent = mount->node;
		if (parent && vine_graph_node_failed(parent) && vine_graph_executor_misses_input(e, node, mount)) {
			return parent;
		}
	}
	return NULL;
}

/* Return the next input that a node which is held back misses, or NULL. The search goes on where the last one ended, so
 * all looks at a node that waits for many producers cost one pass over its inputs. */
static struct vine_graph_mount *vine_graph_executor_next_missing(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	for (; node->found_inputs < node->inputs.count; node->found_inputs++) {
		struct vine_graph_mount *mount = node->inputs.items[node->found_inputs];
		if (mount->node && vine_graph_executor_misses_input(e, node, mount)) {
			return mount;
		}
	}
	return NULL;
}

/* Return non-zero while a node that is held back waits for a producer that is to run. Otherwise it is submitted, which
 * looks at every input once more and runs the producers of those that were lost meanwhile. */
static int vine_graph_executor_still_held(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	struct vine_graph_mount *missing = vine_graph_executor_next_missing(e, node);
	return missing && (!vine_graph_node_completed(missing->node) || missing->node->state == VINE_GRAPH_NODE_RERUNNING);
}

/* Hold a node that runs again back while an input of it exists nowhere, and return non-zero then. A loss can make a whole
 * graph of such nodes, and the Manager looks through all tasks that wait in it to find the few that can start. The lost
 * outputs of the node are reset, so their readers wait, and vine_graph_executor_submit_children() goes on. */
static int vine_graph_executor_hold_back(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	node->found_inputs = 0;
	node->held = node->state == VINE_GRAPH_NODE_RERUNNING && vine_graph_executor_next_missing(e, node);
	for (int i = 0; node->held && i < node->outputs.count; i++) {
		struct vine_graph_mount *mount = node->outputs.items[i];
		if (vine_graph_executor_writes_output(e, node, mount->file)) {
			vine_graph_executor_reset_output(e, mount->file);
		}
	}
	return node->held;
}

/* Submit one new task for a node. The task runs the node function in the library, as a call that occupies the cores of
 * its profile in slots of the library, or the node's command as a standard task with what its profile requests. A node
 * that reads an output of a failed parent that exists nowhere fails instead, because its task would wait forever.
 * Return zero, or -1 when the node failed or is held back. */
static int vine_graph_executor_submit_attempt(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	node->held = 0;
	if (vine_graph_node_failed(node)) {
		return -1;
	}
	struct vine_graph_node *failed_parent = vine_graph_executor_find_failed_parent(e, node);
	if (failed_parent) {
		vine_graph_executor_fail_node(e, node, failed_parent->failure_source_id, VINE_GRAPH_FAILURE_NONE, NULL);
		return -1;
	}
	if (vine_graph_executor_hold_back(e, node)) {
		return -1;
	}
	const char *command = vine_graph_get_command(e->graph, node);
	struct vine_task *task = vine_task_create(command ? command : e->function_name);
	if (!task) {
		vine_graph_executor_fail_node(e, node, node->node_id, VINE_GRAPH_FAILURE_SUBMIT, "could not create its task");
		return -1;
	}
	const struct vine_graph_profile *profile = &e->profiles[node->profile].profile;
	if (command) {
		/* A command node, or a function that runs as a standard task, which a profile with GPUs needs. */
		vine_task_set_cores(task, profile->cores);
		/* An explicit memory request also keeps the Manager from giving the task its whole Worker. */
		if (profile->memory > 0) {
			vine_task_set_memory(task, profile->memory);
		}
		/* A task sees only the GPUs it requested. The Worker exports the task's variables before its own, so a task
		 * with GPUs sees the devices that the Worker gives it, and a task without them sees none. */
		if (profile->gpus > 0) {
			vine_task_set_gpus(task, profile->gpus);
		} else {
			vine_task_set_env_var(task, "CUDA_VISIBLE_DEVICES", "");
		}
	} else {
		vine_task_set_library_required(task, e->library_name);
		/* A call of one core occupies one slot without a request, as every call did before. */
		if (profile->cores > 1) {
			vine_task_set_cores(task, profile->cores);
		}
		/* A library that shares its Worker gives the call this memory of the Worker while it runs. */
		if (profile->memory > 0) {
			vine_task_set_memory(task, profile->memory);
		}
	}
	if (profile->time_limit > 0) {
		vine_task_set_time_max(task, profile->time_limit);
	}
	if (node->profile != 0) {
		itable_insert(e->fit_nodes, node->node_id, (void *)(uintptr_t)1);
	}
	/* The Manager runs a task whose worker is lost on another worker as often as that happens, so that lost workers fail
	 * no node by themselves. Only a node whose profile has retries bounds them: a task that loses its worker at its
	 * last allowed try returns with VINE_RESULT_MAX_RETRIES. */
	if (profile->retries > 0) {
		vine_task_set_retries(task, profile->retries);
	}
	int mounted = 1;
	struct vine_graph_mount *mount;
	for (int i = 0; i < node->inputs.count; i++) {
		mount = node->inputs.items[i];
		/* A mount that only orders the node after its producer is not sent. */
		if (!mount->after) {
			mounted = mounted && vine_task_add_input(task, mount->file, mount->task_path, VINE_TRANSFER_ALWAYS);
		}
	}
	for (int i = 0; i < node->outputs.count; i++) {
		mount = node->outputs.items[i];
		if (!vine_graph_executor_writes_output(e, node, mount->file)) {
			continue;
		}
		/* A file has one writer, so a new task can write an output only after a reset. An output may have a copy
		 * before its first task if an earlier run left only some outputs of the node. */
		if (node->task_id || vine_graph_vault_contains(e->vault, mount->file)) {
			vine_graph_executor_reset_output(e, mount->file);
		}
		/* A reader that waits for a lost output starts as soon as the output is available, before this executor hears how
		 * the task ended. What a failed task leaves behind must never become available. */
		mounted = mounted && vine_task_add_output(task, mount->file, mount->task_path, VINE_SUCCESS_ONLY);
	}
	double priority = vine_graph_executor_priority(e, node);
	if (node->state == VINE_GRAPH_NODE_RERUNNING) {
		priority += VINE_GRAPH_RESTORE_PRIORITY;
	}
	/* When the last task only lacked an input, this one continues its tries, which count the lost workers. */
	task->try_count = node->tries;
	node->tries = 0;
	if (node->task && vine_task_get_result(node->task) == VINE_RESULT_INPUT_MISSING) {
		priority = node->task->user_priority;
	}
	vine_task_set_priority(task, priority);
	int task_id = mounted ? vine_submit(e->manager, task) : 0;
	if (task_id <= 0) {
		vine_task_delete(task);
		vine_graph_executor_fail_node(e, node, node->node_id, VINE_GRAPH_FAILURE_SUBMIT, "could not submit its task");
		return -1;
	}

	/* The Manager keeps its own reference while the task is active. */
	node->task = task;
	node->task_id = task_id;
	if (node->state == VINE_GRAPH_NODE_WAITING) {
		vine_graph_executor_set_state(e, node, VINE_GRAPH_NODE_RUNNING);
	}
	itable_insert(e->task_id_to_node, (uint64_t)task_id, (void *)(uintptr_t)node->node_id);
	debug(D_VINE, "submitted node %" PRIu64 " as task %d", node->node_id, task_id);
	/* After a wait in which nothing happened the Manager sleeps in its next poll before it dispatches. One wake ends
	 * that poll at once, and none is sent while tasks flow. */
	if (e->waited_idle) {
		e->waited_idle = 0;
		vine_wake(e->manager);
	}
	vine_graph_output_reader_start(&e->outputs, node);

	return 0;
}

/* Bring the outputs that a ready client node reads to the Manager, and then hand its step to the frontend. */
static void vine_graph_executor_start_step(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	node->stepped = 0;
	/* Counted before the first fetch, so none of the answers finds the count at zero too early. */
	node->missing_inputs = 1;
	for (int i = 0; i < node->inputs.count && !vine_graph_node_failed(node); i++) {
		struct vine_graph_mount *input = node->inputs.items[i];
		if (!input->node || input->after) {
			continue;
		}
		struct vine_graph_request *request = xxcalloc(1, sizeof(*request));
		request->step = node->node_id;
		request->output = vine_graph_find_output(e->graph, input->file)->index;
		node->missing_inputs++;
		vine_graph_executor_fetch_output(e, input->node, request);
	}
	if (!vine_graph_node_failed(node) && --node->missing_inputs == 0) {
		vine_graph_executor_queue_step(e, node);
	}
}

/* Start to run again each completed producer of the inputs of a node that exist nowhere. One that failed since never runs
 * again, and the node fails when it is submitted the next time. Return the list with those that are still to be submitted
 * added, which may be NULL as long as there is none. */
static struct list *vine_graph_executor_restore_inputs(struct vine_graph_executor *e, struct vine_graph_node *node, struct list *restores)
{
	for (int i = 0; i < node->inputs.count; i++) {
		struct vine_graph_mount *mount = node->inputs.items[i];
		struct vine_graph_node *producer = mount->after ? NULL : mount->node;
		if (!producer || !vine_graph_node_completed(producer) || vine_graph_node_failed(producer) || !vine_graph_executor_misses_input(e, node, mount)) {
			continue;
		}
		if (producer->state != VINE_GRAPH_NODE_RERUNNING) {
			/* An unfinished node reads a released output only if it was submitted after the release. */
			if (vine_graph_executor_start_restore(e, producer, mount->file, vine_graph_node_completed(node) ? node->asked : 1)) {
				restores = restores ? restores : list_create();
				list_push_tail(restores, producer);
			}
		} else if (mount->file->state == VINE_FILE_STATE_AVAILABLE) {
			/* The running restore does not write this output, so the producer runs once more after it. The reset
			 * makes the readers wait meanwhile. */
			vine_graph_executor_reset_output(e, mount->file);
		}
	}
	return restores;
}

/* Submit a new task for a node, and run again the completed producers of the inputs that exist nowhere, and theirs in
 * turn. Those whose inputs exist are submitted at once, and the others are held back until then. */
void vine_graph_executor_submit_task(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	struct list *restores = NULL;
	if (node->open) {
		vine_graph_executor_start_step(e, node);
		return;
	}
	while (node) {
		if (vine_graph_executor_submit_attempt(e, node) == 0 || node->held) {
			restores = vine_graph_executor_restore_inputs(e, node, restores);
		}
		/* The store may have had what a node that is held back missed. */
		if (!node->held || vine_graph_executor_still_held(e, node)) {
			node = restores ? list_pop_head(restores) : NULL;
		}
	}
	list_delete(restores);
}

/* Return non-zero when a node will still read its inputs in a first task or step, or runs again and is held back. A client
 * node whose parents all completed asked for its inputs already, and those reads restore what they need. */
static int vine_graph_executor_will_read(const struct vine_graph_node *node)
{
	int unfinished = node->state == VINE_GRAPH_NODE_WAITING || node->state == VINE_GRAPH_NODE_RUNNING;
	return node->held || (unfinished && !(node->open && node->remaining_parents == 0));
}

/* After Workers were removed, restore what these nodes read and what now exists nowhere, so readers that start at
 * different times share one run of the ancestors that were released. Other losses are found when a reader is submitted.
 * This looks at every output, so a look waits until VINE_GRAPH_LOSS_PAUSE times the duration of the last one passed, and
 * then covers all losses since. */
static void vine_graph_executor_restore_lost(struct vine_graph_executor *e)
{
	timestamp_t start = timestamp_get();
	int removed = e->manager->stats->workers_removed;
	if (removed == e->workers_removed || start < e->loss_check_time) {
		return;
	}
	e->workers_removed = removed;
	struct set *readers = set_create(0);
	uint64_t file_id;
	struct vine_graph_mount *output;
	ITABLE_ITERATE(e->graph->producers, file_id, output)
	{
		struct vine_graph_node *node = output->node;
		int done = node->state == VINE_GRAPH_NODE_DONE || node->state == VINE_GRAPH_NODE_RERUNNING;
		if (!done || output->state == VINE_GRAPH_OUTPUT_STORED || output->file->state != VINE_FILE_STATE_AVAILABLE || vine_temp_exists_somewhere(e->manager, output->file)) {
			continue;
		}
		for (int i = 0; i < node->children.count; i++) {
			if (vine_graph_executor_will_read(node->children.items[i])) {
				set_insert(readers, node->children.items[i]);
			}
		}
	}
	timestamp_t end = timestamp_get();
	e->loss_check_time = end + VINE_GRAPH_LOSS_PAUSE * (end - start);
	debug(D_VINE, "looked for lost outputs in %" PRIu64 " us: %d nodes will read some", end - start, set_size(readers));

	struct list *restores = NULL;
	struct vine_graph_node *node;
	while ((node = set_pop(readers))) {
		restores = vine_graph_executor_restore_inputs(e, node, restores);
	}
	set_delete(readers);
	while (restores && (node = list_pop_head(restores))) {
		vine_graph_executor_submit_task(e, node);
	}
	list_delete(restores);
}

/* After a node completes for the first time, submit each child whose parents have now all completed. After that and after
 * each time that a node ran again, submit each child that was held back and waits for no other producer. The ready
 * children are collected first, so a failed submission, which walks the node's children again, sees every count already
 * updated. A submission can submit or fail others of them, which are then left out. */
void vine_graph_executor_submit_children(struct vine_graph_executor *e, struct vine_graph_node *node, int first)
{
	struct list *ready = list_create();
	struct vine_graph_node *child;
	for (int i = 0; i < node->children.count; i++) {
		child = node->children.items[i];
		child->remaining_parents -= first;
		int ready_first = first && child->remaining_parents == 0 && child->state == VINE_GRAPH_NODE_WAITING;
		if (ready_first || (child->held && !vine_graph_executor_still_held(e, child))) {
			list_push_tail(ready, child);
		}
	}
	while ((child = list_pop_head(ready))) {
		if (child->held || child->state == VINE_GRAPH_NODE_WAITING) {
			vine_graph_executor_submit_task(e, child);
		}
	}
	list_delete(ready);
}

/*************************************************************/
/* Submissions and the other calls of the frontend */
/*************************************************************/

/* Declare the outputs of a submission and mount them on its node. Return zero, or -1. */
static int vine_graph_executor_mount_outputs(struct vine_graph_executor *e, struct vine_graph_node *node, const struct vine_graph_task *t)
{
	for (int i = 0; i < t->output_count; i++) {
		struct vine_file *file = t->outputs[i] ? vine_declare_temp(e->manager) : NULL;
		if (!file || !vine_graph_add_output(e->graph, node, file, t->outputs[i])) {
			return -1;
		}
	}
	return 0;
}

/* Mount the inputs of a submission on its node. Return NULL, or an owned message that says which one cannot be
 * mounted. Every file that the submission names is counted as read by the node whatever happens, as the calling thread
 * counted it. */
static char *vine_graph_executor_mount_inputs(struct vine_graph_executor *e, struct vine_graph_node *node, const struct vine_graph_call *call)
{
	const struct vine_graph_task *t = &call->task;
	char *error = NULL;
	for (int i = 0; i < t->input_count; i++) {
		const struct vine_graph_input *input = &t->inputs[i];
		const char *task_path = input->task_path ? input->task_path : "";
		struct vine_graph_source *source = call->sources[i];
		struct vine_graph_node *parent = NULL;
		struct vine_file *file = NULL;
		int owned = 0;
		if (input->node) {
			parent = vine_graph_executor_get_node(e, input->node);
			struct vine_graph_mount *output = parent && input->output >= 0 && input->output < parent->outputs.count ? parent->outputs.items[input->output] : NULL;
			file = output ? output->file : NULL;
			if (!parent && !error) {
				error = string_format("it reads node %" PRIu64 ", which is gone", input->node);
			}
		} else if (source) {
			/* Nothing is declared without a Manager, and the frontend has its files anyway. */
			if (e->manager && !error && vine_graph_executor_declare_source(e, source) != 0) {
				error = string_format("its input %s could not be declared", source->path);
			}
			if (!source->file) {
				vine_graph_executor_release_source(e, source);
				continue;
			}
			file = source->file;
		} else if (e->manager && input->data) {
			/* Below the worker cache level a buffer gets a random cache name, not a hash of its content, so nodes with
			 * equal data never share a file whose undeclaration or removal at the end of one task would affect
			 * another. */
			file = vine_declare_buffer(e->manager, input->data, input->length, VINE_CACHE_LEVEL_TASK, 0);
			owned = 1;
			if (!file && !error) {
				error = xxstrdup("its data could not be declared");
			}
		}
		/* A parent whose outputs could not be declared failed, which a mount without a file passes on. */
		struct vine_graph_mount *mount = file || (parent && (e->manager || !input->task_path)) ? vine_graph_add_input(node, file, parent, task_path) : NULL;
		if (mount) {
			mount->source = source;
			mount->owned = owned;
			mount->after = !input->task_path || !file;
		}
	}
	return error;
}

/* Run a node that was just linked, or fail it with a failed parent. */
static void vine_graph_executor_start_node(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	struct vine_graph_node *failed_parent = vine_graph_executor_find_failed_parent(e, node);
	if (failed_parent) {
		vine_graph_executor_fail_node(e, node, failed_parent->failure_source_id, VINE_GRAPH_FAILURE_NONE, NULL);
	} else if (node->remaining_parents == 0) {
		vine_graph_executor_submit_task(e, node);
	}
}

/* Complete a node that an earlier run completed or whose outputs the store has, and return zero otherwise. The vault takes
 * the outputs that the run left, which are kept until the program lets go of the node, since their readers may still be
 * submitted. What comes from the store needs no such care, as it can be taken again. A node that lacks an output counts as
 * released, so it runs again only if something reads it. */
static int vine_graph_executor_inherit(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	int logged = node->keyed && vine_graph_journal_contains(e->journal, node->keys->run);
	int found = logged;
	for (int i = 0; logged && i < node->outputs.count; i++) {
		struct vine_graph_mount *mount = node->outputs.items[i];
		char *name = vine_graph_executor_saved_name(e, mount->file);
		int64_t size;
		char *path = vine_graph_journal_take(e->journal, name, &size);
		struct stat info;
		if (path && vine_graph_vault_take(e->vault, mount->file, path)) {
			mount->file->size = size;
			if (stat(path, &info) == 0) {
				vine_file_set_mode(mount->file, info.st_mode & 0777);
			}
		} else {
			found = 0;
		}
		free(path);
		free(name);
	}
	for (int i = 0; logged && !found && i < node->outputs.count; i++) {
		struct vine_graph_mount *mount = node->outputs.items[i];
		vine_graph_vault_remove(e->vault, mount->file);
	}
	node->wanted |= found;
	if (!found && node->keys && node->keys->found) {
		found = vine_graph_executor_take_entry(e, node, 1);
	}
	if (!found && !logged) {
		return 0;
	}
	if (logged) {
		node->keys->logged = 1;
	}
	node->storing = node->storing && found;
	debug(D_VINE, "node %" PRIu64 " was completed before%s", node->node_id, found ? "" : " and released");
	vine_graph_executor_complete_node(e, node, !found);
	return 1;
}

/* Take what became of the step of a client node: it completes, or fails and is perhaps done again, as a node does whose
 * task failed. */
static void vine_graph_executor_finish_step(struct vine_graph_executor *e, struct vine_graph_node *node, vine_graph_failure_t failure, int exit_code, const char *message)
{
	if (!node->open || vine_graph_node_failed(node)) {
		return;
	}
	const struct vine_graph_profile *profile = &e->profiles[node->profile].profile;
	node->exit_code = 0;
	if (failure == VINE_GRAPH_FAILURE_NONE && node->outputs.count > 0) {
		vine_graph_executor_fail_node(e, node, node->node_id, VINE_GRAPH_FAILURE_SUBMIT, "its step ended without a task that writes its outputs");
	} else if (failure == VINE_GRAPH_FAILURE_NONE) {
		vine_graph_executor_complete_node(e, node, 0);
	} else {
		int retryable = exit_code == VINE_GRAPH_RETRY_STATUS && (profile->retry & VINE_GRAPH_RETRY_FUNCTION);
		if (failure == VINE_GRAPH_FAILURE_COMMAND) {
			node->exit_code = exit_code;
			retryable = profile->retry & VINE_GRAPH_RETRY_COMMAND;
		} else if (failure == VINE_GRAPH_FAILURE_TIMEOUT) {
			retryable = profile->retry & VINE_GRAPH_RETRY_TIMEOUT;
		}
		vine_graph_executor_fail_own(e, node, failure, message ? xxstrdup(message) : NULL, retryable);
	}
}

/* Link a submitted node, or close an open one, and start it. A node that cannot be linked fails. */
static void vine_graph_executor_link_submission(struct vine_graph_executor *e, struct vine_graph_node *node, const struct vine_graph_call *call)
{
	const struct vine_graph_task *t = &call->task;
	int again = node->state != VINE_GRAPH_NODE_NEW;
	char *error = NULL;
	if (!again) {
		int profile = vine_graph_executor_intern_profile(e, &t->profile);
		if (profile < 0) {
			error = xxstrdup("it requests less than nothing");
		}
		node->profile = MAX(profile, 0);
		node->open = (t->flags & VINE_GRAPH_TASK_CLIENT) != 0;
		if (!error && e->manager && vine_graph_executor_mount_outputs(e, node, t) != 0) {
			error = xxstrdup("its outputs could not be declared");
		}
	}
	node->runner = (t->flags & VINE_GRAPH_TASK_RUNNER) != 0;
	node->wanted |= (t->flags & VINE_GRAPH_TASK_WANTED) != 0;
	if (t->command) {
		/* The shell has to outlive the last program of the command, since it is what reports a signal as 128 + N. The
		 * outputs of a client node come from its first submission, whose names its mounts have. */
		const char **outputs = xxcalloc(node->outputs.count + 1, sizeof(*outputs));
		for (int i = 0; i < node->outputs.count; i++) {
			outputs[i] = ((struct vine_graph_mount *)node->outputs.items[i])->task_path;
		}
		char *command = node->runner ? string_format("%s\nexit $?", t->command) : vine_graph_command_text(t->command, outputs, node->outputs.count, t->print_limit);
		free(outputs);
		if (vine_graph_set_command(e->graph, node, command) != 0 && !error) {
			error = xxstrdup("its command could not be kept");
		}
		free(command);
	}
	char *unmounted = vine_graph_executor_mount_inputs(e, node, call);
	if (error) {
		free(unmounted);
	} else {
		error = unmounted;
	}
	vine_graph_link_node(node);
	node->keyed = !error && node->keys && node->keys->run[0];
	node->read_again &= node->keyed;
	if (!again) {
		node->storing = !error && !node->open && node->outputs.count > 0 && node->keys && *node->keys->shared && !node->keys->found;
		vine_graph_executor_set_state(e, node, VINE_GRAPH_NODE_WAITING);
	} else {
		node->open = (t->flags & VINE_GRAPH_TASK_CLIENT) != 0;
		node->stepped = 0;
	}
	if (node->open || !node->keyed) {
		/* A later run does the step again, and runs the node again. */
		vine_graph_output_parents_read_again(&e->outputs, node);
	}
	if (!error && !node->open && !e->manager) {
		error = xxstrdup("it needs a Worker, and the run has none");
	} else if (!error && !node->open && !t->command && !e->library_name) {
		error = xxstrdup("it calls a function of a library, and the run has none; give it a command");
	}
	if (vine_graph_node_failed(node)) {
		/* It was cancelled, or failed with a parent, while the frontend prepared the second submission. */
	} else if (node->own) {
		vine_graph_executor_fail_node(e, node, node->node_id, VINE_GRAPH_FAILURE_SUBMIT, NULL);
	} else if (error) {
		vine_graph_executor_fail_node(e, node, node->node_id, VINE_GRAPH_FAILURE_SUBMIT, error);
	} else if (node->open || vine_graph_executor_find_failed_parent(e, node) || !vine_graph_executor_inherit(e, node)) {
		vine_graph_executor_start_node(e, node);
	}
	free(error);
}

/* Read the statistics for a caller. */
static void vine_graph_executor_answer_stats(struct vine_graph_executor *e, struct vine_graph_request *request)
{
	struct vine_graph_stats s = {0};
	if (e->manager) {
		struct vine_stats stats;
		vine_get_stats(e->manager, &stats);
		s.capacity.workers = stats.workers_connected;
		s.capacity.cores = stats.total_cores;
		s.capacity.memory = stats.total_memory;
		s.capacity.gpus = stats.total_gpus;
		s.capacity.largest = MAX((int64_t)e->manager->current_max_worker->cores, 0);
		s.capacity.largest_memory = MAX((int64_t)e->manager->current_max_worker->memory, 0);
		s.capacity.largest_gpus = MAX((int64_t)e->manager->current_max_worker->gpus, 0);
		s.vault = vine_graph_vault_get_stats(e->vault);
	}
	s.durability = e->durability;
	s.durability.exposed = e->outputs.exposed;
	s.durability.pending = e->outputs.pending;
	s.durability.cut = e->outputs.cut;
	s.makespan_us = e->time_last_task_retrieved > e->time_first_task_dispatched ? e->time_last_task_retrieved - e->time_first_task_dispatched : 0;
	s.recovery_tasks = e->completed_recovery_tasks;
	if (vine_graph_executor_lock(e)) {
		request->stats = s;
		vine_graph_executor_unlock(e);
	}
	vine_graph_executor_answer(e, request, VINE_GRAPH_WAIT_DONE, NULL);
}

/* Install the library of the run, whose files stay declared until the end. It shares its Worker, so each call holds the
 * cores and memory that it requests while it runs, commands run beside it, and an idle instance stays. */
static void vine_graph_executor_install_library(struct vine_graph_executor *e, const struct vine_graph_call *call)
{
	const struct vine_graph_task *t = &call->task;
	struct vine_task *task = vine_task_create(t->command);
	int mounted = 1;
	for (int i = 0; i < t->input_count; i++) {
		const struct vine_graph_input *input = &t->inputs[i];
		struct vine_file *file = NULL;
		if (call->sources[i]) {
			file = vine_graph_executor_declare_source(e, call->sources[i]) == 0 ? call->sources[i]->file : NULL;
		} else {
			file = vine_declare_buffer(e->manager, input->data, input->length, VINE_CACHE_LEVEL_WORKFLOW, 0);
		}
		mounted = mounted && file && vine_task_add_input(task, file, input->task_path, VINE_TRANSFER_ALWAYS);
	}
	if (!mounted) {
		vine_task_delete(task);
		vine_graph_executor_fail_run(e, xxstrdup("a file that the library reads could not be declared"));
		return;
	}
	/* A task sees only the GPUs that it requested, and calls request none. */
	vine_task_set_env_var(task, "CUDA_VISIBLE_DEVICES", "");
	vine_task_set_function_exec_mode_from_string(task, "fork");
	vine_task_set_library_pool(task, 1);
	e->library_name = xxstrdup(t->name);
	e->function_name = xxstrdup(call->message);
	vine_manager_install_library(e->manager, task, t->name);
}

/* Free a call that was handled, after which the next step may be handed out when it ended one. */
static void vine_graph_executor_end_call(struct vine_graph_executor *e, struct vine_graph_call *call)
{
	if (call->type == VINE_GRAPH_CALL_END && vine_graph_executor_lock(e)) {
		e->ending--;
		pthread_cond_broadcast(&e->stepped);
		vine_graph_executor_unlock(e);
	}
	free(call);
}

/* Handle the calls of the frontend in the order they were made, for at most VINE_GRAPH_CALLS_PER_STEP_US. Return
 * non-zero when calls are left. */
static int vine_graph_executor_handle_calls(struct vine_graph_executor *e)
{
	timestamp_t deadline = timestamp_get() + VINE_GRAPH_CALLS_PER_STEP_US;
	while (1) {
		if (!e->taken && vine_graph_executor_lock(e)) {
			e->taken = e->calls;
			e->calls = NULL;
			e->calls_end = &e->calls;
			vine_graph_executor_unlock(e);
		}
		struct vine_graph_call *call = e->taken;
		if (!call) {
			break;
		}
		e->taken = call->next;
		struct vine_graph_node *node = call->node_id ? vine_graph_executor_get_node(e, call->node_id) : NULL;
		if (call->node_id && !node) {
			/* It was dropped and removed. */
			for (int i = 0; i < call->task.input_count; i++) {
				if (call->sources[i]) {
					vine_graph_executor_release_source(e, call->sources[i]);
				}
			}
			if (call->request) {
				vine_graph_executor_answer(e, call->request, VINE_GRAPH_WAIT_FAILED, NULL);
			}
			vine_graph_executor_end_call(e, call);
			continue;
		}
		switch (call->type) {
		case VINE_GRAPH_CALL_LIBRARY:
			vine_graph_executor_install_library(e, call);
			break;
		case VINE_GRAPH_CALL_SUBMIT:
			vine_graph_executor_link_submission(e, node, call);
			break;
		case VINE_GRAPH_CALL_CANCEL:
			vine_graph_executor_cancel_node(e, node);
			break;
		case VINE_GRAPH_CALL_END:
			vine_graph_executor_finish_step(e, node, call->value, call->exit_code, call->message);
			break;
		case VINE_GRAPH_CALL_DROP:
			vine_graph_executor_drop_node(e, node);
			break;
		case VINE_GRAPH_CALL_READ:
			vine_graph_output_read_again(&e->outputs, node);
			if (call->value) {
				vine_graph_output_wanted(&e->outputs, node);
			}
			vine_graph_executor_fetch_output(e, node, call->request);
			break;
		case VINE_GRAPH_CALL_STATS:
			vine_graph_executor_answer_stats(e, call->request);
			break;
		case VINE_GRAPH_CALL_TUNE:
			vine_graph_executor_apply(e, call->message, call->setting);
			break;
		case VINE_GRAPH_CALL_HOLD:
			e->outputs.paused++;
			break;
		case VINE_GRAPH_CALL_RESUME:
			/* A node whose readers so far were settled may have got another one meanwhile, so it is judged now. */
			e->outputs.paused -= e->outputs.paused > 0;
			vine_graph_executor_release(e);
			break;
		}
		vine_graph_executor_end_call(e, call);
		if (timestamp_get() >= deadline) {
			break;
		}
	}
	vine_graph_executor_undeclare_unneeded(e);
	return e->taken != NULL;
}

/*************************************************************/
/* Removing nodes */
/*************************************************************/

/* Return non-zero when a node the frontend dropped can be removed: every child was removed, so no node that remains
 * reads its outputs, and it failed, or it completed and its outputs were released and are not being restored. */
static int vine_graph_executor_node_is_removable(struct vine_graph_node *node)
{
	if (!node->let_go || node->live_children > 0) {
		return 0;
	}
	return vine_graph_node_failed(node) || node->state == VINE_GRAPH_NODE_RELEASED;
}

/* Cancel a task that is still active in the Manager and collect it at once. */
static void vine_graph_executor_collect_task(struct vine_graph_executor *e, int task_id)
{
	if (task_id > 0 && itable_lookup(e->manager->tasks, (uint64_t)task_id)) {
		vine_cancel_by_task_id(e->manager, task_id);
		vine_wait_for_task_id(e->manager, task_id, 0);
	}
}

/* Remove a node: collect its active tasks, undeclare its outputs, and queue its dropped parents, which may be
 * removable once their last child is gone. */
static void vine_graph_executor_remove_node(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	/* The cancelled task of a failed node may still be active. The Manager returns it at once, before its id no longer
	 * maps to the node. */
	vine_graph_executor_collect_task(e, node->task_id);
	vine_graph_output_reader_end(&e->outputs, node);
	if (node->task_id) {
		itable_remove(e->task_id_to_node, (uint64_t)node->task_id);
	}
	struct vine_graph_mount *mount;
	for (int i = 0; i < node->outputs.count; i++) {
		mount = node->outputs.items[i];
		vine_graph_executor_discard_output(e, mount, 0);
		/* An output is a temporary file that vine_graph_executor_mount_outputs() declared under a random cache name, so
		 * the Manager's table holds this file object and no other declaration shares it, and it is undeclared without
		 * a lookup of its name. */
		vine_undeclare_file(e->manager, mount->file);
	}
	vine_graph_executor_release_inputs(e, node);
	if (node->profile != 0) {
		itable_remove(e->fit_nodes, node->node_id);
	}
	struct vine_graph_attempts *attempts = itable_remove(e->attempts, node->node_id);
	if (attempts) {
		free(attempts->history);
		free(attempts);
	}
	for (int i = 0; i < node->parents.count; i++) {
		struct vine_graph_node *parent = node->parents.items[i];
		if (--parent->live_children == 0 && parent->let_go) {
			vine_graph_id_queue_push(&e->removable, parent->node_id);
		}
	}
	uint64_t node_id = node->node_id;
	vine_graph_executor_set_state(e, node, VINE_GRAPH_NODE_REMOVED);
	if (vine_graph_executor_lock(e)) {
		itable_remove(e->graph->nodes, node_id);
		while (node->waiters) {
			vine_graph_waiter_finish(node->waiters);
		}
		vine_graph_executor_unlock(e);
	}
	vine_graph_remove_node(e->graph, node);
	debug(D_VINE, "removed node %" PRIu64, node_id);
}

/* Remove dropped nodes that nothing needs anymore, at most limit of them. Return non-zero when some are left. */
static int vine_graph_executor_remove_dropped(struct vine_graph_executor *e, int limit)
{
	uint64_t id;
	/* Nodes are queued by id, so a node removed meanwhile is skipped. Each entry counts against the limit, so a call
	 * that meets a long chain of dropped ancestors stops and leaves the rest queued. */
	while (limit-- > 0 && (id = vine_graph_id_queue_pop(&e->removable))) {
		struct vine_graph_node *node = vine_graph_executor_get_node(e, id);
		if (node && vine_graph_executor_node_is_removable(node)) {
			vine_graph_executor_remove_node(e, node);
		}
	}
	return e->removable.tail != e->removable.head;
}

/* Let go of a node, which is removed once nothing needs it. */
static void vine_graph_executor_drop_node(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	if (node->let_go) {
		return;
	}
	node->let_go = 1;
	if (node->state == VINE_GRAPH_NODE_FAILED) {
		vine_graph_executor_note_failure(e, node);
	}
	if (vine_graph_node_failed(node) || node->state == VINE_GRAPH_NODE_RELEASED) {
		vine_graph_id_queue_push(&e->removable, node->node_id);
	} else {
		vine_graph_output_changed(&e->outputs, node);
		vine_graph_executor_release(e);
	}
}

/*************************************************************/
/* Advancing the run */
/*************************************************************/

/* Return non-zero when a profile fits the largest connected Worker, whose resources are each the largest of any Worker.
 * Memory and GPUs count only when the profile requests them. */
static int vine_graph_profile_fits(const struct vine_graph_profile *profile, const struct rmsummary *largest)
{
	if (profile->cores > largest->cores) {
		return 0;
	}
	if (profile->memory > 0 && profile->memory > largest->memory) {
		return 0;
	}
	return profile->gpus <= 0 || profile->gpus <= largest->gpus;
}

/* Tell the user once for each profile that a node requests more than every connected Worker has. */
static void vine_graph_executor_note_unfit(struct vine_graph_executor *e, const struct vine_graph_node *node, const struct rmsummary *largest)
{
	struct vine_graph_class *class = &e->profiles[node->profile];
	if (class->noticed) {
		return;
	}
	class->noticed = 1;
	const struct vine_graph_profile *p = &class->profile;
	char *parts = xxstrdup("");
	const struct {
		const char *what;
		int64_t wanted;
		int64_t has;
	} resources[] = {{"cores", p->cores, (int64_t)largest->cores}, {"MB of memory", p->memory, (int64_t)largest->memory}, {"GPUs", p->gpus, (int64_t)largest->gpus}};
	for (size_t i = 0; i < sizeof(resources) / sizeof(resources[0]); i++) {
		if (resources[i].wanted > resources[i].has) {
			char *longer = string_format("%s%srequests %" PRId64 " %s; the largest connected Worker has %" PRId64, parts, *parts ? "; " : "", resources[i].wanted, resources[i].what, MAX(resources[i].has, 0));
			free(parts);
			parts = longer;
		}
	}
	debug(D_NOTICE | D_VINE, "%s %s; it waits for a larger Worker", vine_graph_node_name(node), parts);
	free(parts);
}

/* Tell of the nodes whose task waits while every connected Worker is smaller than their profile requests, once each,
 * after two checks in a row found it so, so a Worker that is replaced by a larger one reports nothing. Such a task
 * waits for a larger Worker, which a pool that grows over time may bring. Each instance of the library takes its whole
 * Worker with one slot per core, so a call of more cores than a Worker has never runs there, and neither does a command
 * that requests more than a Worker has. A task waits while it did not complete, and while a new task of a completed
 * node restores its outputs. A node leaves the check once it failed, was removed, or was released and is not being
 * restored, and a restore checks it again. Without Workers, nodes wait unreported. This runs every
 * VINE_GRAPH_CORES_CHECK_SECONDS. It costs O(profiles) while every profile fits and the last walk marked no node, and
 * otherwise O(nodes of profiles other than the default whose outputs may be recomputed). */
static void vine_graph_executor_check_fit(struct vine_graph_executor *e)
{
	timestamp_t now = timestamp_get();
	if (itable_size(e->fit_nodes) == 0 || now - e->fit_check_time < VINE_GRAPH_CORES_CHECK_SECONDS * 1000000ULL) {
		return;
	}
	e->fit_check_time = now;
	const struct rmsummary *largest = e->manager->current_max_worker;
	int workers = largest && largest->cores >= 1;
	int any_unfit = 0;
	for (int i = 1; workers && i < e->profile_count && !any_unfit; i++) {
		any_unfit = !vine_graph_profile_fits(&e->profiles[i].profile, largest);
	}
	if (!any_unfit && e->unfit_marked == 0) {
		return;
	}
	int marked = 0;
	uint64_t node_id;
	void *value;
	ITABLE_ITERATE(e->fit_nodes, node_id, value)
	{
		struct vine_graph_node *node = vine_graph_executor_get_node(e, node_id);
		if (!node || vine_graph_node_failed(node) || node->state == VINE_GRAPH_NODE_RELEASED) {
			itable_remove(e->fit_nodes, node_id);
			continue;
		}
		int waiting = node->state != VINE_GRAPH_NODE_DONE;
		if (!waiting || !workers || vine_graph_profile_fits(&e->profiles[node->profile].profile, largest)) {
			node->unfit = 0;
		} else if (!node->unfit) {
			node->unfit = 1;
		} else {
			vine_graph_executor_note_unfit(e, node, largest);
		}
		marked += node->unfit;
	}
	e->unfit_marked = marked;
}

/* Return the node that keeps an unfinished node from finishing: the node itself, or the first unfinished ancestor found
 * by going from each node to its first unfinished parent. */
static struct vine_graph_node *vine_graph_executor_find_blocker(struct vine_graph_node *node)
{
	for (int i = 0; i < node->parents.count; i++) {
		struct vine_graph_node *parent = node->parents.items[i];
		if (parent->state == VINE_GRAPH_NODE_WAITING || parent->state == VINE_GRAPH_NODE_RUNNING) {
			node = parent;
			i = -1;
		}
	}
	return node;
}

/* Tell the user once when nodes are unfinished and nothing will finish them, which only a defect of this module or of
 * the Manager can cause. Every way forward is a task in the Manager, a checkpoint that readers wait for, or a step
 * that the frontend does. Called while no returned task waits to be handled. Costs O(1) while tasks run, and
 * only a stuck run looks for a name. The run goes on, because nothing is lost by waiting. */
static void vine_graph_executor_check_stuck(struct vine_graph_executor *e)
{
	timestamp_t now = timestamp_get();
	if (e->stuck_noticed || vine_graph_executor_unfinished(e) == 0 || now - e->stuck_check_time < VINE_GRAPH_STUCK_CHECK_SECONDS * 1000000ULL) {
		return;
	}
	e->stuck_check_time = now;
	if (!e->manager || set_size(e->sync_waiting) > 0 || !vine_empty(e->manager)) {
		return;
	}
	struct vine_graph_node *node = NULL;
	uint64_t last = 0;
	if (vine_graph_executor_lock(e)) {
		last = e->graph->last_node_id;
		vine_graph_executor_unlock(e);
	}
	for (uint64_t id = e->first_unfinished; id <= last; id++) {
		node = vine_graph_executor_get_node(e, id);
		if (node && (node->state == VINE_GRAPH_NODE_WAITING || node->state == VINE_GRAPH_NODE_RUNNING)) {
			break;
		}
		if (id == e->first_unfinished && (!node || node->state != VINE_GRAPH_NODE_NEW)) {
			e->first_unfinished++;
		}
		node = NULL;
	}
	struct vine_graph_node *blocker = node ? vine_graph_executor_find_blocker(node) : NULL;
	if (!blocker || blocker->open) {
		return;
	}
	e->stuck_noticed = 1;
	debug(D_NOTICE | D_VINE, "the run is stuck: %s (node %" PRIu64 ") waits for %s (node %" PRIu64 "), which is %s with %d unfinished parents, and the Manager has no task", vine_graph_node_name(node), node->node_id, vine_graph_node_name(blocker), blocker->node_id, vine_graph_state_names[blocker->state], blocker->remaining_parents);
}

/* Say that the run thread is about to sleep in the Manager, so the next call wakes it. Return zero when a call came
 * already. */
static int vine_graph_executor_fall_asleep(struct vine_graph_executor *e)
{
	if (!vine_graph_executor_lock(e)) {
		return 0;
	}
	e->asleep = !e->calls;
	int asleep = e->asleep;
	vine_graph_executor_unlock(e);
	return asleep;
}

static void vine_graph_executor_wake_up(struct vine_graph_executor *e)
{
	if (vine_graph_executor_lock(e)) {
		e->asleep = 0;
		vine_graph_executor_unlock(e);
	}
}

/* Wait for at most seconds until the Manager returned a task, or, without one, until a call came. Return the task, or
 * NULL. */
static struct vine_task *vine_graph_executor_wait(struct vine_graph_executor *e, int seconds)
{
	if (seconds > 0 && !vine_graph_executor_fall_asleep(e)) {
		seconds = 0;
	}
	struct vine_task *task = NULL;
	if (e->manager) {
		task = vine_wait(e->manager, seconds);
	} else if (seconds > 0 && vine_graph_executor_lock(e)) {
		struct timespec until;
		clock_gettime(CLOCK_REALTIME, &until);
		until.tv_sec += seconds;
		while (e->asleep && pthread_cond_timedwait(&e->awake, &e->lock, &until) == 0) {
		}
		vine_graph_executor_unlock(e);
	}
	if (seconds > 0) {
		vine_graph_executor_wake_up(e);
		e->waited_idle = !task;
	}
	return task;
}

/* Keep a Manager alive whose run failed as a whole, so status requests, keepalives, and Workers are answered until the
 * frontend stops the executor. Its tasks are cancelled once, since none can complete, and reads are refused. */
static void vine_graph_executor_idle(struct vine_graph_executor *e)
{
	vine_graph_executor_refuse_reads(e);
	if (!e->tasks_cancelled) {
		vine_graph_executor_cancel_tasks(e);
		e->tasks_cancelled = 1;
	}
	struct vine_task *task = vine_graph_executor_wait(e, VINE_GRAPH_STEP_SECONDS);
	while (task) {
		task = vine_wait(e->manager, 0);
	}
}

/* Return the owned sentence that shows the end of the log of the last instance of the library, or NULL when the Manager
 * does not watch library logs. */
static char *vine_graph_executor_read_library_log(struct vine_graph_executor *e)
{
	char *directory = vine_get_path_library_log(e->manager, NULL);
	DIR *entries = opendir(directory);
	int last = 0;
	struct dirent *entry;
	while (entries && (entry = readdir(entries))) {
		int id = 0;
		if (sscanf(entry->d_name, "library-task-%d.log", &id) == 1) {
			last = MAX(last, id);
		}
	}
	if (entries) {
		closedir(entries);
	}
	char *path = string_format("%s/library-task-%d.log", directory, last);
	free(directory);
	FILE *log = last ? fopen(path, "r") : NULL;
	char *text = NULL;
	if (log) {
		char end[VINE_GRAPH_LIBRARY_LOG_TAIL + 1];
		if (fseek(log, -VINE_GRAPH_LIBRARY_LOG_TAIL, SEEK_END) != 0) {
			rewind(log);
		}
		end[fread(end, 1, VINE_GRAPH_LIBRARY_LOG_TAIL, log)] = 0;
		fclose(log);
		text = string_format("The log of its last instance (%s) ends with:\n%s", path, end);
	}
	free(path);
	return text;
}

/* End the run because the Manager removed the library. */
static void vine_graph_executor_fail_library(struct vine_graph_executor *e)
{
	char *log = vine_graph_executor_read_library_log(e);
	const char *reason = "failed to start on workers too many times and was removed; check that workers can run it and use the manager's environment";
	if (log) {
		vine_graph_executor_fail_run(e, string_format("library %s %s\n%s", e->library_name, reason, log));
	} else {
		vine_graph_executor_fail_run(e, string_format("library %s %s, and set the manager tuning watch-library-logfiles to 1 to keep its logs", e->library_name, reason));
	}
	free(log);
}

/* Do what is due between two waits for tasks. Return non-zero when something is left to do at once. */
static int vine_graph_executor_work(struct vine_graph_executor *e)
{
	int left = vine_graph_executor_handle_calls(e);
	if (e->manager) {
		/* TaskVine removes a library that keeps failing to start, and then no node can run. */
		int done = vine_graph_executor_unfinished(e) == 0 && set_size(e->fetch_pending) == 0;
		if (!done && e->library_name && !vine_manager_find_library_template(e->manager, e->library_name)) {
			vine_graph_executor_fail_library(e);
			return 1;
		}
		/* Reads come first, so a receive slot freed during the last wait goes to an output the caller waits for. */
		vine_graph_executor_process_vault(e);
		vine_graph_executor_restore_lost(e);
		vine_graph_executor_process_fetches(e);
		vine_graph_executor_process_checkpoints(e);
		vine_graph_executor_measure(e);
		vine_graph_executor_check_fit(e);
		vine_graph_executor_check_stuck(e);
	}
	return vine_graph_executor_remove_dropped(e, VINE_GRAPH_REMOVALS_PER_STEP) || left;
}

void vine_graph_executor_run(struct vine_graph_executor *e)
{
	int open = vine_graph_executor_enter(e);
	if (open) {
		vine_graph_executor_unlock(e);
	}
	int quiet = 0; // the last look at the Manager found nothing, so the next one may wait
	while (open) {
		if (e->error) {
			vine_graph_executor_idle(e);
		} else {
			int left = vine_graph_executor_work(e);
			int wait = quiet && !left && !e->error;
			struct vine_task *task = vine_graph_executor_wait(e, wait ? VINE_GRAPH_STEP_SECONDS : 0);
			quiet = !task && !wait && !left;
			/* Settle every task that the Manager has already returned. A wait of zero seconds only collects them. */
			while (task) {
				vine_graph_executor_handle_task(e, task);
				task = vine_wait(e->manager, 0);
			}
		}
		open = vine_graph_executor_enter(e);
		if (open) {
			vine_graph_executor_unlock(e);
		}
	}
	if (e && e->process == vine_graph_process) {
		vine_graph_executor_clear(e);
	}
}
