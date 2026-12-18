#include <errno.h>
#include <inttypes.h>
#include <limits.h>
#include <math.h>
#include <pthread.h>
#include <signal.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
#include <sys/stat.h>
#include <sys/wait.h>

#include "debug.h"
#include "hash_table.h"
#include "macros.h"
#include "path_disk_size_info.h"
#include "priority_queue.h"
#include "set.h"
#include "stringtools.h"
#include "timestamp.h"
#include "vine_graph.h"
#include "vine_graph_executor.h"
#include "vine_graph_vault.h"
#include "unlink_recursive.h"
#include "xxmalloc.h"

#include "vine_file.h"
#include "vine_manager.h"
#include "vine_task.h"
#include "vine_temp.h"

/* Dropped nodes removed per step of vine_graph_executor_wait(). A frontend that drops many nodes at once removes the
 * rest with vine_graph_executor_remove_dropped() at its own pace, so a step never spends long on removals. */
#define VINE_GRAPH_REMOVALS_PER_STEP 256

/* Bytes of a node's failure message that the debug log keeps. The message ends with the function's output, which may
 * be long, while the frontend reads the whole message. */
#define VINE_GRAPH_ERROR_LOGGED 4096

/* What a node whose own task failed and was tried again remembers: the failures that its profile's retries covered,
 * and their kinds, joined by commas, for the message of its final failure. Only nodes that failed so have one. */
struct vine_graph_attempts {
	int own_failures; // failures of its task itself that were retried
	char *history;	  // owned kinds of those failures, such as "timeout, function"
};

/* Order in which ready nodes are submitted. */
typedef enum {
	VINE_GRAPH_PRIORITY_LARGEST_INPUT_FIRST = 0, /* Largest total input size first. */
	VINE_GRAPH_PRIORITY_DEPTH_FIRST,	     /* Deeper nodes first. */
	VINE_GRAPH_PRIORITY_FIFO		     /* Earlier ready time first. */
} vine_graph_priority_mode_t;

/* A first-in first-out queue of node ids in one array, which keeps its capacity, at most 8 bytes per id of the longest
 * backlog. A dttools list allocates an item for every entry, which every dropped node paid twice on its way to
 * removal, and the frees of those items added to the allocator work of removal. */
struct vine_graph_id_queue {
	uint64_t *ids; // owned array of the ids, NULL before the first push
	int head;      // index of the oldest id
	int tail;      // index after the newest id
	int capacity;  // ids allocated
};

/* Seconds of one durability measurement window. */
#define VINE_GRAPH_WINDOW_SECONDS 5

/* Seconds between checks of the nodes of a profile other than the default against the largest connected Worker. A node
 * is reported when two checks in a row find it waiting while every connected Worker is smaller than its request. */
#define VINE_GRAPH_CORES_CHECK_SECONDS 5

/* Microseconds for which a step of the run handles calls of the frontend, so that a long submission does not keep the
 * Manager from its Workers. */
#define VINE_GRAPH_CALLS_PER_STEP_US 50000

/* Seconds between checks whether the run is stuck. */
#define VINE_GRAPH_STUCK_CHECK_SECONDS 1

/* Seconds a large checkpoint waits by default for the readers of its node (see vine_graph_executor_hold()). */
#define VINE_GRAPH_CHECKPOINT_YIELD_DEFAULT 10

/* The widest band of generations that adaptive cut anchoring uses, which bounds what one loss recomputes. It is a power
 * of two, as every band of the adaptive cut is (see vine_graph_executor_adapt_cut()). */
#define VINE_GRAPH_CUT_MAX 32

/* Seconds of checkpoint-rate-limit that may be saved up while no checkpoint starts, which bounds the burst after it. */
#define VINE_GRAPH_RATE_BURST_SECONDS 1

/* Added to the priority of a task that restores lost outputs, so it goes ahead of every other task. It is above any
 * input size, depth, or time that orders the others. */
#define VINE_GRAPH_RESTORE_PRIORITY 1e18

/* Time in microseconds after which a failed receive is tried again. */
#define VINE_GRAPH_VAULT_RETRY_TIME 1000000

/* Counts of one durability measurement window. Large outputs are those above VINE_GRAPH_VAULT_SMALL_FILE, which the
 * vault receives over connections of their own. Small outputs come over the connections of the Workers and are always
 * anchored, because that costs little. */
struct vine_graph_window {
	timestamp_t start;     // when the window began
	timestamp_t sampled;   // when the exposure was last integrated
	double exposure_area;  // integral of exposed outputs over the window, in output-seconds
	uint64_t outputs;      // outputs completed in the window that need the vault to be anchored
	uint64_t large;	       // of which large
	uint64_t large_anchor; // large outputs the vault anchored in the window
	int drained;	       // an admission round of the window left no large output in the queue
};

/* A large output whose checkpoint waits for the readers of its node (see vine_graph_executor_hold()). */
struct vine_graph_hold {
	struct vine_file *file; // a reference to the held file, which a withdrawal or removal leaves valid until expiry
	timestamp_t start;	// when the hold started, so the holds expire in list order whatever checkpoint-yield is
};

/* A task that copies an output that the vault cannot take to a local file, as any task brings its outputs back. */
struct vine_graph_copy {
	struct vine_file *source; // a reference to the output
	struct vine_file *target; // the declared local file
	char *path;		  // owned path of the target
	int failures;		  // copy tasks of this output that failed before this one
};

/* What a call of the frontend asks of the run thread. */
typedef enum {
	VINE_GRAPH_CALL_SUBMIT, /* Submit the node, or close an open one. */
	VINE_GRAPH_CALL_CANCEL, /* Cancel the node. */
	VINE_GRAPH_CALL_FAIL,	/* Fail an open node with a message. */
	VINE_GRAPH_CALL_DROP,	/* The frontend let go of the node. */
	VINE_GRAPH_CALL_KEEP,	/* Say whether the outputs of the node are kept while the frontend holds it. */
	VINE_GRAPH_CALL_FETCH,	/* Bring an output of the node to the Manager. */
	VINE_GRAPH_CALL_HOLD,	/* Release nothing before the matching resume. */
	VINE_GRAPH_CALL_RESUME	/* End a hold. */
} vine_graph_call_type_t;

/* One entry of the queue between the threads of the frontend and the run thread, allocated with what it points to. */
struct vine_graph_call {
	struct vine_graph_call *next;
	vine_graph_call_type_t type;
	uint64_t node_id;	     // looked up when the call is handled, since the node may be gone by then
	int value;		     // output that a fetch asks for, or whether a keep keeps
	const char *message;	     // why a node fails
	struct vine_graph_task task; // copy of what to submit
};

/* One run of a graph on a Manager. The run thread, which calls vine_graph_executor_wait(), owns everything except what
 * stands under lock. The lock is held for a few memory accesses only, never while waiting, over a file operation, or
 * over a call into the Manager other than vine_wake(), which writes one byte to a pipe. */
struct vine_graph_executor {
	pthread_mutex_t lock;		    // guards the members up to the next comment, and the table of the nodes in graph
	int process;			    // vine_graph_process of the process that created the executor
	struct vine_graph_call *calls;	    // oldest call that the run thread did not take yet
	struct vine_graph_call **calls_end; // where the next call is linked
	int asleep;			    // the run thread waits in the Manager, so the next call wakes it
	int closed;			    // vine_graph_executor_stop() was called, after which every call does nothing
	struct itable *sources;		    // id -> owned vine_graph_source
	struct hash_table *source_ids;	    // flags and path -> borrowed vine_graph_source, so one file is declared once
	uint64_t last_source_id;	    // id given to the latest source
	struct vine_graph_source *unneeded; // sources that left the tables, which the run thread undeclares

	/* Of the run thread. */
	struct vine_graph_call *taken; // calls taken from the queue and not handled yet
	int library_seen;	       // the library was installed once, before which no node is linked
	struct vine_graph *graph;      // DAG executed by this executor
	struct vine_manager *manager;  // TaskVine runtime
	struct vine_graph_vault *vault;
	char *directory;	   // owned path of a directory for the vault and for outputs that it cannot take
	double vault_disk_limit;   // vault-disk-limit in GB, or 0 for no limit
	double vault_memory_limit; // vault-memory-limit in GB

	char *library_name;  // library that runs the calls, installed by the frontend, or NULL for a run without calls
	char *function_name; // library function that runs one node

	struct itable *task_id_to_node;		 // maps Manager task id to the id of its graph node after submission
	struct itable *fit_nodes;		 // ids of submitted nodes of a profile other than the default, checked
						 // against the largest connected Worker while their outputs may be recomputed
	timestamp_t fit_check_time;		 // when fit_nodes was last checked
	int unfit_marked;			 // nodes that the last walk of fit_nodes left marked unfit
	struct vine_graph_profile *profiles;	 // owned array of the interned profiles, indexed by profile id
	int profile_count;			 // profiles in use, at least the default profile 0
	int profile_capacity;			 // profiles the array holds
	struct hash_table *profile_ids;		 // "cores:memory:gpus" -> profile id + 1, so equal profiles are one
	struct priority_queue *checkpoint_queue; // borrowed large idata awaiting admission, longest producer first
	struct priority_queue *checkpoint_small; // the same for small idata, which other slots receive
	struct list *checkpoint_failed;		 // files whose checkpoint or fetch failed, to requeue
	timestamp_t checkpoint_retry_time;	 // when failed files are requeued, so a lost source is not retried at once
	struct set *checkpoint_pending;		 // queued or in-flight files; release withdraws them, and the queue drops
						 // files that are no longer pending when they reach its head
	uint64_t checkpoint_sequence;		 // completion order used to break equal checkpoint priorities

	struct set *fetch_pending;		    // borrowed outputs requested at the Manager and not in the vault yet
	struct list *fetch_ready;		    // borrowed pending fetches to try now, queued when one can make progress, maybe twice
	struct list *fetch_small;		    // the same for small files, which other slots receive
	struct itable *copies;			    // vine_file address -> owned path of a fetched output that the vault cannot take
	struct itable *copy_tasks;		    // id of a task that makes such a copy -> its vine_graph_copy
	uint64_t next_copy;			    // number in the name of the next such copy
	struct list *fetched;			    // ids of requested files that became readable and were not reported yet
	struct list *fetch_failed;		    // ids of requested files that cannot be had, not reported yet
	struct list *unfit;			    // ids of nodes that wait for a Worker larger than every connected one, not reported yet
	struct list *finished;			    // nodes that completed or failed and were not reported yet, counted in their refs
	struct vine_graph_id_queue removable;	    // ids of nodes let go by the frontend that may have become removable
	struct vine_graph_id_queue removed;	    // ids of removed nodes that were not reported yet
	int release_holds;			    // holds of the release rule that were not resumed yet
	struct vine_graph_id_queue release_waiting; // ids of nodes that became releasable while releases were held
	int vault_full_noticed;			    // the user was told once that the vault is full
	int unsendable_noticed;			    // the user was told once that the vault cannot take an output

	vine_graph_priority_mode_t priority_mode; // order of ready nodes
	int max_retries;			  // failed attempts allowed per node before it fails
	int release_outputs;			  // release-outputs: 1 lets the release rule prune outputs, 0 keeps them all
	int release_done;			  // release-rule: 0 settles a reader once it is durable, 1 once it is done
	int checkpoint_outputs;			  // checkpoint-outputs: 1 queues outputs for the vault, 0 queues none
	int checkpoint_sync;			  // checkpoint-sync: 1 starts the readers of a node only once it is anchored
	int sync_noticed;			  // the user was told once that readers started before their inputs were anchored
	struct set *sync_waiting;		  // borrowed completed nodes whose children wait for them to be anchored (sync_wait)

	uint64_t state_counts[VINE_GRAPH_NODE_STATES]; // submitted nodes in each state, counted by vine_graph_executor_set_state()

	uint64_t first_unfinished;    // every node with a smaller id finished, which is brought up to date when a run is stuck
	timestamp_t stuck_check_time; // when the run was last checked for being stuck
	int stuck_noticed;	      // the user was told once that the run is stuck

	timestamp_t time_first_task_dispatched; // earliest dispatch time among node tasks
	timestamp_t time_last_task_retrieved;	// latest node task retrieval time
	uint64_t completed_recovery_tasks;	// tasks that recomputed outputs of completed nodes

	/* Durability (see vine_graph_executor_get_durability()). */
	int64_t exposed_outputs;		 // outputs of completed nodes that are neither released nor anchored
	struct vine_graph_window window;	 // counts of the current measurement window
	struct vine_graph_durability durability; // what the last complete window measured
	int cut_setting;			 // checkpoint-cut: -1 adapts the band, 0 anchors every output, k fixes it
	int cut;				 // generations per anchored band of large outputs, or 0 to anchor each
	int overloaded_windows;			 // consecutive windows in which large outputs always waited
	int underloaded_windows;		 // consecutive windows of a cut in which the vault would keep up
	int cut_noticed;			 // the user was told once that anchoring falls behind

	/* The token bucket of checkpoint-rate-limit (see vine_graph_executor_rate_allows()). */
	double rate_limit;     // bytes per second of outputs whose checkpoints may start, or 0 for no limit
	double rate_tokens;    // bytes that may start now, negative after a start until the limit has paid for it
	timestamp_t rate_time; // when the tokens were last filled

	timestamp_t yield_us; // checkpoint-yield: how long a large checkpoint waits for the readers of its node, or 0
	struct set *held;     // borrowed pending large files whose checkpoint waits for the readers of their node
	struct set *yielded;  // borrowed queued files that waited once, which are admitted when they reach the head again
	struct list *holds;   // owned holds in the order they started

	struct itable *attempts; // node id -> owned vine_graph_attempts of a node whose own failures were retried

	char *error;	     // why the run failed as a whole, or NULL
	int tasks_cancelled; // the tasks of a run that failed as a whole were cancelled
	int waited_idle;     // the last blocking wait of the Manager returned no task, so the next submission wakes it
};

/*************************************************************/
/* Id queues */
/*************************************************************/

/* Append an id. A full array first drops the ids already popped when they are at least half of it, and otherwise
 * doubles, so each id is moved a constant number of times on average. */
static void vine_graph_id_queue_push(struct vine_graph_id_queue *q, uint64_t id)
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
/* The lock and the queue of calls */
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
static int vine_graph_executor_lock(struct vine_graph_executor *e)
{
	if (!e || e->process != vine_graph_process) {
		return 0;
	}
	pthread_mutex_lock(&e->lock);
	return 1;
}

static void vine_graph_executor_unlock(struct vine_graph_executor *e)
{
	pthread_mutex_unlock(&e->lock);
}

/* Take the lock for a call of the frontend, which does nothing once the executor was stopped. */
static int vine_graph_executor_enter(struct vine_graph_executor *e)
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
static struct vine_graph_node *vine_graph_executor_get_node(struct vine_graph_executor *e, uint64_t node_id)
{
	if (!vine_graph_executor_lock(e)) {
		return NULL;
	}
	struct vine_graph_node *node = vine_graph_get_node(e->graph, node_id);
	vine_graph_executor_unlock(e);
	return node;
}

/* Append a call to the queue, and wake the run thread when it sleeps. Called with the lock held. */
static void vine_graph_executor_append(struct vine_graph_executor *e, struct vine_graph_call *call)
{
	*e->calls_end = call;
	e->calls_end = &call->next;
	if (e->asleep) {
		e->asleep = 0;
		vine_wake(e->manager);
	}
}

/* Copy bytes to the free space of an allocation, and move past them. Return the copy, or NULL for NULL. */
static char *vine_graph_pack(char **space, const char *bytes, size_t length)
{
	if (!bytes) {
		return NULL;
	}
	char *copy = *space;
	memcpy(copy, bytes, length);
	*space += length;
	return copy;
}

static size_t vine_graph_string_size(const char *string)
{
	return string ? strlen(string) + 1 : 0;
}

/* Append a call that needs no more than a node, or 0 for none, a number, and a message or NULL. Return zero, or -1 for a node that is not
 * submitted. */
static int vine_graph_executor_call(struct vine_graph_executor *e, vine_graph_call_type_t type, uint64_t node_id, int value, const char *message)
{
	size_t length = vine_graph_string_size(message);
	struct vine_graph_call *call = calloc(1, sizeof(*call) + length);
	if (!call) {
		return -1;
	}
	char *space = (char *)(call + 1);
	call->message = vine_graph_pack(&space, message, length);
	call->type = type;
	call->value = value;
	if (!vine_graph_executor_enter(e)) {
		free(call);
		return -1;
	}
	call->node_id = node_id;
	struct vine_graph_node *node = node_id ? vine_graph_get_node(e->graph, node_id) : NULL;
	int known = !node_id || (node && node->submitted);
	if (known) {
		vine_graph_executor_append(e, call);
	}
	vine_graph_executor_unlock(e);
	if (!known) {
		free(call);
	}
	return known ? 0 : -1;
}

/* Copy a task with everything it points to into one allocation. Return NULL when there is no memory. */
static struct vine_graph_call *vine_graph_pack_task(const struct vine_graph_task *t)
{
	size_t arrays = sizeof(*t->inputs) * t->input_count + 2 * sizeof(char *) * t->output_count;
	size_t bytes = vine_graph_string_size(t->name) + vine_graph_string_size(t->command);
	for (int i = 0; i < t->input_count; i++) {
		bytes += vine_graph_string_size(t->inputs[i].task_path) + (t->inputs[i].data ? t->inputs[i].length : 0);
	}
	for (int i = 0; i < t->output_count; i++) {
		bytes += vine_graph_string_size(t->outputs[i]) + vine_graph_string_size(t->adopt ? t->adopt[i] : NULL);
	}
	struct vine_graph_call *call = calloc(1, sizeof(*call) + arrays + bytes);
	if (!call) {
		return NULL;
	}
	call->task = *t;
	struct vine_graph_input *inputs = (struct vine_graph_input *)(call + 1);
	const char **outputs = (const char **)(inputs + t->input_count);
	const char **adopt = outputs + t->output_count;
	char *space = (char *)(adopt + t->output_count);
	call->task.name = vine_graph_pack(&space, t->name, vine_graph_string_size(t->name));
	call->task.command = vine_graph_pack(&space, t->command, vine_graph_string_size(t->command));
	for (int i = 0; i < t->input_count; i++) {
		inputs[i] = t->inputs[i];
		inputs[i].task_path = vine_graph_pack(&space, t->inputs[i].task_path, vine_graph_string_size(t->inputs[i].task_path));
		inputs[i].data = vine_graph_pack(&space, t->inputs[i].data, t->inputs[i].data ? t->inputs[i].length : 0);
	}
	for (int i = 0; i < t->output_count; i++) {
		outputs[i] = vine_graph_pack(&space, t->outputs[i], vine_graph_string_size(t->outputs[i]));
		adopt[i] = t->adopt ? vine_graph_pack(&space, t->adopt[i], vine_graph_string_size(t->adopt[i])) : NULL;
	}
	call->task.inputs = inputs;
	call->task.outputs = outputs;
	call->task.adopt = t->adopt ? adopt : NULL;
	return call;
}

static void vine_graph_free_calls(struct vine_graph_call *call)
{
	while (call) {
		struct vine_graph_call *next = call->next;
		free(call);
		call = next;
	}
}

/*************************************************************/
/* Calls that any thread may make */
/*************************************************************/

uint64_t vine_graph_executor_new_node(struct vine_graph_executor *e)
{
	if (!vine_graph_executor_enter(e)) {
		return 0;
	}
	uint64_t node_id = vine_graph_add_node(e->graph);
	vine_graph_executor_unlock(e);
	return node_id;
}

/* Return zero when a submission can be accepted: its node is new or open, its parents are submitted, and its files are
 * known. Called with the lock held. */
static int vine_graph_executor_check_submission(struct vine_graph_executor *e, const struct vine_graph_node *node, const struct vine_graph_task *t)
{
	if (!node) {
		return -1;
	}
	for (int i = 0; i < t->input_count; i++) {
		const struct vine_graph_input *input = &t->inputs[i];
		if (input->node) {
			const struct vine_graph_node *parent = vine_graph_get_node(e->graph, input->node);
			if (!parent || !parent->submitted || parent == node || input->output < 0 || input->output >= parent->output_count) {
				return -1;
			}
		} else if (input->file ? !itable_lookup(e->sources, input->file) : !input->data) {
			return -1;
		}
	}
	return 0;
}

int vine_graph_executor_submit(struct vine_graph_executor *e, uint64_t node_id, const struct vine_graph_task *t)
{
	if (!t || t->input_count < 0 || t->output_count < 0) {
		return -1;
	}
	struct vine_graph_call *call = vine_graph_pack_task(t);
	if (!call) {
		return -1;
	}
	call->type = VINE_GRAPH_CALL_SUBMIT;
	if (!vine_graph_executor_enter(e)) {
		free(call);
		return -1;
	}
	struct vine_graph_node *node = vine_graph_get_node(e->graph, node_id);
	/* A second submission closes an open node, and says nothing new of any other. */
	int known = node && node->submitted && !node->closing;
	int result = known ? 0 : vine_graph_executor_check_submission(e, node, t);
	if (!known && result == 0) {
		for (int i = 0; i < t->input_count; i++) {
			if (!t->inputs[i].node && t->inputs[i].file) {
				struct vine_graph_source *source = itable_lookup(e->sources, t->inputs[i].file);
				source->readers++;
			}
		}
		if (!node->submitted) {
			node->submitted = 1;
			node->output_count = t->output_count;
			node->closing = (t->flags & VINE_GRAPH_TASK_CLIENT) != 0;
		} else {
			node->closing = 0;
		}
		call->node_id = node_id;
		vine_graph_executor_append(e, call);
		call = NULL;
	}
	vine_graph_executor_unlock(e);
	free(call);
	return result;
}

int vine_graph_executor_cancel(struct vine_graph_executor *e, uint64_t node_id)
{
	return vine_graph_executor_call(e, VINE_GRAPH_CALL_CANCEL, node_id, 0, NULL);
}

int vine_graph_executor_fail(struct vine_graph_executor *e, uint64_t node_id, const char *message)
{
	return vine_graph_executor_call(e, VINE_GRAPH_CALL_FAIL, node_id, 0, message ? message : "it failed");
}

int vine_graph_executor_drop(struct vine_graph_executor *e, uint64_t node_id)
{
	if (!vine_graph_executor_enter(e)) {
		return -1;
	}
	/* Nothing in the run knows a node that was not submitted, so it goes at once. */
	struct vine_graph_node *node = vine_graph_get_node(e->graph, node_id);
	int unused = node && !node->submitted;
	if (unused) {
		itable_remove(e->graph->nodes, node_id);
	}
	vine_graph_executor_unlock(e);
	if (unused) {
		vine_graph_node_unref(node);
		return 0;
	}
	return vine_graph_executor_call(e, VINE_GRAPH_CALL_DROP, node_id, 0, NULL);
}

int vine_graph_executor_keep(struct vine_graph_executor *e, uint64_t node_id, int keep)
{
	return vine_graph_executor_call(e, VINE_GRAPH_CALL_KEEP, node_id, keep, NULL);
}

int vine_graph_executor_hold_releases(struct vine_graph_executor *e)
{
	return vine_graph_executor_call(e, VINE_GRAPH_CALL_HOLD, 0, 0, NULL);
}

int vine_graph_executor_resume_releases(struct vine_graph_executor *e)
{
	return vine_graph_executor_call(e, VINE_GRAPH_CALL_RESUME, 0, 0, NULL);
}

int vine_graph_executor_fetch(struct vine_graph_executor *e, uint64_t node_id, int output)
{
	return vine_graph_executor_call(e, VINE_GRAPH_CALL_FETCH, node_id, output, NULL);
}

uint64_t vine_graph_executor_add_file(struct vine_graph_executor *e, const char *path, int flags)
{
	if (!path) {
		return 0;
	}
	char *key = string_format("%d:%s", flags, path);
	struct vine_graph_source *made = calloc(1, sizeof(*made));
	if (!made || !vine_graph_executor_enter(e)) {
		free(made);
		free(key);
		return 0;
	}
	struct vine_graph_source *source = hash_table_lookup(e->source_ids, key);
	if (!source) {
		source = made;
		made = NULL;
		source->id = ++e->last_source_id;
		source->path = xxstrdup(path);
		source->flags = flags;
		itable_insert(e->sources, source->id, source);
		hash_table_insert(e->source_ids, key, source);
	}
	source->held = 1;
	uint64_t id = source->id;
	vine_graph_executor_unlock(e);
	free(made);
	free(key);
	return id;
}

/* Take a source that nobody needs out of the tables. Called with the lock held. */
static void vine_graph_executor_forget_source(struct vine_graph_executor *e, struct vine_graph_source *source)
{
	char *key = string_format("%d:%s", source->flags, source->path);
	hash_table_remove(e->source_ids, key);
	itable_remove(e->sources, source->id);
	free(key);
}

int vine_graph_executor_drop_file(struct vine_graph_executor *e, uint64_t file_id)
{
	if (!vine_graph_executor_enter(e)) {
		return 0;
	}
	struct vine_graph_source *source = itable_lookup(e->sources, file_id);
	int read = source && source->readers > 0;
	if (source) {
		source->held = 0;
		if (!read) {
			vine_graph_executor_forget_source(e, source);
			source->next = e->unneeded;
			e->unneeded = source;
		}
	}
	vine_graph_executor_unlock(e);
	return read;
}

/*************************************************************/
/* Lifecycle and settings */
/*************************************************************/

static int vine_graph_executor_intern_profile(struct vine_graph_executor *e, const struct vine_graph_profile *p);

struct vine_graph_executor *vine_graph_executor_create(struct vine_manager *manager, const char *library_name, const char *function_name, const char *directory, int low_port, int high_port)
{
	if (!manager || (library_name && !function_name) || !directory) {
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
	e->vault = vine_graph_vault_create(manager, directory, low_port, high_port);
	if (!e->vault) {
		vine_graph_delete(e->graph);
		free(e);
		return NULL;
	}
	e->directory = xxstrdup(directory);
	e->manager = manager;
	if (library_name) {
		e->library_name = xxstrdup(library_name);
		e->function_name = xxstrdup(function_name);
	}
	pthread_once(&vine_graph_process_once, vine_graph_watch_forks);
	e->process = vine_graph_process;
	pthread_mutex_init(&e->lock, NULL);
	e->calls_end = &e->calls;
	e->sources = itable_create(0);
	e->source_ids = hash_table_create(0, 0);
	e->task_id_to_node = itable_create(0);
	e->fit_nodes = itable_create(0);
	e->profile_ids = hash_table_create(0, 0);
	e->attempts = itable_create(0);
	struct vine_graph_profile default_profile = {1, 0, 0, 0, 0, 0};
	vine_graph_executor_intern_profile(e, &default_profile);
	e->checkpoint_queue = priority_queue_create(0);
	e->checkpoint_small = priority_queue_create(0);
	e->checkpoint_failed = list_create();
	e->checkpoint_pending = set_create(0);
	e->yield_us = VINE_GRAPH_CHECKPOINT_YIELD_DEFAULT * 1000000ULL;
	e->held = set_create(0);
	e->yielded = set_create(0);
	e->sync_waiting = set_create(0);
	e->holds = list_create();
	e->fetch_pending = set_create(0);
	e->fetch_ready = list_create();
	e->fetch_small = list_create();
	e->copies = itable_create(0);
	e->copy_tasks = itable_create(0);
	e->finished = list_create();
	e->fetched = list_create();
	e->fetch_failed = list_create();
	e->unfit = list_create();
	e->priority_mode = VINE_GRAPH_PRIORITY_LARGEST_INPUT_FIRST;
	e->max_retries = 5;
	e->release_outputs = 1;
	e->checkpoint_outputs = 1;
	e->time_first_task_dispatched = UINT64_MAX;
	e->cut_setting = -1;
	e->first_unfinished = 1;
	e->window.start = e->window.sampled = timestamp_get();
	/* The graph runs nodes again itself when their outputs are lost. */
	vine_disable_recovery_tasks(manager);
	return e;
}

static void vine_graph_executor_release_inputs(struct vine_graph_executor *e, struct vine_graph_node *node);
static void vine_graph_executor_undeclare_source(struct vine_graph_executor *e, struct vine_graph_source *source);

static void vine_graph_copy_delete(struct vine_graph_executor *e, struct vine_graph_copy *copy)
{
	vine_undeclare_file(e->manager, copy->target);
	vine_file_delete(copy->source);
	free(copy->path);
	free(copy);
}

/* Stop only this run's tasks, before undeclaring their files. */
static void vine_graph_executor_cancel_tasks(struct vine_graph_executor *e)
{
	struct list *tasks = list_create();
	struct vine_task *task;
	uint64_t id;
	ITABLE_ITERATE(e->manager->tasks, id, task)
	{
		if (itable_lookup(e->task_id_to_node, id) || itable_lookup(e->copy_tasks, id)) {
			list_push_tail(tasks, (void *)(uintptr_t)id);
			vine_cancel_by_task_id(e->manager, (int)id);
		}
	}
	/* The Manager puts each cancelled task at the head of its retrieved list, so the newest is collected first. */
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

/* Delete the copy of an output at the Manager, which is not needed anymore. */
static void vine_graph_executor_remove_copy(struct vine_graph_executor *e, struct vine_file *file)
{
	vine_graph_vault_remove(e->vault, file);
	char *path = itable_remove(e->copies, (uint64_t)(uintptr_t)file);
	if (path) {
		unlink_recursive(path);
		free(path);
	}
}

void vine_graph_executor_stop(struct vine_graph_executor *e)
{
	if (!vine_graph_executor_enter(e)) {
		return;
	}
	e->closed = 1;
	vine_graph_executor_unlock(e);
	vine_graph_executor_cancel_tasks(e);
	/* The vault refers to files, so it goes first. */
	vine_graph_vault_delete(e->vault);
	uint64_t file_id;
	struct vine_file *file;
	struct vine_graph_mount *output;
	ITABLE_ITERATE(e->graph->producers, file_id, output)
	{
		vine_undeclare_file(e->manager, output->file);
	}
	struct vine_graph_source *source;
	ITABLE_ITERATE(e->sources, file_id, source)
	{
		vine_graph_executor_undeclare_source(e, source);
	}
	while ((source = e->unneeded)) {
		e->unneeded = source->next;
		vine_graph_executor_undeclare_source(e, source);
	}
	itable_delete(e->sources);
	hash_table_delete(e->source_ids);
	vine_graph_free_calls(e->calls);
	vine_graph_free_calls(e->taken);
	/* Report entries keep removed nodes until the graph frees the nodes that remain. */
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
	while ((node = list_pop_head(e->finished))) {
		vine_graph_node_unref(node);
	}
	vine_graph_delete(e->graph);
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
	struct priority_queue *queues[] = {e->checkpoint_queue, e->checkpoint_small};
	for (size_t i = 0; i < sizeof(queues) / sizeof(queues[0]); i++) {
		while ((file = priority_queue_pop(queues[i]))) {
			vine_file_delete(file);
		}
		priority_queue_delete(queues[i]);
	}
	struct list *queued[] = {e->checkpoint_failed, e->fetch_ready, e->fetch_small};
	for (size_t i = 0; i < sizeof(queued) / sizeof(queued[0]); i++) {
		while ((file = list_pop_head(queued[i]))) {
			vine_file_delete(file);
		}
		list_delete(queued[i]);
	}
	set_delete(e->checkpoint_pending);
	struct vine_graph_hold *hold;
	while ((hold = list_pop_head(e->holds))) {
		vine_file_delete(hold->file);
		free(hold);
	}
	list_delete(e->holds);
	set_delete(e->held);
	set_delete(e->yielded);
	set_delete(e->sync_waiting);
	set_delete(e->fetch_pending);
	char *path;
	ITABLE_ITERATE(e->copies, file_id, path)
	{
		unlink_recursive(path);
		free(path);
	}
	itable_delete(e->copies);
	itable_delete(e->copy_tasks);
	free(e->directory);
	list_delete(e->finished);
	free(e->removable.ids);
	free(e->release_waiting.ids);
	free(e->removed.ids);
	list_delete(e->fetched);
	list_delete(e->fetch_failed);
	list_delete(e->unfit);
	free(e->library_name);
	free(e->function_name);
	free(e->error);
	e->error = NULL;
}

void vine_graph_executor_delete(struct vine_graph_executor *e)
{
	vine_graph_executor_stop(e);
	/* A child of a fork cannot take down what belongs to its parent. */
	if (e && e->process == vine_graph_process) {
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
		e->release_outputs = release;
		return NULL;
	} else if (strcmp(name, "release-rule") == 0) {
		if (strcmp(value, "durable") == 0) {
			e->release_done = 0;
		} else if (strcmp(value, "done") == 0) {
			e->release_done = 1;
		} else {
			return "use durable to release outputs once their readers are durable, or done once their readers completed";
		}
		return NULL;
	} else if (strcmp(name, "checkpoint-outputs") == 0) {
		int checkpoint = 0;
		if (vine_graph_parse_count(value, &checkpoint) || checkpoint > 1) {
			return "use 1 to checkpoint outputs into the vault, or 0 to checkpoint none";
		}
		e->checkpoint_outputs = checkpoint;
		return NULL;
	} else if (strcmp(name, "checkpoint-sync") == 0) {
		int sync = 0;
		if (vine_graph_parse_count(value, &sync) || sync > 1) {
			return "use 1 to start the readers of an output only once it is in the vault, or 0 to start them at once";
		}
		e->checkpoint_sync = sync;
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
		e->cut = MAX(cut, 0);
		e->overloaded_windows = 0;
		e->underloaded_windows = 0;
		return NULL;
	} else if (strcmp(name, "checkpoint-yield") == 0) {
		char *end;
		double seconds = strtod(value, &end);
		if (end == value || *end || !(seconds >= 0 && seconds <= 86400)) {
			return "use the seconds, at most 86400, that a large checkpoint waits for the readers of its node, or 0";
		}
		e->yield_us = (timestamp_t)(seconds * 1e6);
		return NULL;
	} else if (strcmp(name, "vault-disk-limit") == 0) {
		return vine_graph_executor_set_vault_limit(e, &e->vault_disk_limit, value);
	} else if (strcmp(name, "vault-memory-limit") == 0) {
		return vine_graph_executor_set_vault_limit(e, &e->vault_memory_limit, value);
	}
	return "it is not a vine_graph setting";
}

int vine_graph_executor_tune(struct vine_graph_executor *e, const char *name, const char *value)
{
	if (!e || !name || !value) {
		return -1;
	}
	const char *problem = vine_graph_executor_apply_setting(e, name, value);
	if (problem) {
		debug(D_VINE, "invalid value %s for %s: %s", value, name, problem);
		return -1;
	}
	return 0;
}

const char *vine_graph_executor_check_setting(const char *name, const char *value)
{
	if (!name || !value) {
		return "a setting needs a name and a value";
	}
	/* Tuning only records settings, so a scratch executor applies the same rules without a Manager. */
	struct vine_graph_executor scratch = {0};
	return vine_graph_executor_apply_setting(&scratch, name, value);
}

/*************************************************************/
/* Files of the frontend, and what a node requests */
/*************************************************************/

/* Declare the file of a source, for the first node that reads it. Return zero, or -1 when the Manager does not take it. */
static int vine_graph_executor_declare_source(struct vine_graph_executor *e, struct vine_graph_source *source)
{
	if (source->file) {
		return 0;
	}
	if (source->flags & VINE_GRAPH_FILE_URL) {
		/* TaskVine finds the X509 proxy of an XRootD input itself (X509_USER_PROXY). */
		if (strncmp(source->path, "root://", 7) == 0) {
			source->file = vine_declare_xrootd(e->manager, source->path, NULL, NULL, VINE_CACHE_LEVEL_WORKFLOW, 0);
		} else {
			source->file = vine_declare_url(e->manager, source->path, VINE_CACHE_LEVEL_WORKFLOW, 0);
		}
		return source->file ? 0 : -1;
	}
	char *link = NULL;
	if (!(source->flags & (VINE_GRAPH_FILE_OWNED | VINE_GRAPH_FILE_SHARED))) {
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

/* Undeclare and free a source that left the tables, and delete its file when the executor owns it. */
static void vine_graph_executor_undeclare_source(struct vine_graph_executor *e, struct vine_graph_source *source)
{
	struct vine_file *file = source->file;
	/* Declaring a path that the Manager knows already returns its file with one more reference. Whoever undeclares it
	 * first takes it out of the table, and each other one only drops its reference. */
	if (file && vine_manager_lookup_file(e->manager, vine_file_cached_name(file)) == file) {
		vine_undeclare_file(e->manager, file);
	} else {
		vine_file_delete(file);
	}
	if (source->flags & VINE_GRAPH_FILE_OWNED) {
		unlink(source->path);
	}
	free(source->path);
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
		vine_graph_executor_forget_source(e, source);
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
	if (given->cores < 0 || p.memory < 0 || p.gpus < 0 || p.time_limit < 0 || p.retries < 0 || e->profile_count == INT_MAX - 1) {
		return -1;
	}
	if (e->profile_count > 0 && p.cores == 1 && !p.memory && !p.gpus && !p.time_limit && !p.retries && !p.retry) {
		return 0;
	}
	char *key = string_format("%d:%" PRId64 ":%d:%" PRId64 ":%d:%d", p.cores, p.memory, p.gpus, p.time_limit, p.retries, p.retry);
	uintptr_t found = (uintptr_t)hash_table_lookup(e->profile_ids, key);
	if (!found) {
		if (e->profile_count == e->profile_capacity) {
			e->profile_capacity = e->profile_capacity ? 2 * e->profile_capacity : 8;
			e->profiles = xxrealloc(e->profiles, sizeof(*e->profiles) * e->profile_capacity);
		}
		e->profiles[e->profile_count] = p;
		found = ++e->profile_count;
		hash_table_insert(e->profile_ids, key, (void *)found);
	}
	free(key);
	return (int)(found - 1);
}

/*************************************************************/
/* Node tasks */
/*************************************************************/

/* Record why the run failed as a whole. The first reason wins. */
static void vine_graph_executor_fail_run(struct vine_graph_executor *e, char *error)
{
	debug(D_ERROR, "vine_graph run failed: %s", error);
	if (e->error) {
		free(error);
		return;
	}
	e->error = error;
}

/* The states that may follow each state. */
static const unsigned vine_graph_next_states[VINE_GRAPH_NODE_STATES] = {
		[VINE_GRAPH_NODE_NEW] = 1 << VINE_GRAPH_NODE_WAITING,
		[VINE_GRAPH_NODE_WAITING] = 1 << VINE_GRAPH_NODE_RUNNING | 1 << VINE_GRAPH_NODE_DONE | 1 << VINE_GRAPH_NODE_FAILED,
		[VINE_GRAPH_NODE_RUNNING] = 1 << VINE_GRAPH_NODE_DONE | 1 << VINE_GRAPH_NODE_FAILED,
		[VINE_GRAPH_NODE_DONE] = 1 << VINE_GRAPH_NODE_RELEASED | 1 << VINE_GRAPH_NODE_RERUNNING,
		[VINE_GRAPH_NODE_RELEASED] = 1 << VINE_GRAPH_NODE_RERUNNING | 1 << VINE_GRAPH_NODE_REMOVED,
		[VINE_GRAPH_NODE_RERUNNING] = 1 << VINE_GRAPH_NODE_DONE | 1 << VINE_GRAPH_NODE_LOST,
		[VINE_GRAPH_NODE_LOST] = 1 << VINE_GRAPH_NODE_REMOVED,
		[VINE_GRAPH_NODE_FAILED] = 1 << VINE_GRAPH_NODE_REMOVED,
};

static const char *const vine_graph_state_names[VINE_GRAPH_NODE_STATES] = {"new", "waiting", "running", "done", "released", "running again", "lost", "failed", "removed"};

/* Change the state of a node. Every change goes through here, so the counts are always right, and a change that the
 * life of a node does not know ends the run instead of leaving it wrong. */
static void vine_graph_executor_set_state(struct vine_graph_executor *e, struct vine_graph_node *node, vine_graph_node_state_t state)
{
	if (!(vine_graph_next_states[node->state] & 1 << state)) {
		vine_graph_executor_fail_run(e, string_format("node %" PRIu64 " cannot change from %s to %s", node->node_id, vine_graph_state_names[node->state], vine_graph_state_names[state]));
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

static void vine_graph_executor_fail_node(struct vine_graph_executor *e, struct vine_graph_node *node, uint64_t source_id, vine_graph_failure_t failure, char *error);
static void vine_graph_executor_reader_start(struct vine_graph_executor *e, struct vine_graph_node *node);
static void vine_graph_executor_forget_checkpoint(struct vine_graph_executor *e, struct vine_file *file);
static struct vine_graph_node *vine_graph_executor_find_failed_parent(struct vine_graph_executor *e, struct vine_graph_node *node);

/* Queue a node for a report to the frontend. The entry keeps the node's structure until the report. */
static void vine_graph_executor_report(struct list *reports, struct vine_graph_node *node)
{
	node->refs++;
	list_push_tail(reports, node);
}

/* Return the id of the next reported node that was not removed meanwhile, or zero. */
static uint64_t vine_graph_executor_next_report(struct list *reports)
{
	struct vine_graph_node *node;
	while ((node = list_pop_head(reports))) {
		uint64_t node_id = node->state == VINE_GRAPH_NODE_REMOVED ? 0 : node->node_id;
		vine_graph_node_unref(node);
		if (node_id) {
			return node_id;
		}
	}
	return 0;
}

static void vine_graph_executor_uncount_local(struct vine_graph_mount *mount);
static void vine_graph_executor_recount(struct vine_graph_executor *e, struct vine_graph_node *node);

/* Return non-zero when checkpoint-rate-limit lets a checkpoint start now. The limit is a token bucket in bytes: it
 * fills at the limit, holds at most VINE_GRAPH_RATE_BURST_SECONDS of it, and a checkpoint may start while it holds
 * anything. A checkpoint that starts takes the size of its file, which may leave the bucket in debt, so a file larger
 * than the bucket still starts, and the next one waits until the limit has paid for it. The bytes of the checkpoints
 * that start therefore stay at the limit over any time long against the bucket and the largest file. Each call costs
 * O(1). */
static int vine_graph_executor_rate_allows(struct vine_graph_executor *e)
{
	if (e->rate_limit <= 0) {
		return 1;
	}
	timestamp_t now = timestamp_get();
	if (now > e->rate_time) {
		e->rate_tokens = MIN(e->rate_tokens + e->rate_limit * (double)(now - e->rate_time) / 1e6, e->rate_limit * VINE_GRAPH_RATE_BURST_SECONDS);
	}
	e->rate_time = now;
	return e->rate_tokens > 0;
}

/* Ask the vault for a copy of a pending file, and charge a receive that starts to checkpoint-rate-limit. A fetch for
 * the frontend is never charged. */
static vine_graph_vault_answer_t vine_graph_executor_start_checkpoint(struct vine_graph_executor *e, struct vine_file *file)
{
	vine_graph_vault_answer_t answer = vine_graph_vault_request(e->vault, file, 0);
	if (e->rate_limit > 0 && answer == VINE_GRAPH_VAULT_ADMITTED) {
		e->rate_tokens -= (double)vine_file_size(file);
	}
	return answer;
}

/* Reset an output that a new task will write. The program may still read a copy that the vault could not take. */
static void vine_graph_executor_reset_output(struct vine_graph_executor *e, struct vine_file *file)
{
	struct vine_graph_mount *mount = vine_graph_find_output(e->graph, file);
	vine_graph_executor_forget_checkpoint(e, file);
	vine_graph_vault_remove(e->vault, file);
	vine_graph_executor_uncount_local(mount);
	vine_graph_executor_recount(e, mount->node);
	mount->unsendable = 0;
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

/* Submit one new task for a node. The task runs the node function in the library, as a call that occupies the cores of
 * its profile in slots of the library, or the node's command as a standard task with what its profile requests. A node
 * that reads an output of a failed parent that exists nowhere fails instead, because its task would wait forever.
 * Return zero, or -1 after failing the node. */
static int vine_graph_executor_submit_attempt(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	if (vine_graph_node_failed(node)) {
		return -1;
	}
	struct vine_graph_node *failed_parent = vine_graph_executor_find_failed_parent(e, node);
	if (failed_parent) {
		vine_graph_executor_fail_node(e, node, failed_parent->failure_source_id, VINE_GRAPH_FAILURE_NONE, NULL);
		return -1;
	}
	const char *command = vine_graph_get_command(e->graph, node);
	struct vine_task *task = vine_task_create(command ? command : e->function_name);
	if (!task) {
		vine_graph_executor_fail_node(e, node, node->node_id, VINE_GRAPH_FAILURE_SUBMIT, xxstrdup("could not create its task"));
		return -1;
	}
	const struct vine_graph_profile *profile = &e->profiles[node->profile];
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
		 * before its first task if only some outputs of the node could be adopted. */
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
	if (node->task && vine_task_get_result(node->task) == VINE_RESULT_INPUT_MISSING) {
		/* The last task only lacked an input, so this one continues its tries, which count the lost workers. */
		task->try_count = node->task->try_count;
		priority = node->task->user_priority;
	}
	vine_task_set_priority(task, priority);
	int task_id = mounted ? vine_submit(e->manager, task) : 0;
	if (task_id <= 0) {
		vine_task_delete(task);
		vine_graph_executor_fail_node(e, node, node->node_id, VINE_GRAPH_FAILURE_SUBMIT, xxstrdup("could not submit its task"));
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
	vine_graph_executor_reader_start(e, node);

	return 0;
}

/* Mark a completed node to run again because its output file exists nowhere. asked tells that the frontend asked for
 * the output, or for one of a descendant, rather than that only a loss needs it. */
static void vine_graph_executor_start_restore(struct vine_graph_executor *e, struct vine_graph_node *node, struct vine_file *file, int asked)
{
	debug(D_VINE, "node %" PRIu64 " runs again to restore %s", node->node_id, vine_file_cached_name(file));
	node->asked = asked && node->state == VINE_GRAPH_NODE_RELEASED;
	vine_graph_executor_set_state(e, node, VINE_GRAPH_NODE_RERUNNING);
	vine_graph_executor_recount(e, node);
}

/* Submit a new task for a node, and run again the completed producers of the inputs that exist nowhere, and theirs in
 * turn. All are submitted at once, and the Manager holds each task until its inputs exist. */
static void vine_graph_executor_submit_task(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	struct list *restores = NULL;
	while (node) {
		int submitted = vine_graph_executor_submit_attempt(e, node) == 0;
		for (int i = 0; submitted && i < node->inputs.count; i++) {
			struct vine_graph_mount *mount = node->inputs.items[i];
			struct vine_graph_node *producer = mount->after ? NULL : vine_graph_get_producer(e->graph, mount->file);
			if (!producer || !vine_graph_node_completed(producer) || vine_temp_exists_somewhere(e->manager, mount->file)) {
				continue;
			}
			if (producer->state != VINE_GRAPH_NODE_RERUNNING) {
				/* An unfinished node reads a released output only if it was submitted after the release. */
				vine_graph_executor_start_restore(e, producer, mount->file, vine_graph_node_completed(node) ? node->asked : 1);
				restores = restores ? restores : list_create();
				list_push_tail(restores, producer);
			} else if (mount->file->state == VINE_FILE_STATE_AVAILABLE) {
				/* The running restore does not write this output, so the producer runs once more after it. The reset
				 * makes the readers wait meanwhile. */
				vine_graph_executor_reset_output(e, mount->file);
			}
		}
		node = restores ? list_pop_head(restores) : NULL;
	}
	list_delete(restores);
}

/* After a node completes, submit each child whose parents have now all completed. The ready children are collected
 * first, so a failed submission, which walks the node's children again, sees every count already updated. */
static void vine_graph_executor_submit_children(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	struct list *ready = list_create();
	struct vine_graph_node *child;
	for (int i = 0; i < node->children.count; i++) {
		child = node->children.items[i];
		if (--child->remaining_parents == 0 && child->state == VINE_GRAPH_NODE_WAITING && !child->open) {
			list_push_tail(ready, child);
		}
	}
	while ((child = list_pop_head(ready))) {
		vine_graph_executor_submit_task(e, child);
	}
	list_delete(ready);
}

/* Under checkpoint-sync, submit the children that waited for a completed node to be anchored: it is anchored now, or
 * it was released or failed, or it cannot be anchored for the reason why, which the user is told once. O(children),
 * once per node. */
static void vine_graph_executor_sync_release(struct vine_graph_executor *e, struct vine_graph_node *node, const char *why)
{
	if (!node->sync_wait) {
		return;
	}
	node->sync_wait = 0;
	set_remove(e->sync_waiting, node);
	if (why && !e->sync_noticed) {
		e->sync_noticed = 1;
		debug(D_NOTICE | D_VINE, "checkpoint-sync: %s, so tasks start before the outputs they read are in the vault, as they do without checkpoint-sync", why);
	}
	vine_graph_executor_submit_children(e, node);
}

/*************************************************************/
/* Release and checkpoints */
/*************************************************************/

/* Return non-zero when the node completed and every output has a readable Manager-local copy, which for a temporary
 * output is its vault entry. The node counts its outputs in the vault, so the check costs O(1). */
static int vine_graph_executor_node_is_anchored(const struct vine_graph_node *node)
{
	return vine_graph_node_completed(node) && node->local_outputs == node->outputs.count;
}

/* Return non-zero for an output that the vault receives over a connection of its own, which bounds how many it
 * anchors per second, rather than over the connection of its Worker. */
static int vine_graph_file_is_large(struct vine_file *file)
{
	return vine_file_size(file) > VINE_GRAPH_VAULT_SMALL_FILE;
}

/* Bring the executor's count of exposed outputs up to date with the state of a node: its outputs are exposed while it
 * is DONE and they are not anchored. Called after every change of that, any number of times, at O(1). */
static void vine_graph_executor_recount(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	int exposed = 0;
	if (node->state == VINE_GRAPH_NODE_DONE) {
		exposed = node->outputs.count - node->local_outputs;
	}
	e->exposed_outputs += exposed - node->exposed;
	node->exposed = exposed;
}

/* Count an output that the vault holds now. */
static void vine_graph_executor_count_local(struct vine_graph_executor *e, struct vine_file *file)
{
	struct vine_graph_mount *mount = vine_graph_find_output(e->graph, file);
	if (mount && !mount->local && vine_graph_vault_contains(e->vault, file)) {
		mount->local = 1;
		mount->node->local_outputs++;
		vine_graph_executor_recount(e, mount->node);
		if (vine_graph_file_is_large(file)) {
			e->window.large_anchor++;
		}
	}
}

/* Stop counting an output whose vault entry is removed, when the executor prunes or undeclares the file. */
static void vine_graph_executor_uncount_local(struct vine_graph_mount *mount)
{
	if (mount->local) {
		mount->local = 0;
		mount->node->local_outputs--;
	}
}

/* Return the checkpoint queue of a file by its size now: large files wait for a receive slot or a copy slot, and small
 * files for one of their own, so neither kind waits behind the other. */
static struct priority_queue *vine_graph_executor_checkpoint_queue(struct vine_graph_executor *e, struct vine_file *file)
{
	return vine_graph_file_is_large(file) ? e->checkpoint_queue : e->checkpoint_small;
}

/* Push a pending file into its checkpoint queue, ordered by producer execution time with the longest first.
 * A fraction below one microsecond breaks ties in queue order without reordering distinct execution times. Each entry
 * holds a reference to its file, so a file withdrawn when its node is removed stays valid until it leaves the queue. */
static void vine_graph_executor_push_checkpoint(struct vine_graph_executor *e, struct vine_graph_node *node, struct vine_file *file)
{
	double priority = (double)node->execution_time_us + 1.0 / (2.0 + (double)e->checkpoint_sequence++);
	priority_queue_push(vine_graph_executor_checkpoint_queue(e, file), vine_file_addref(file), priority);
	debug(D_VINE, "checkpoint queued: %s node %" PRIu64 " runtime_us=%" PRIu64 " priority=%.9f", vine_file_cached_name(file), node->node_id, node->execution_time_us, priority);
}

/* Return non-zero when a node's large outputs are anchored under the current cut: every node while the cut is 0, and
 * otherwise a node on the boundary of its band of cut generations (depth / cut), because a submitted node that reads
 * it lies in a later band, or because nothing reads it yet. Every path in the graph then crosses an anchored node
 * within cut generations, and a lost output recomputes at most its band. A wanted node has a reader outside the
 * graph, the frontend, at a time the graph does not show, so it is on the boundary like a node without readers. Off the boundary, outputs stay
 * exposed until the release rule releases them, which keeps every loss recoverable. */
static int vine_graph_executor_on_cut(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	if (e->cut == 0 || e->checkpoint_sync || node->wanted) {
		return 1;
	}
	int band = node->depth / e->cut;
	int readers = 0;
	for (int i = 0; i < node->children.count; i++) {
		struct vine_graph_node *child = node->children.items[i];
		if (child->state == VINE_GRAPH_NODE_REMOVED) {
			continue;
		}
		if (child->depth / e->cut > band) {
			return 1;
		}
		readers++;
	}
	return readers == 0;
}

/* Queue a temporary output for retrieval into the vault unless it is already queued, in flight, or published, or it is
 * a large output off the current cut, which the node remembers, or checkpoint-outputs is 0. */
static void vine_graph_executor_queue_checkpoint(struct vine_graph_executor *e, struct vine_graph_node *node, struct vine_file *file)
{
	if (!e->checkpoint_outputs || vine_file_type(file) != VINE_TEMP || set_lookup(e->checkpoint_pending, file) || vine_graph_vault_contains(e->vault, file)) {
		return;
	}
	if (vine_graph_find_output(e->graph, file)->unsendable) {
		return;
	}
	if (vine_graph_file_is_large(file) && !vine_graph_executor_on_cut(e, node)) {
		node->off_cut = 1;
		return;
	}
	set_insert(e->checkpoint_pending, file);
	vine_graph_executor_push_checkpoint(e, node, file);
}

/* Queue the outputs of a node that were off the cut when it completed, now that the frontend wants the node. A node
 * is judged against the cut when its task completes. Being wanted later puts it on the boundary, and a wanted node is
 * released only once the frontend lets go of it, so without its checkpoints its outputs would stay exposed, and hold
 * the outputs it read on Workers, for that long. This costs O(1) for a node that had no output off the cut, and O(outputs)
 * once for one that had. */
static void vine_graph_executor_queue_off_cut(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	if (!node->off_cut || node->state != VINE_GRAPH_NODE_DONE) {
		return;
	}
	node->off_cut = 0;
	for (int i = 0; i < node->outputs.count; i++) {
		struct vine_graph_mount *mount = node->outputs.items[i];
		vine_graph_executor_queue_checkpoint(e, node, mount->file);
	}
}

/* Withdraw a released file from checkpointing. A queued file stays in the queue until it reaches the head, which drops
 * it then, so a withdrawal costs no search. The vault ends a receive in progress when
 * the file is removed from it. */
static void vine_graph_executor_forget_checkpoint(struct vine_graph_executor *e, struct vine_file *file)
{
	set_remove(e->held, file);
	set_remove(e->yielded, file);
	if (set_remove(e->checkpoint_pending, file)) {
		debug(D_VINE, "checkpoint withdrawn: %s", vine_file_cached_name(file));
	}
}

/* Readers come first. A reader of a large output fetches it from the Worker that produced it, which at the same time
 * sends the output's checkpoint to the Manager through the same network link, so on a
 * host with a slow link the reader waits for both. A large checkpoint therefore waits while its node has children
 * whose tasks were submitted and have not finished (readers), at most checkpoint-yield seconds, and only once: a file
 * that waited is admitted when it reaches the head of the queue again. A node counts its readers when their tasks are
 * submitted and when they complete, fail, or are removed, so each costs O(parents), and an expired hold costs O(1).
 * Small outputs never wait, because they cost the link little, and neither does
 * an output that the frontend fetches, whose receive does not wait for the checkpoint anyway. The release rule is
 * unchanged: an output whose readers become durable while it waits is released without a checkpoint. */

/* Return the held large files of a node to the checkpoint queue. */
static void vine_graph_executor_unhold(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	for (int i = 0; i < node->outputs.count; i++) {
		struct vine_graph_mount *mount = node->outputs.items[i];
		if (set_remove(e->held, mount->file) && set_lookup(e->checkpoint_pending, mount->file)) {
			vine_graph_executor_push_checkpoint(e, node, mount->file);
		}
	}
}

/* Count a submitted node in the readers of its parents until it finishes. */
static void vine_graph_executor_reader_start(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	if (node->reading || vine_graph_node_completed(node)) {
		return;
	}
	node->reading = 1;
	for (int i = 0; i < node->parents.count; i++) {
		struct vine_graph_node *parent = node->parents.items[i];
		parent->readers++;
	}
}

/* A reader completed, failed, or was removed. A parent whose readers all finished queues its held files again. */
static void vine_graph_executor_reader_done(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	if (!node->reading) {
		return;
	}
	node->reading = 0;
	for (int i = 0; i < node->parents.count; i++) {
		struct vine_graph_node *parent = node->parents.items[i];
		if (--parent->readers == 0) {
			vine_graph_executor_unhold(e, parent);
		}
	}
}

/* Queue the held files whose wait is over again. */
static void vine_graph_executor_expire_holds(struct vine_graph_executor *e)
{
	timestamp_t now = timestamp_get();
	struct vine_graph_hold *hold;
	while ((hold = list_peek_head(e->holds)) && hold->start + e->yield_us <= now) {
		list_pop_head(e->holds);
		struct vine_graph_node *producer = vine_graph_get_producer(e->graph, hold->file);
		if (set_remove(e->held, hold->file) && producer && set_lookup(e->checkpoint_pending, hold->file)) {
			vine_graph_executor_push_checkpoint(e, producer, hold->file);
		}
		vine_file_delete(hold->file);
		free(hold);
	}
}

/* Hold a large file taken from the head of its queue, with the entry's reference, when its node has readers that have
 * not finished and the file did not wait before. Return non-zero when it was held. */
static int vine_graph_executor_hold(struct vine_graph_executor *e, struct vine_file *file)
{
	if (e->yield_us == 0 || e->checkpoint_sync || set_lookup(e->yielded, file) || set_lookup(e->fetch_pending, file)) {
		return 0;
	}
	struct vine_graph_node *producer = vine_graph_get_producer(e->graph, file);
	if (!producer || producer->readers <= 0) {
		return 0;
	}
	struct vine_graph_hold *hold = malloc(sizeof(*hold));
	if (!hold) {
		return 0;
	}
	hold->file = file;
	hold->start = timestamp_get();
	list_push_tail(e->holds, hold);
	set_insert(e->held, file);
	set_insert(e->yielded, file);
	debug(D_VINE, "checkpoint waits for readers: %s node %" PRIu64 " readers=%d", vine_file_cached_name(file), producer->node_id, producer->readers);
	return 1;
}

/* Return the narrowest band of the adaptive cut that holds at least generations: a power of two from 2 to
 * VINE_GRAPH_CUT_MAX. */
static int vine_graph_cut_band(double generations)
{
	int cut = 2;
	while (cut < VINE_GRAPH_CUT_MAX && cut < generations) {
		cut *= 2;
	}
	return cut;
}

/* Change the cut at the end of a measurement window. Large outputs always waiting in the queue through two windows,
 * while they complete faster than the vault anchors them, start a cut with the narrowest band wider than that ratio,
 * which the vault can keep up with when few nodes are unread. A cut under which they still wait doubles, up to
 * VINE_GRAPH_CUT_MAX, and a cut under which the vault keeps up ends once the outputs would no longer outpace it, or
 * halves after half a minute, which probes a capacity that the cut keeps from being measured, and ends below 2.
 * Every band of the adaptive cut is a power of two: 2, 4, 8, 16, or 32 generations. The boundaries of a wider band
 * are then boundaries of every narrower one, so bands nest: a node judged under any cut of a run is on the boundary
 * whenever a reader lies in a later band of the widest cut of the run, and a lost output recomputes at most a band of
 * the widest cut, whatever cuts were in force as its ancestors completed. A cut fixed by checkpoint-cut is used as
 * given. */
static void vine_graph_executor_adapt_cut(struct vine_graph_executor *e, int saturated)
{
	if (e->cut_setting >= 0 || e->checkpoint_sync) {
		return;
	}
	if (saturated) {
		e->overloaded_windows++;
		e->underloaded_windows = 0;
	} else {
		e->underloaded_windows++;
		e->overloaded_windows = 0;
	}
	struct vine_graph_durability *d = &e->durability;
	double rho = d->large_capacity > 0 ? d->large_rate / d->large_capacity : (d->large_rate > 0 ? INFINITY : 0);
	int cut = e->cut;
	if (cut == 0 && e->overloaded_windows >= 2 && rho > 1.1) {
		cut = vine_graph_cut_band(ceil(rho) + 1);
	} else if (cut > 0 && e->overloaded_windows >= 2) {
		cut = MIN(2 * cut, VINE_GRAPH_CUT_MAX);
	} else if (cut > 0 && e->underloaded_windows >= 2 && rho < 0.8) {
		cut = 0;
	} else if (cut > 0 && e->underloaded_windows >= 6) {
		/* A power of two halves exactly, so the bands stay nested. */
		cut = cut >= 4 ? cut / 2 : 0;
	}
	if (cut == e->cut) {
		return;
	}
	e->overloaded_windows = 0;
	e->underloaded_windows = 0;
	debug(D_VINE, "checkpoint cut %d -> %d: large outputs %.1f/s, vault capacity %.1f/s", e->cut, cut, d->large_rate, d->large_capacity);
	if (cut > 0 && !e->cut_noticed) {
		e->cut_noticed = 1;
		debug(D_NOTICE | D_VINE, "large outputs complete faster than the vault anchors them (%.1f/s against %.1f/s), so only the outputs on the boundaries of bands of %d generations are anchored, and a lost output recomputes at most its band", d->large_rate, d->large_capacity, cut);
	}
	e->cut = cut;
}

/* Integrate the exposed outputs over time, and close the measurement window when it is over: the rates of completed
 * and anchored outputs, the lag by Little's law, and the vault's capacity for large outputs, measured while some of
 * them always waited for it, and otherwise at least what it anchored. */
static void vine_graph_executor_measure(struct vine_graph_executor *e)
{
	struct vine_graph_window *w = &e->window;
	timestamp_t now = timestamp_get();
	w->exposure_area += (double)e->exposed_outputs * (double)(now - w->sampled) / 1e6;
	w->sampled = now;
	if (now - w->start < VINE_GRAPH_WINDOW_SECONDS * 1000000ULL) {
		return;
	}
	double seconds = (double)(now - w->start) / 1e6;
	struct vine_graph_durability *d = &e->durability;
	d->output_rate = w->outputs / seconds;
	d->large_rate = w->large / seconds;
	d->lag = d->output_rate > 0 ? w->exposure_area / seconds / d->output_rate : 0;
	double anchored = w->large_anchor / seconds;
	int saturated = !w->drained;
	if (saturated) {
		d->large_capacity = d->large_capacity > 0 ? (d->large_capacity + anchored) / 2 : anchored;
	} else {
		d->large_capacity = MAX(d->large_capacity, anchored);
	}
	vine_graph_executor_adapt_cut(e, saturated);
	memset(w, 0, sizeof(*w));
	w->start = w->sampled = now;
}

/* Return non-zero when a lost output of this node would never need the node's parents: the node failed and will never
 * read them, or it completed, is not running again, and its outputs are either released or anchored in the
 * vault. A node that runs again reads the parents' outputs, so it holds its parents until it completed again. */
static int vine_graph_executor_node_is_durable(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	if (node->state == VINE_GRAPH_NODE_DONE) {
		/* Under release-rule done, a reader that completed is settled whether or not its outputs are safe. */
		return e->release_done || vine_graph_executor_node_is_anchored(node);
	}
	return node->state == VINE_GRAPH_NODE_RELEASED || node->state == VINE_GRAPH_NODE_REMOVED || vine_graph_node_failed(node);
}

/* Return non-zero when every submitted child of the node is durable. A child that became durable usually stays so, so
 * the check resumes at the first child that was not durable the last time, and each event costs O(1) until that child
 * changes, instead of a pass over every child. Once the position passes the last child, a full pass confirms the
 * result, because a restore can make an earlier child non-durable again, and moves the position to such a child. */
static int vine_graph_executor_children_durable(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	while (node->durable_children < node->children.count) {
		if (!vine_graph_executor_node_is_durable(e, node->children.items[node->durable_children])) {
			return 0;
		}
		node->durable_children++;
	}
	for (int i = 0; i < node->children.count; i++) {
		if (!vine_graph_executor_node_is_durable(e, node->children.items[i])) {
			node->durable_children = i;
			return 0;
		}
	}
	return 1;
}

/* Prune the node's temporary outputs once every submitted child is durable, unless the frontend still holds the node and
 * may ask for them: it wants them, or no node read them yet. A lost output then needs at most its parent, never a chain
 * of released ancestors. A consumer submitted after the release makes the node run again. Pruning wins over
 * checkpointing. While the vault is full, children cannot become durable, so their parents stay on Workers until
 * downstream nodes complete or the vault has room again. Return non-zero when the node was released. */
static int vine_graph_executor_try_release(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	/* A node that runs again is judged when it ends. */
	if (node->state != VINE_GRAPH_NODE_DONE) {
		return 0;
	}
	if (!e->release_outputs || (!node->let_go && (node->wanted || !node->has_reader))) {
		return 0;
	}
	if (!vine_graph_executor_children_durable(e, node)) {
		return 0;
	}
	if (e->release_holds > 0) {
		/* The frontend is submitting nodes, and one of them may read this node, so it is judged again afterwards. */
		if (!node->release_waits) {
			node->release_waits = 1;
			vine_graph_id_queue_push(&e->release_waiting, node->node_id);
		}
		return 0;
	}
	node->durable_children = 0;
	for (int i = 0; i < node->outputs.count; i++) {
		struct vine_graph_mount *mount = node->outputs.items[i];
		vine_graph_executor_forget_checkpoint(e, mount->file);
		set_remove(e->fetch_pending, mount->file);
		vine_graph_executor_remove_copy(e, mount->file);
		vine_graph_executor_uncount_local(mount);
		vine_prune_file(e->manager, mount->file);
	}
	vine_graph_executor_set_state(e, node, VINE_GRAPH_NODE_RELEASED);
	/* Its children all failed or were removed, so none starts, and a reader linked later makes it run again. */
	vine_graph_executor_sync_release(e, node, NULL);
	vine_graph_executor_recount(e, node);
	if (node->let_go) {
		vine_graph_id_queue_push(&e->removable, node->node_id);
	}
	debug(D_VINE, "released node %" PRIu64, node->node_id);
	return 1;
}

/* After a node becomes durable or releasable, release it and walk upstream while ancestors become releasable. With
 * release_self unset, the node itself is kept and only its ancestors are considered. */
static void vine_graph_executor_release_from(struct vine_graph_executor *e, struct vine_graph_node *start, int release_self)
{
	if (release_self) {
		vine_graph_executor_try_release(e, start);
	}
	/* A parent is released only once every child is durable, so a node that is not durable releases none of them. A
	 * completed node usually is not durable yet, until its checkpoint anchors it or it is released, and every node
	 * that completes would otherwise try each of its parents, which costs a check per edge. */
	if (!vine_graph_executor_node_is_durable(e, start)) {
		return;
	}
	/* A node without parents, such as every call that reads no result, releases nothing upstream, so it allocates no
	 * worklist: letting go of each of them would otherwise pay for one. */
	if (start->parents.count == 0) {
		return;
	}
	struct list *worklist = list_create();
	for (int i = 0; i < start->parents.count; i++) {
		list_push_tail(worklist, start->parents.items[i]);
	}
	struct vine_graph_node *node;
	while ((node = list_pop_head(worklist))) {
		if (vine_graph_executor_try_release(e, node)) {
			for (int i = 0; i < node->parents.count; i++) {
				list_push_tail(worklist, node->parents.items[i]);
			}
		}
	}
	list_delete(worklist);
}

/* Return the node and the position of an output in one number, with which reports name it. */
static uint64_t vine_graph_output_key(const struct vine_graph_mount *mount)
{
	return mount->node->node_id << 16 | (uint64_t)mount->index;
}

/* Return the output with a key, or NULL when its node was removed. */
static struct vine_graph_mount *vine_graph_executor_find_key(struct vine_graph_executor *e, uint64_t key)
{
	struct vine_graph_node *node = vine_graph_executor_get_node(e, key >> 16);
	int index = key & 0xffff;
	return node && index < node->outputs.count ? node->outputs.items[index] : NULL;
}

/* Report a requested node output that became readable at the Manager, so the frontend learns its path without asking. */
static void vine_graph_executor_report_fetched(struct vine_graph_executor *e, struct vine_file *file)
{
	struct vine_graph_mount *mount = vine_graph_find_output(e->graph, file);
	if (mount) {
		list_push_tail(e->fetched, (void *)(uintptr_t)vine_graph_output_key(mount));
	}
}

/* Queue a pending fetch to be tried in the next round, when its file may have become receivable, in the list of its
 * size: a small file needs another slot, so it must not wait behind large files that find no
 * receive slot. The entry holds a reference to its file. */
static void vine_graph_executor_fetch_ready(struct vine_graph_executor *e, struct vine_file *file)
{
	if (set_lookup(e->fetch_pending, file)) {
		list_push_tail(vine_graph_file_is_large(file) ? e->fetch_ready : e->fetch_small, vine_file_addref(file));
	}
}

/* Tell the user once that the vault is full, so intermediate data stays on Workers longer. */
static void vine_graph_executor_note_vault_full(struct vine_graph_executor *e)
{
	if (!e->vault_full_noticed) {
		e->vault_full_noticed = 1;
		debug(D_NOTICE | D_VINE, "the vault is full, so outputs wait on Workers until the vault has room or the nodes that read them are released, and Worker disk use grows meanwhile; raise the setting vault-disk-limit to keep it near the live frontier");
	}
}

/* Admit files from one checkpoint queue in priority order until the Manager refuses, and return zero when the vault is
 * full or checkpoint-rate-limit lets no checkpoint start now, either of which holds for both queues. BUSY means no
 * free slot for the file's kind of receive, and a file without a ready source cannot be received now. Such a file is
 * set aside for this round so it does not block lower-priority files, which may have a source, and admission stops
 * after SKIP_LIMIT of them. A file set aside returns to the queue of its size now. */
static int vine_graph_executor_admit_checkpoints(struct vine_graph_executor *e, struct priority_queue *queue)
{
	enum { SKIP_LIMIT = 16 };
	struct vine_file *skipped[SKIP_LIMIT];
	double skipped_priority[SKIP_LIMIT];
	int skips = 0;
	int room = 1;
	struct vine_file *file;
	while (skips < SKIP_LIMIT && (file = priority_queue_peek_top(queue))) {
		double priority = priority_queue_get_top_priority(queue);
		if (!set_lookup(e->checkpoint_pending, file)) {
			/* Withdrawn. */
			vine_file_delete(priority_queue_pop(queue));
			continue;
		}
		if (queue == e->checkpoint_queue && vine_graph_executor_hold(e, file)) {
			/* The hold keeps the entry's reference. */
			priority_queue_pop(queue);
			continue;
		}
		if (!vine_graph_executor_rate_allows(e)) {
			room = 0;
			break;
		}
		vine_graph_vault_answer_t result = vine_graph_executor_start_checkpoint(e, file);
		if (result == VINE_GRAPH_VAULT_FULL) {
			vine_graph_executor_note_vault_full(e);
			/* A full vault anchors nothing until outputs are released, which needs their readers to run, so every
			 * node that waits lets its children start. Each node is collected once, before any child is submitted. */
			struct list *waiting = list_create();
			struct vine_graph_node *node;
			int iteration;
			SET_ITERATE(e->sync_waiting, iteration, node)
			{
				list_push_tail(waiting, node);
			}
			while ((node = list_pop_head(waiting))) {
				vine_graph_executor_sync_release(e, node, "the vault is full");
			}
			list_delete(waiting);
			room = 0;
			break;
		}
		priority_queue_pop(queue);
		if (result == VINE_GRAPH_VAULT_BUSY || (result == VINE_GRAPH_VAULT_NO_SOURCE && vine_temp_exists_somewhere(e->manager, file))) {
			/* The skipped entry keeps its reference and returns to a queue below. */
			skipped[skips] = file;
			skipped_priority[skips] = priority;
			skips++;
			continue;
		}
		if (result == VINE_GRAPH_VAULT_NO_SOURCE) {
			/* It exists nowhere, and is queued again once its node restored it. A reader that needs it starts that,
			 * but under checkpoint-sync the readers wait for the checkpoint, so it starts here. */
			set_remove(e->checkpoint_pending, file);
			struct vine_graph_node *producer = vine_graph_get_producer(e->graph, file);
			if (producer && producer->sync_wait && producer->state != VINE_GRAPH_NODE_RERUNNING) {
				vine_graph_executor_start_restore(e, producer, file, 0);
				vine_graph_executor_submit_task(e, producer);
			}
		}
		set_remove(e->yielded, file);
		vine_file_delete(file);
	}
	for (int i = 0; i < skips; i++) {
		priority_queue_push(vine_graph_executor_checkpoint_queue(e, skipped[i]), skipped[i], skipped_priority[i]);
	}
	return room;
}

/* Settle the requests that the vault ended. A copy serves both a checkpoint and a fetch. */
static void vine_graph_executor_process_vault(struct vine_graph_executor *e)
{
	struct vine_file *file;
	vine_graph_vault_result_t result;
	while ((file = vine_graph_vault_next(e->vault, &result))) {
		struct vine_graph_mount *mount = vine_graph_find_output(e->graph, file);
		struct vine_graph_node *producer = mount->node;
		if (result == VINE_GRAPH_VAULT_FAILED) {
			/* A source that just disconnected would fail again until the Manager notices. */
			if (list_size(e->checkpoint_failed) == 0) {
				e->checkpoint_retry_time = timestamp_get() + VINE_GRAPH_VAULT_RETRY_TIME;
			}
			list_push_tail(e->checkpoint_failed, vine_file_addref(file));
			continue;
		}
		set_remove(e->held, file);
		set_remove(e->yielded, file);
		int checkpoint = set_remove(e->checkpoint_pending, file);
		if (result == VINE_GRAPH_VAULT_STORED) {
			vine_graph_executor_count_local(e, file);
			if (set_remove(e->fetch_pending, file)) {
				vine_graph_executor_report_fetched(e, file);
			}
			if (checkpoint) {
				/* A copy anchors its node, which may let its ancestors be released. */
				vine_graph_executor_release_from(e, producer, 0);
			}
			if (vine_graph_executor_node_is_anchored(producer)) {
				vine_graph_executor_sync_release(e, producer, NULL);
			}
		} else {
			mount->unsendable = 1;
			if (checkpoint && !e->unsendable_noticed) {
				e->unsendable_noticed = 1;
				debug(D_NOTICE | D_VINE, "the vault cannot take the output %s of a task, which is a directory, or its Worker cannot reach port %d of the Manager, so such outputs stay on Workers and are computed again if they are lost", mount->task_path, vine_graph_vault_port(e->vault));
			}
			vine_graph_executor_fetch_ready(e, file);
			vine_graph_executor_sync_release(e, producer, "the vault cannot take an output");
		}
	}
}

/* Admit queued files from each queue in priority order until the vault refuses. Failed files return to the queue once
 * their retry time passed. FULL means no vault space and stops admission. Large and small files wait in queues of
 * their own, because they wait for different slots: a small output whose producer ran briefly would otherwise wait
 * behind every large output that finds no receive slot. */
static void vine_graph_executor_process_checkpoints(struct vine_graph_executor *e)
{
	struct vine_file *file;
	while (timestamp_get() >= e->checkpoint_retry_time && (file = list_pop_head(e->checkpoint_failed))) {
		vine_graph_executor_fetch_ready(e, file);
		if (set_lookup(e->checkpoint_pending, file)) {
			vine_graph_executor_push_checkpoint(e, vine_graph_get_producer(e->graph, file), file);
		}
		vine_file_delete(file);
	}

	vine_graph_executor_expire_holds(e);
	/* Small files first, because a refusal of either kind says nothing about the other's slots, and the vault takes small
	 * files from memory. A full vault refuses a large file when it refuses a small one, and so does the rate limit. */
	if (vine_graph_executor_admit_checkpoints(e, e->checkpoint_small)) {
		vine_graph_executor_admit_checkpoints(e, e->checkpoint_queue);
	}
	/* A round that leaves no large output waiting shows that the vault keeps up. Entries of withdrawn files count until
	 * they reach the head. */
	if (priority_queue_size(e->checkpoint_queue) == 0) {
		e->window.drained = 1;
	}
}

/*************************************************************/
/* Failures */
/*************************************************************/

/* Cancel a task that is still active in the Manager. The Manager returns it later, and the executor ignores it. */
static void vine_graph_executor_cancel_task(struct vine_graph_executor *e, int task_id)
{
	if (task_id > 0 && itable_lookup(e->manager->tasks, (uint64_t)task_id)) {
		vine_cancel_by_task_id(e->manager, task_id);
	}
}

/* Return non-zero when an output of producer exists nowhere the Manager can give it to a task: neither in the vault
 * nor on a Worker. Files of a producer that never completed are not results, whatever its attempts left. An output
 * whose producer runs again is pending, so its copies no longer count until the task succeeds. */
static int vine_graph_executor_output_lost(struct vine_graph_executor *e, struct vine_graph_node *producer, struct vine_file *file)
{
	return !vine_graph_node_completed(producer) || !vine_temp_exists_somewhere(e->manager, file);
}

/* Return a failed parent of a node that wrote an input of the node that exists nowhere, or NULL. Inputs are searched
 * only when some parent failed. */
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
		/* An ordering mount counts until the node completes. A restore of its outputs does not need it. */
		if (mount->after && vine_graph_node_completed(node)) {
			continue;
		}
		parent = vine_graph_get_producer(e->graph, mount->file);
		if (parent && vine_graph_node_failed(parent) && vine_graph_executor_output_lost(e, parent, mount->file)) {
			return parent;
		}
	}
	return NULL;
}

/* Return non-zero when a node reads an output of parent that exists nowhere. */
static int vine_graph_executor_reads_lost_output(struct vine_graph_executor *e, struct vine_graph_node *node, struct vine_graph_node *parent)
{
	for (int i = 0; i < node->inputs.count; i++) {
		struct vine_graph_mount *mount = node->inputs.items[i];
		if (mount->after && vine_graph_node_completed(node)) {
			continue;
		}
		if (vine_graph_get_producer(e->graph, mount->file) == parent && vine_graph_executor_output_lost(e, parent, mount->file)) {
			return 1;
		}
	}
	return 0;
}

/* Mark a node failed because of the node source_id, cancel its active task, and report it, again if it had completed. */
static void vine_graph_executor_mark_failed(struct vine_graph_executor *e, struct vine_graph_node *node, uint64_t source_id)
{
	vine_graph_executor_set_state(e, node, vine_graph_node_completed(node) ? VINE_GRAPH_NODE_LOST : VINE_GRAPH_NODE_FAILED);
	node->failure_source_id = source_id;
	vine_graph_executor_reader_done(e, node);
	vine_graph_executor_cancel_task(e, node->task_id);
	for (int i = 0; i < node->outputs.count; i++) {
		struct vine_graph_mount *mount = node->outputs.items[i];
		vine_graph_executor_fetch_ready(e, mount->file);
	}
	vine_graph_executor_report(e->finished, node);
	if (node->let_go) {
		vine_graph_id_queue_push(&e->removable, node->node_id);
	}
	vine_graph_executor_recount(e, node);
	/* A failed node is never anchored. Its children start, or fail when they read an output that exists nowhere. */
	vine_graph_executor_sync_release(e, node, NULL);
}

/* Fail each dependent of a failed node that needs one of its outputs that exists nowhere, with the same failure
 * source, and continue from each dependent that fails. An unfinished node needs its inputs, and so does a completed
 * node that restores its outputs. Other completed nodes keep their outputs. Failed nodes no longer hold back the
 * release of their parents. */
static void vine_graph_executor_fail_dependents(struct vine_graph_executor *e, struct vine_graph_node *start)
{
	struct list *failed = list_create();
	struct list *worklist = list_create();
	list_push_tail(worklist, start);
	struct vine_graph_node *current;
	while ((current = list_pop_head(worklist))) {
		/* A child that reads only outputs that still exist continues. Its inputs are searched only when some
		 * outputs of the failed node exist and others do not. */
		int lost = 0;
		for (int i = 0; i < current->outputs.count; i++) {
			struct vine_graph_mount *mount = current->outputs.items[i];
			lost += vine_graph_executor_output_lost(e, current, mount->file);
		}
		if (lost == 0) {
			continue;
		}
		int all_lost = lost == current->outputs.count;
		for (int i = 0; i < current->children.count; i++) {
			struct vine_graph_node *child = current->children.items[i];
			int unfinished = child->state == VINE_GRAPH_NODE_WAITING || child->state == VINE_GRAPH_NODE_RUNNING;
			if (!unfinished && child->state != VINE_GRAPH_NODE_RERUNNING) {
				continue;
			}
			/* A completed child that restores its outputs needs only the mounts its task reads. */
			if ((all_lost && unfinished) || vine_graph_executor_reads_lost_output(e, child, current)) {
				vine_graph_executor_mark_failed(e, child, current->failure_source_id);
				list_push_tail(failed, child);
				list_push_tail(worklist, child);
			}
		}
	}
	while ((current = list_pop_head(failed))) {
		vine_graph_executor_release_from(e, current, 0);
	}
	list_delete(worklist);
	list_delete(failed);
}

/* Fail a node because of the node source_id, whose own failure explains it, and the dependents that need its lost
 * outputs. failure and error are set only when node is the source. */
static void vine_graph_executor_fail_node(struct vine_graph_executor *e, struct vine_graph_node *node, uint64_t source_id, vine_graph_failure_t failure, char *error)
{
	if (vine_graph_node_failed(node)) {
		free(error);
		return;
	}
	if (node->node_id == source_id) {
		node->error = error;
		node->failure = failure;
		size_t length = error ? strlen(error) : 0;
		if (length > VINE_GRAPH_ERROR_LOGGED) {
			debug(D_VINE, "node %" PRIu64 " failed: %.*s... (%zu bytes)", node->node_id, VINE_GRAPH_ERROR_LOGGED, error, length);
		} else {
			debug(D_VINE, "node %" PRIu64 " failed: %s", node->node_id, error ? error : "");
		}
	}
	vine_graph_executor_mark_failed(e, node, source_id);
	vine_graph_executor_fail_dependents(e, node);
	vine_graph_executor_release_from(e, node, 0);
}

/* Return the first Manager-local input of a node whose source is no longer readable, or NULL. Edata and user input files are VINE_FILEs that cannot be recomputed. */
static struct vine_file *vine_graph_executor_find_lost_input(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	for (int i = 0; i < node->inputs.count; i++) {
		struct vine_graph_mount *mount = node->inputs.items[i];
		if (vine_file_type(mount->file) != VINE_FILE) {
			continue;
		}
		if (access(vine_file_source(mount->file), R_OK) != 0) {
			return mount->file;
		}
	}
	return NULL;
}

/* Return non-zero when a task of the node reads an output of another node that exists nowhere. */
static int vine_graph_executor_input_exists_nowhere(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	for (int i = 0; i < node->inputs.count; i++) {
		struct vine_graph_mount *mount = node->inputs.items[i];
		if (!mount->after && vine_file_type(mount->file) == VINE_TEMP && !vine_temp_exists_somewhere(e->manager, mount->file)) {
			return 1;
		}
	}
	return 0;
}

/* Return the first remote input of a node whose origin failed, which made the Manager return its task as
 * INPUT_MISSING, or NULL. */
static struct vine_file *vine_graph_executor_find_dead_url(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	for (int i = 0; i < node->inputs.count; i++) {
		struct vine_graph_mount *mount = node->inputs.items[i];
		vine_file_type_t type = vine_file_type(mount->file);
		if ((type == VINE_URL || type == VINE_MINI_TASK) && mount->file->origin_failures > 0) {
			return mount->file;
		}
	}
	return NULL;
}

/* Return non-zero when the node function or command ran and exited with an error, such as an exception. Its outputs are then
 * missing only because of that error, and its standard output may be longer than the Manager keeps. */
static int vine_graph_task_function_failed(struct vine_task *task)
{
	vine_result_t result = vine_task_get_result(task);
	return vine_task_get_exit_code(task) > 0 && (result == VINE_RESULT_SUCCESS || result == VINE_RESULT_OUTPUT_MISSING || result == VINE_RESULT_STDOUT_MISSING);
}

/* Return the sandbox path of an output that the node's last task, which succeeded, left uncreated, or NULL. A Worker
 * reports a missing temporary output only by invalidating its cache entry, so the task itself still succeeds. Each
 * new task of the node resets its outputs to pending, and the Manager processes the Worker's cache updates before
 * returning the task. */
static const char *vine_graph_node_output_missing(const struct vine_graph_node *node)
{
	for (int i = 0; i < node->outputs.count; i++) {
		struct vine_graph_mount *mount = node->outputs.items[i];
		if (mount->file->original_producer_task_id == node->task_id && mount->file->state != VINE_FILE_STATE_AVAILABLE) {
			return mount->task_path;
		}
	}
	return NULL;
}

/* Return the name of a kind of failure of a node's own task, as its history and the frontend name it. */
static const char *vine_graph_failure_name(vine_graph_failure_t failure, int command)
{
	switch (failure) {
	case VINE_GRAPH_FAILURE_FUNCTION:
		return command ? "command" : "function";
	case VINE_GRAPH_FAILURE_SIGNAL:
		return "signal";
	case VINE_GRAPH_FAILURE_RESOURCES:
		return "resources";
	case VINE_GRAPH_FAILURE_TIMEOUT:
		return "timeout";
	case VINE_GRAPH_FAILURE_EXPAND:
		return "expand";
	default:
		return "failure";
	}
}

/* Handle a failure of a node's own task, of a kind its profile may retry. A failure that retry covers, while the node
 * has retries left, submits a new task of the node and is remembered. Any other fails the node, with the kinds of the
 * earlier failures in front of error when there were any. */
static void vine_graph_executor_fail_own(struct vine_graph_executor *e, struct vine_graph_node *node, vine_graph_failure_t failure, char *error, int retryable)
{
	const struct vine_graph_profile *profile = &e->profiles[node->profile];
	struct vine_graph_attempts *attempts = itable_lookup(e->attempts, node->node_id);
	int earlier = attempts ? attempts->own_failures : 0;
	const char *name = vine_graph_failure_name(failure, vine_graph_get_command(e->graph, node) && !node->standalone);
	if (retryable && earlier < profile->retries) {
		if (!attempts) {
			attempts = calloc(1, sizeof(*attempts));
			if (!attempts) {
				vine_graph_executor_fail_node(e, node, node->node_id, failure, error);
				return;
			}
			itable_insert(e->attempts, node->node_id, attempts);
		}
		char *history = attempts->history ? string_format("%s, %s", attempts->history, name) : xxstrdup(name);
		free(attempts->history);
		attempts->history = history;
		attempts->own_failures++;
		debug(D_VINE, "node %" PRIu64 " failed (%s), retry %d of %d", node->node_id, name, attempts->own_failures, profile->retries);
		free(error);
		vine_graph_executor_submit_task(e, node);
		return;
	}
	if (attempts && attempts->history) {
		char *full = string_format("it failed %d times: %s, %s; the last time %s", earlier + 1, attempts->history, name, error ? error : "");
		free(error);
		error = full;
	}
	vine_graph_executor_fail_node(e, node, node->node_id, failure, error);
}

/* Handle a failed attempt with its result. A failure of the task itself (a function that raised, a command that
 * exited with an error, a time limit that passed, a use of more than requested) is retried as its profile says, and
 * otherwise fails the node with its dependents, and so do a lost Manager-local input and too many other failures.
 * Other failures are infrastructure failures, after which the executor submits a new task. A task that came back
 * because an output it reads was lost did not fail, and its new task waits for that output. missing_output names an
 * output that the task did not create, or is NULL. */
static void vine_graph_executor_handle_failure(struct vine_graph_executor *e, struct vine_graph_node *node, struct vine_task *task, vine_result_t result, const char *missing_output)
{
	const struct vine_graph_profile *profile = &e->profiles[node->profile];
	if (result == VINE_RESULT_MAX_WALL_TIME) {
		vine_graph_executor_fail_own(e, node, VINE_GRAPH_FAILURE_TIMEOUT, string_format("it ran longer than its time limit of %" PRId64 " s", profile->time_limit), profile->retry & VINE_GRAPH_RETRY_TIMEOUT);
		return;
	}
	if (vine_graph_task_function_failed(task)) {
		const char *output = vine_task_get_stdout(task);
		output = output ? output : "";
		int status = vine_task_get_exit_code(task);
		int retry_resources = profile->retry & VINE_GRAPH_RETRY_RESOURCES;
		if (node->standalone) {
			/* A function that runs as a standard task reports the exit status of the shell that started its
			 * runner, so a signal reads as 128 + N, the status a shell gives a child that a signal killed. */
			if (status > 128 && profile->memory > 0) {
				vine_graph_executor_fail_own(e, node, VINE_GRAPH_FAILURE_RESOURCES, string_format("it used more than it requested (memory %" PRId64 " MB): its function was killed by signal %d (%s):\n%s", profile->memory, status - 128, strsignal(status - 128), output), retry_resources);
			} else if (status > 128) {
				vine_graph_executor_fail_own(e, node, VINE_GRAPH_FAILURE_SIGNAL, string_format("its function was killed by signal %d (%s):\n%s", status - 128, strsignal(status - 128), output), 0);
			} else {
				vine_graph_executor_fail_own(e, node, VINE_GRAPH_FAILURE_FUNCTION, string_format("its function failed:\n%s", output), status == VINE_GRAPH_RETRY_STATUS);
			}
			return;
		}
		if (vine_graph_get_command(e->graph, node)) {
			/* A command reports its exit status, and its standard output, which keeps only its standard error,
			 * since the command line sends its standard output to its result file. A command that requested
			 * memory and exited with the status of a shell whose child was killed by SIGKILL, as the kernel's
			 * out-of-memory killer does, used more memory than it requested. */
			node->exit_code = status;
			if (status == 128 + SIGKILL && profile->memory > 0) {
				vine_graph_executor_fail_own(e, node, VINE_GRAPH_FAILURE_RESOURCES, string_format("it used more than it requested (memory %" PRId64 " MB): its command exited with status %d:\n%s", profile->memory, status, output), retry_resources);
				return;
			}
			vine_graph_executor_fail_own(e, node, VINE_GRAPH_FAILURE_FUNCTION, string_format("its command exited with status %d:\n%s", status, output), profile->retry & VINE_GRAPH_RETRY_COMMAND);
			return;
		}
		/* A function call reports the status that waitpid() returned for its process. */
		if (WIFSIGNALED(status)) {
			vine_graph_executor_fail_own(e, node, VINE_GRAPH_FAILURE_SIGNAL, string_format("its function was killed by signal %d (%s):\n%s", WTERMSIG(status), strsignal(WTERMSIG(status)), output), 0);
		} else {
			vine_graph_executor_fail_own(e, node, VINE_GRAPH_FAILURE_FUNCTION, string_format("its function failed:\n%s", output), WIFEXITED(status) && WEXITSTATUS(status) == VINE_GRAPH_RETRY_STATUS);
		}
		return;
	}
	if (result == VINE_RESULT_RESOURCE_EXHAUSTION || result == VINE_RESULT_SANDBOX_EXHAUSTION) {
		/* Running it again would use as much again, unless the frontend asked for it. */
		if (profile->memory > 0) {
			vine_graph_executor_fail_own(e, node, VINE_GRAPH_FAILURE_RESOURCES, string_format("it used more than it requested (memory %" PRId64 " MB): %s", profile->memory, vine_result_string(result)), profile->retry & VINE_GRAPH_RETRY_RESOURCES);
		} else {
			vine_graph_executor_fail_own(e, node, VINE_GRAPH_FAILURE_RESOURCES, string_format("it used more than it requested: %s", vine_result_string(result)), profile->retry & VINE_GRAPH_RETRY_RESOURCES);
		}
		return;
	}
	if (result == VINE_RESULT_MAX_RETRIES) {
		vine_graph_executor_fail_node(e, node, node->node_id, VINE_GRAPH_FAILURE_WORKERS, string_format("%d workers disconnected while running it; a task that exceeds the memory of its worker or crashes it makes the worker exit", profile->retries + 1));
		return;
	}
	struct vine_file *lost = result == VINE_RESULT_INPUT_MISSING ? vine_graph_executor_find_lost_input(e, node) : NULL;
	if (lost) {
		/* A frontend may declare a link of its own to the caller's file, whose path is what the caller knows. */
		char target[PATH_MAX];
		ssize_t length = readlink(vine_file_source(lost), target, sizeof(target) - 1);
		if (length > 0) {
			target[length] = 0;
			vine_graph_executor_fail_node(e, node, node->node_id, VINE_GRAPH_FAILURE_INPUT, string_format("its input %s is missing or unreadable at the Manager", target));
		} else {
			vine_graph_executor_fail_node(e, node, node->node_id, VINE_GRAPH_FAILURE_INPUT, string_format("its input %s is missing or unreadable at the Manager", vine_file_source(lost)));
		}
		return;
	}
	struct vine_file *dead = result == VINE_RESULT_INPUT_MISSING ? vine_graph_executor_find_dead_url(e, node) : NULL;
	if (dead) {
		vine_graph_executor_fail_node(e, node, node->node_id, VINE_GRAPH_FAILURE_INPUT, string_format("its input %s could not be fetched from its origin", vine_file_source(dead)));
		return;
	}
	if (result == VINE_RESULT_INPUT_MISSING && vine_graph_executor_input_exists_nowhere(e, node)) {
		vine_graph_executor_submit_task(e, node);
		return;
	}
	if (++node->failures > e->max_retries) {
		if (missing_output) {
			vine_graph_executor_fail_node(e, node, node->node_id, VINE_GRAPH_FAILURE_RETRIES, string_format("it failed %d times; last result: %s: the task did not create its output %s", node->failures, vine_result_string(result), missing_output));
		} else {
			vine_graph_executor_fail_node(e, node, node->node_id, VINE_GRAPH_FAILURE_RETRIES, string_format("it failed %d times; last result: %s", node->failures, vine_result_string(result)));
		}
		return;
	}
	debug(D_VINE, "node %" PRIu64 " task %d failed (%s), failure %d of at most %d", node->node_id, vine_task_get_id(task), vine_result_string(result), node->failures, e->max_retries);
	vine_graph_executor_submit_task(e, node);
}

/* Handle a successful attempt. Every temporary output is queued for the vault. A task that restores the outputs of a
 * completed node changes nothing else. The node's first successful task completes the node, releases what it no longer
 * needs, and submits the children it unblocks. */
static void vine_graph_executor_handle_success(struct vine_graph_executor *e, struct vine_graph_node *node, struct vine_task *task, int restores)
{
	node->execution_time_us = (uint64_t)vine_task_get_metric(task, "time_workers_execute_last");
	node->task = NULL;
	vine_graph_executor_set_state(e, node, VINE_GRAPH_NODE_DONE);
	if (restores) {
		/* A released node that runs again was asked for after its release, by a fetch or by a consumer submitted
		 * later, or it is an ancestor that such a request needed. Requests of this kind tend to come again for its
		 * neighbours, which would recompute the same ancestors each time, so the node is wanted from now on. It is so
		 * before the release walk below, in which its consumers may already release it. A node that runs again only to
		 * restore a node whose output a loss destroyed was not asked for again, so it follows the release rule: the
		 * completion of the node it was restored for releases it again. */
		node->wanted = node->wanted || node->asked;
	}
	vine_graph_executor_recount(e, node);
	/* Each completion judges the node against the cut in force now. */
	node->off_cut = 0;
	for (int i = 0; i < node->outputs.count; i++) {
		struct vine_graph_mount *mount = node->outputs.items[i];
		e->window.outputs++;
		e->window.large += vine_graph_file_is_large(mount->file);
		vine_graph_executor_queue_checkpoint(e, node, mount->file);
		vine_graph_executor_fetch_ready(e, mount->file);
	}

	if (restores) {
		e->completed_recovery_tasks++;
		/* The readers it ran for hold it until they finish. If they are gone and nobody wants it, it is released. */
		vine_graph_executor_release_from(e, node, 1);
		/* An output that was lost during the restore is still pending. */
		for (int i = 0; node->state == VINE_GRAPH_NODE_DONE && i < node->outputs.count; i++) {
			struct vine_graph_mount *mount = node->outputs.items[i];
			if (mount->file->state == VINE_FILE_STATE_PENDING) {
				vine_graph_executor_start_restore(e, node, mount->file, 0);
				vine_graph_executor_submit_task(e, node);
				break;
			}
		}
		return;
	}
	e->time_last_task_retrieved = MAX(e->time_last_task_retrieved, (timestamp_t)vine_task_get_metric(task, "time_when_retrieval"));
	vine_graph_executor_report(e->finished, node);
	vine_graph_executor_reader_done(e, node);
	vine_graph_executor_release_from(e, node, 1);
	/* Under checkpoint-sync the children wait until the vault holds every output, which were all queued above. */
	if (e->checkpoint_sync && e->checkpoint_outputs && node->state == VINE_GRAPH_NODE_DONE && !vine_graph_executor_node_is_anchored(node)) {
		node->sync_wait = 1;
		set_insert(e->sync_waiting, node);
		return;
	}
	vine_graph_executor_submit_children(e, node);
}

/* Handle one task of a node returned by the Manager. */
static void vine_graph_executor_handle_node_task(struct vine_graph_executor *e, struct vine_graph_node *node, struct vine_task *task)
{
	if (vine_graph_node_failed(node)) {
		return; // a task cancelled when the node failed
	}
	timestamp_t commit_end = vine_task_get_metric(task, "time_when_commit_end");
	if (commit_end > 0) {
		e->time_first_task_dispatched = MIN(e->time_first_task_dispatched, commit_end);
	}

	vine_result_t result = vine_task_get_result(task);
	/* The Manager keeps at most max_task_stdout_storage (1 GB) of a task's standard output and reports the rest
	 * missing. That says nothing about the task's outputs, and running the task again prints as much again. */
	if (result == VINE_RESULT_STDOUT_MISSING && vine_task_get_exit_code(task) == 0) {
		debug(D_VINE, "node %" PRIu64 " task %d printed more standard output than the Manager keeps", node->node_id, vine_task_get_id(task));
		result = VINE_RESULT_SUCCESS;
	}
	const char *missing_output = NULL;
	if (result == VINE_RESULT_SUCCESS && vine_task_get_exit_code(task) == 0) {
		missing_output = vine_graph_node_output_missing(node);
		if (missing_output) {
			result = VINE_RESULT_OUTPUT_MISSING;
		}
	}
	if (result != VINE_RESULT_SUCCESS || vine_task_get_exit_code(task) != 0) {
		vine_graph_executor_handle_failure(e, node, task, result, missing_output);
		return;
	}
	vine_graph_executor_handle_success(e, node, task, vine_graph_node_completed(node));
}

/* Submit a task that copies an output that the vault cannot take to a local file, after failures earlier ones failed. */
static void vine_graph_executor_start_copy(struct vine_graph_executor *e, struct vine_file *file, int failures)
{
	struct vine_graph_copy *copy = xxcalloc(1, sizeof(*copy));
	copy->source = vine_file_addref(file);
	copy->failures = failures;
	copy->path = string_format("%s/copy-%" PRIu64, e->directory, e->next_copy++);
	copy->target = vine_declare_file(e->manager, copy->path, VINE_CACHE_LEVEL_TASK, 0);
	struct vine_task *task = vine_task_create("cp -aH source target");
	vine_task_add_input(task, copy->source, "source", VINE_TRANSFER_ALWAYS);
	vine_task_add_output(task, copy->target, "target", VINE_TRANSFER_ALWAYS);
	vine_task_set_cores(task, 1);
	vine_task_set_priority(task, VINE_GRAPH_RESTORE_PRIORITY);
	itable_insert(e->copy_tasks, (uint64_t)vine_submit(e->manager, task), copy);
}

/* Take the copy that a task made, if the frontend still waits for it. A copy that failed is tried again up to max_retries
 * times. */
static void vine_graph_executor_handle_copy(struct vine_graph_executor *e, struct vine_graph_copy *copy, struct vine_task *task)
{
	/* The Manager reports success even if it could not write the target, and then the target is not available. */
	int success = vine_task_get_result(task) == VINE_RESULT_SUCCESS && vine_task_get_exit_code(task) == 0 && copy->target->state == VINE_FILE_STATE_AVAILABLE;
	if (success && set_remove(e->fetch_pending, copy->source)) {
		itable_insert(e->copies, (uint64_t)(uintptr_t)copy->source, xxstrdup(copy->path));
		vine_graph_executor_report_fetched(e, copy->source);
	} else {
		unlink_recursive(copy->path);
		if (!vine_temp_exists_somewhere(e->manager, copy->source)) {
			/* It was lost meanwhile. The next try runs its producer again. */
			vine_graph_executor_fetch_ready(e, copy->source);
		} else if (copy->failures < e->max_retries && set_lookup(e->fetch_pending, copy->source)) {
			vine_graph_executor_start_copy(e, copy->source, copy->failures + 1);
		} else if (set_remove(e->fetch_pending, copy->source)) {
			list_push_tail(e->fetch_failed, (void *)(uintptr_t)vine_graph_output_key(vine_graph_find_output(e->graph, copy->source)));
		}
	}
	vine_graph_copy_delete(e, copy);
	vine_task_delete(task);
}

/* Handle one task returned by the Manager. */
static void vine_graph_executor_handle_task(struct vine_graph_executor *e, struct vine_task *task)
{
	struct vine_graph_copy *copy = itable_remove(e->copy_tasks, (uint64_t)vine_task_get_id(task));
	if (copy) {
		vine_graph_executor_handle_copy(e, copy, task);
		return;
	}
	uint64_t node_id = (uint64_t)(uintptr_t)itable_remove(e->task_id_to_node, (uint64_t)vine_task_get_id(task));
	struct vine_graph_node *node = vine_graph_executor_get_node(e, node_id);
	if (!node) {
		vine_graph_executor_fail_run(e, string_format("task %d does not belong to this graph", vine_task_get_id(task)));
		return;
	}
	vine_graph_executor_handle_node_task(e, node, task);
	/* A returned task is not needed anymore, and the node keeps only its id unless it runs again already. */
	if (node->task == task) {
		node->task = NULL;
	}
	vine_task_delete(task);
}

/*************************************************************/
/* Submission and fetches */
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
static char *vine_graph_executor_mount_inputs(struct vine_graph_executor *e, struct vine_graph_node *node, const struct vine_graph_task *t)
{
	char *error = NULL;
	for (int i = 0; i < t->input_count; i++) {
		const struct vine_graph_input *input = &t->inputs[i];
		const char *task_path = input->task_path ? input->task_path : "";
		struct vine_graph_source *source = NULL;
		struct vine_file *file = NULL;
		int owned = 0;
		if (input->node) {
			struct vine_graph_node *parent = vine_graph_executor_get_node(e, input->node);
			struct vine_graph_mount *output = parent && input->output < parent->outputs.count ? parent->outputs.items[input->output] : NULL;
			file = output ? output->file : NULL;
			if (!file && !error) {
				error = string_format("it reads an output of node %" PRIu64 ", which has none", input->node);
			}
		} else if (input->file) {
			if (vine_graph_executor_lock(e)) {
				source = itable_lookup(e->sources, input->file);
				vine_graph_executor_unlock(e);
			}
			if (!error && vine_graph_executor_declare_source(e, source) != 0) {
				error = string_format("its input %s could not be declared", source->path);
			}
			if (!source->file) {
				vine_graph_executor_release_source(e, source);
				continue;
			}
			file = source->file;
		} else {
			/* Below the worker cache level a buffer gets a random cache name, not a hash of its content, so nodes with
			 * equal data never share a file whose undeclaration or removal at the end of one task would affect
			 * another. */
			file = vine_declare_buffer(e->manager, input->data, input->length, VINE_CACHE_LEVEL_TASK, 0);
			owned = 1;
			if (!file && !error) {
				error = xxstrdup("its data could not be declared");
			}
		}
		struct vine_graph_mount *mount = file ? vine_graph_add_input(node, file, task_path) : NULL;
		if (mount) {
			mount->source = source;
			mount->owned = owned;
			mount->after = !input->task_path;
		}
	}
	return error;
}

/* Run a node that was just linked, or fail it with a failed parent. */
static void vine_graph_executor_start_node(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	struct vine_graph_node *failed_parent;
	if (node->remaining_parents == 0 && !node->open) {
		vine_graph_executor_submit_task(e, node);
	} else if ((failed_parent = vine_graph_executor_find_failed_parent(e, node))) {
		vine_graph_executor_fail_node(e, node, failed_parent->failure_source_id, VINE_GRAPH_FAILURE_NONE, NULL);
	}
}

/* Let the vault adopt files of the frontend as the copies of every output of a node. Return non-zero when it took all. */
static int vine_graph_executor_adopt_outputs(struct vine_graph_executor *e, struct vine_graph_node *node, const struct vine_graph_task *t)
{
	for (int i = 0; i < node->outputs.count; i++) {
		struct vine_graph_mount *mount = node->outputs.items[i];
		if (!t->adopt[i] || !vine_graph_vault_adopt(e->vault, mount->file, t->adopt[i])) {
			return 0;
		}
	}
	return 1;
}

/* Complete a linked node whose outputs were all adopted, as if its task had run and the vault had checkpointed them. */
static void vine_graph_executor_complete_node(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	vine_graph_executor_set_state(e, node, VINE_GRAPH_NODE_DONE);
	for (int i = 0; i < node->outputs.count; i++) {
		struct vine_graph_mount *mount = node->outputs.items[i];
		vine_graph_executor_count_local(e, mount->file);
		vine_graph_executor_fetch_ready(e, mount->file);
	}
	vine_graph_executor_recount(e, node);
	vine_graph_executor_report(e->finished, node);
	/* Its readers are submitted after it, often in the same batch, so its own outputs are released by the walks of its
	 * readers, not now, and only its ancestors may be released. */
	vine_graph_executor_release_from(e, node, 0);
	debug(D_VINE, "completed node %" PRIu64 " from its adopted outputs", node->node_id);
}

/* Link a submitted node, or close an open one, and start it. A node that cannot be linked fails. */
static void vine_graph_executor_link_submission(struct vine_graph_executor *e, struct vine_graph_node *node, const struct vine_graph_task *t)
{
	int closes = node->state != VINE_GRAPH_NODE_NEW;
	char *error = NULL;
	int adopted = 0;
	if (!closes) {
		int profile = vine_graph_executor_intern_profile(e, &t->profile);
		if (profile < 0) {
			error = xxstrdup("it requests less than nothing");
		}
		node->profile = MAX(profile, 0);
		node->standalone = (t->flags & VINE_GRAPH_TASK_STANDALONE) != 0;
		node->wanted = (t->flags & VINE_GRAPH_TASK_WANTED) != 0;
		node->open = (t->flags & VINE_GRAPH_TASK_CLIENT) != 0;
		if (!error && (vine_graph_executor_mount_outputs(e, node, t) != 0 || (t->command && vine_graph_set_command(e->graph, node, t->command) != 0))) {
			error = xxstrdup("its outputs could not be declared");
		}
		if (!error && !t->command && !node->open && !e->library_name) {
			error = xxstrdup("it calls a function of a library, and the run has none; give it a command");
		}
	}
	char *unmounted = vine_graph_executor_mount_inputs(e, node, t);
	if (error) {
		free(unmounted);
	} else {
		error = unmounted;
	}
	if (vine_graph_link_node(e->graph, node) != 0 && !error) {
		error = xxstrdup("it reads an output of a node that was not submitted before it");
	}
	if (!closes) {
		adopted = !error && t->adopt && !node->open && vine_graph_executor_adopt_outputs(e, node, t);
		vine_graph_executor_set_state(e, node, VINE_GRAPH_NODE_WAITING);
	} else {
		node->open = 0;
	}
	if (vine_graph_node_failed(node)) {
		free(error);
	} else if (error) {
		vine_graph_executor_fail_node(e, node, node->node_id, VINE_GRAPH_FAILURE_SUBMIT, error);
	} else if (adopted) {
		vine_graph_executor_complete_node(e, node);
	} else {
		vine_graph_executor_start_node(e, node);
	}
}

static void vine_graph_executor_keep_node(struct vine_graph_executor *e, struct vine_graph_node *node, int keep)
{
	node->wanted = keep != 0;
	if (keep) {
		vine_graph_executor_queue_off_cut(e, node);
	} else {
		vine_graph_executor_release_from(e, node, 1);
	}
}

/* End one hold of the release rule. A node whose children so far were all durable may have had a reader among the nodes
 * not submitted yet, so each node that became releasable meanwhile is judged after the last hold, once, at O(1) each. */
static void vine_graph_executor_end_hold(struct vine_graph_executor *e)
{
	if (e->release_holds == 0 || --e->release_holds > 0) {
		return;
	}
	uint64_t id;
	/* Nodes are queued by id, so a node removed meanwhile is skipped. */
	while ((id = vine_graph_id_queue_pop(&e->release_waiting))) {
		struct vine_graph_node *node = vine_graph_executor_get_node(e, id);
		if (node) {
			node->release_waits = 0;
			vine_graph_executor_release_from(e, node, 1);
		}
	}
}

static void vine_graph_executor_drop_node(struct vine_graph_executor *e, struct vine_graph_node *node);
static void vine_graph_executor_cancel_node(struct vine_graph_executor *e, struct vine_graph_node *node);
static void vine_graph_executor_fetch_output(struct vine_graph_executor *e, struct vine_graph_node *node, int output);

/* Handle the calls of the frontend in the order they were made, for at most VINE_GRAPH_CALLS_PER_STEP_US. Return
 * non-zero when calls are left. Nothing is linked before the library was seen once, since a call waits for it. */
static int vine_graph_executor_handle_calls(struct vine_graph_executor *e)
{
	if (e->library_name && !e->library_seen) {
		if (!vine_manager_find_library_template(e->manager, e->library_name)) {
			return 0;
		}
		e->library_seen = 1;
	}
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
			free(call);
			continue;
		}
		switch (call->type) {
		case VINE_GRAPH_CALL_SUBMIT:
			vine_graph_executor_link_submission(e, node, &call->task);
			break;
		case VINE_GRAPH_CALL_CANCEL:
			vine_graph_executor_cancel_node(e, node);
			break;
		case VINE_GRAPH_CALL_FAIL:
			if (node->open && !vine_graph_node_failed(node)) {
				vine_graph_executor_fail_node(e, node, node->node_id, VINE_GRAPH_FAILURE_EXPAND, xxstrdup(call->message));
			}
			break;
		case VINE_GRAPH_CALL_DROP:
			vine_graph_executor_drop_node(e, node);
			break;
		case VINE_GRAPH_CALL_FETCH:
			vine_graph_executor_fetch_output(e, node, call->value);
			break;
		case VINE_GRAPH_CALL_KEEP:
			vine_graph_executor_keep_node(e, node, call->value);
			break;
		case VINE_GRAPH_CALL_HOLD:
			e->release_holds++;
			break;
		case VINE_GRAPH_CALL_RESUME:
			vine_graph_executor_end_hold(e);
			break;
		}
		free(call);
		if (timestamp_get() >= deadline) {
			break;
		}
	}
	vine_graph_executor_undeclare_unneeded(e);
	return e->taken != NULL;
}

/* Return non-zero when the program can read an output at the Manager. A copy that vanished from disk is forgotten. */
static int vine_graph_executor_has_copy(struct vine_graph_executor *e, struct vine_file *file)
{
	char *copy = itable_lookup(e->copies, (uint64_t)(uintptr_t)file);
	if (copy) {
		if (access(copy, F_OK) == 0) {
			return 1;
		}
		free(itable_remove(e->copies, (uint64_t)(uintptr_t)file));
	}
	if (!vine_graph_vault_contains(e->vault, file)) {
		return 0;
	}
	const char *path = vine_graph_vault_path(e->vault, file);
	if (!path || access(path, F_OK) == 0) {
		return 1;
	}
	debug(D_VINE, "the vault lost its copy of %s", vine_file_cached_name(file));
	struct vine_graph_mount *mount = vine_graph_find_output(e->graph, file);
	vine_graph_vault_remove(e->vault, file);
	vine_graph_executor_uncount_local(mount);
	vine_graph_executor_recount(e, mount->node);
	return 0;
}

static void vine_graph_executor_fetch_output(struct vine_graph_executor *e, struct vine_graph_node *node, int output)
{
	if (output < 0 || output >= node->outputs.count) {
		return;
	}
	struct vine_graph_mount *mount = node->outputs.items[output];
	if (vine_graph_executor_has_copy(e, mount->file)) {
		vine_graph_executor_report_fetched(e, mount->file);
	} else {
		set_insert(e->fetch_pending, mount->file);
		vine_graph_executor_fetch_ready(e, mount->file);
	}
}

/* What became of one fetch that was tried. */
typedef enum {
	VINE_GRAPH_FETCH_DONE = 0, /* Received, being received, not pending, or waiting for a task. It leaves the list. */
	VINE_GRAPH_FETCH_LATER,	   /* A replica exists but cannot serve it yet. It is tried again later. */
	VINE_GRAPH_FETCH_BUSY	   /* The Manager has no free receive slot. It stays first in the list. */
} vine_graph_fetch_result_t;

/* Try one pending fetch: receive it from a Worker replica, or run its completed producer again when no replica
 * exists. A failed producer does not run again, but what it wrote before may still exist. */
static vine_graph_fetch_result_t vine_graph_executor_fetch_one(struct vine_graph_executor *e, struct vine_file *file)
{
	if (!set_lookup(e->fetch_pending, file)) {
		return VINE_GRAPH_FETCH_DONE;
	}
	if (vine_graph_executor_has_copy(e, file)) {
		set_remove(e->fetch_pending, file);
		vine_graph_executor_report_fetched(e, file);
		return VINE_GRAPH_FETCH_DONE;
	}
	struct vine_graph_node *producer = vine_graph_get_producer(e->graph, file);
	if (vine_graph_node_failed(producer) && vine_graph_executor_output_lost(e, producer, file)) {
		set_remove(e->fetch_pending, file);
		list_push_tail(e->fetch_failed, (void *)(uintptr_t)vine_graph_output_key(vine_graph_find_output(e->graph, file)));
		return VINE_GRAPH_FETCH_DONE;
	}
	if (producer->state == VINE_GRAPH_NODE_WAITING || producer->state == VINE_GRAPH_NODE_RUNNING || producer->state == VINE_GRAPH_NODE_RERUNNING) {
		return VINE_GRAPH_FETCH_DONE;
	}
	if (vine_graph_find_output(e->graph, file)->unsendable && vine_temp_exists_somewhere(e->manager, file)) {
		vine_graph_executor_start_copy(e, file, 0);
		return VINE_GRAPH_FETCH_DONE;
	}
	vine_graph_vault_answer_t result = vine_graph_vault_request(e->vault, file, 1);
	if (result == VINE_GRAPH_VAULT_BUSY) {
		return VINE_GRAPH_FETCH_BUSY;
	}
	if (result != VINE_GRAPH_VAULT_NO_SOURCE) {
		return VINE_GRAPH_FETCH_DONE;
	}
	if (vine_temp_exists_somewhere(e->manager, file)) {
		return VINE_GRAPH_FETCH_LATER;
	}
	vine_graph_executor_start_restore(e, producer, file, 1);
	vine_graph_executor_submit_task(e, producer);
	return VINE_GRAPH_FETCH_DONE;
}

/* Try the fetches of one list that can make progress, in the order they became ready, until the Manager has no free
 * receive slot. A file whose replica cannot serve it yet is tried again later, at most SKIP_LIMIT of them per round. A
 * file of the small list that the Manager refused for want of a slot has grown, and moves to the large list. */
static void vine_graph_executor_fetch_list(struct vine_graph_executor *e, struct list *ready)
{
	enum { SKIP_LIMIT = 16 };
	int skips = 0;
	struct vine_file *file;
	while (skips < SKIP_LIMIT && (file = list_pop_head(ready))) {
		vine_graph_fetch_result_t result = vine_graph_executor_fetch_one(e, file);
		if (result == VINE_GRAPH_FETCH_BUSY) {
			if (ready == e->fetch_small) {
				list_push_tail(e->fetch_ready, file);
				continue;
			}
			list_push_head(ready, file);
			break;
		}
		if (result == VINE_GRAPH_FETCH_LATER) {
			list_push_tail(ready, file);
			skips++;
			continue;
		}
		vine_file_delete(file);
	}
}

/* Try the pending fetches that can make progress, small files first. A file in the vault is done. A file with a
 * Worker replica is received into the vault with priority over checkpoints and beyond the vault limit, and its
 * receive reports back. A completed node whose output exists nowhere is run again to restore it, and the restoring
 * task queues the fetch again. The work of a round depends on the free slots, not on how many fetches are pending.
 * Small files come first so that they never wait behind large ones. */
static void vine_graph_executor_process_fetches(struct vine_graph_executor *e)
{
	vine_graph_executor_fetch_list(e, e->fetch_small);
	vine_graph_executor_fetch_list(e, e->fetch_ready);
}

int vine_graph_executor_get_local_data(struct vine_graph_executor *e, uint64_t file_id, const char **data, int64_t *length)
{
	struct vine_graph_mount *mount = vine_graph_executor_find_key(e, file_id);
	struct vine_file *file = mount ? mount->file : NULL;
	*data = NULL;
	*length = 0;
	if (!file || !vine_graph_vault_contains(e->vault, file) || vine_graph_vault_path(e->vault, file)) {
		return 0;
	}
	*data = vine_file_contents(file);
	*length = (int64_t)vine_file_size(file);
	return *data != NULL;
}

int vine_graph_executor_is_executable(struct vine_graph_executor *e, uint64_t file_id)
{
	struct vine_graph_mount *mount = vine_graph_executor_find_key(e, file_id);
	struct vine_file *file = mount ? mount->file : NULL;
	return file && (file->mode & 0100) != 0;
}

const char *vine_graph_executor_get_local_path(struct vine_graph_executor *e, uint64_t file_id)
{
	struct vine_graph_mount *mount = vine_graph_executor_find_key(e, file_id);
	struct vine_file *file = mount ? mount->file : NULL;
	if (!file) {
		return NULL;
	}
	const char *path = itable_lookup(e->copies, (uint64_t)(uintptr_t)file);
	return path ? path : vine_graph_vault_path(e->vault, file);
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
	vine_graph_executor_reader_done(e, node);
	if (node->task_id) {
		itable_remove(e->task_id_to_node, (uint64_t)node->task_id);
	}
	e->exposed_outputs -= node->exposed;
	node->exposed = 0;
	struct vine_graph_mount *mount;
	for (int i = 0; i < node->outputs.count; i++) {
		mount = node->outputs.items[i];
		vine_graph_executor_forget_checkpoint(e, mount->file);
		set_remove(e->fetch_pending, mount->file);
		vine_graph_executor_remove_copy(e, mount->file);
		vine_graph_executor_uncount_local(mount);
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
		vine_graph_executor_unlock(e);
	}
	vine_graph_remove_node(e->graph, node);
	vine_graph_id_queue_push(&e->removed, node_id);
	debug(D_VINE, "removed node %" PRIu64, node_id);
}

int vine_graph_executor_remove_dropped(struct vine_graph_executor *e, int limit)
{
	if (!e) {
		return 0;
	}
	if (list_size(e->finished) > 0) {
		/* The frontend hears of every node that finished before it is gone. */
		return e->removable.tail - e->removable.head;
	}
	uint64_t id;
	/* Nodes are queued by id, so a node removed meanwhile is skipped. Each entry counts against the limit, so a call
	 * that meets a long chain of dropped ancestors stops and leaves the rest queued. */
	while (limit-- > 0 && (id = vine_graph_id_queue_pop(&e->removable))) {
		struct vine_graph_node *node = vine_graph_executor_get_node(e, id);
		if (node && vine_graph_executor_node_is_removable(node)) {
			vine_graph_executor_remove_node(e, node);
		}
	}
	return e->removable.tail - e->removable.head;
}

static void vine_graph_executor_drop_node(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	if (node->let_go) {
		return;
	}
	node->let_go = 1;
	if (vine_graph_node_failed(node) || node->state == VINE_GRAPH_NODE_RELEASED) {
		vine_graph_id_queue_push(&e->removable, node->node_id);
	} else {
		vine_graph_executor_release_from(e, node, 1);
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

/* Report the nodes whose task waits while every connected Worker is smaller than their profile requests, once each,
 * after two checks in a row found it so, so a Worker that is replaced by a larger one reports nothing. Such a task waits
 * for a larger Worker, which a pool that grows over time may bring. Each instance of the library takes its whole Worker
 * with one slot per core, so a call of more cores than a Worker has never runs there, and neither does a command that
 * requests more than a Worker has. A task waits while it did not complete, and while a new task of a completed node
 * restores its outputs. A node leaves the check once it failed, was
 * removed, or was released and is not being restored, and a restore checks it again. Without Workers, nodes wait
 * unreported. This runs every VINE_GRAPH_CORES_CHECK_SECONDS. It costs O(profiles) while every profile fits and the
 * last walk marked no node, and otherwise O(nodes of profiles other than the default whose outputs may be
 * recomputed). */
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
		any_unfit = !vine_graph_profile_fits(&e->profiles[i], largest);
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
		if (!waiting || !workers || vine_graph_profile_fits(&e->profiles[node->profile], largest)) {
			node->unfit = 0;
		} else if (!node->unfit) {
			node->unfit = 1;
		} else if (!node->noticed) {
			node->noticed = 1;
			list_push_tail(e->unfit, (void *)(uintptr_t)node->node_id);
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
 * the Manager can cause. Every way forward is a task in the Manager, a checkpoint that readers wait for, or an open
 * node that the frontend will seal. Called while no returned task waits to be handled. Costs O(1) while tasks run, and
 * only a stuck run looks for a name. The run goes on, because nothing is lost by waiting. */
static void vine_graph_executor_check_stuck(struct vine_graph_executor *e)
{
	timestamp_t now = timestamp_get();
	if (e->stuck_noticed || vine_graph_executor_unfinished(e) == 0 || now - e->stuck_check_time < VINE_GRAPH_STUCK_CHECK_SECONDS * 1000000ULL) {
		return;
	}
	e->stuck_check_time = now;
	if (set_size(e->sync_waiting) > 0 || !vine_empty(e->manager)) {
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
	debug(D_NOTICE | D_VINE, "the run is stuck: node %" PRIu64 " waits for node %" PRIu64 ", which is %s with %d unfinished parents, and the Manager has no task", node->node_id, blocker->node_id, vine_graph_state_names[blocker->state], blocker->remaining_parents);
}

/* Say that the run thread is about to sleep in the Manager, so the next call wakes it. Return zero when a call came
 * already that can be handled, which none can before the library is there. */
static int vine_graph_executor_fall_asleep(struct vine_graph_executor *e)
{
	if (!vine_graph_executor_lock(e)) {
		return 0;
	}
	e->asleep = !e->calls || (e->library_name && !e->library_seen);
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

vine_graph_status_t vine_graph_executor_wait(struct vine_graph_executor *e, int timeout)
{
	if (!e) {
		return VINE_GRAPH_FAILED;
	}
	if (e->error) {
		/* The run stopped as a whole, and none of its tasks can complete, so they are cancelled once. The Manager
		 * still runs until the timeout or a wake, so status requests, keepalives, and Workers are answered until the
		 * frontend deletes the executor. */
		if (!e->tasks_cancelled) {
			vine_graph_executor_cancel_tasks(e);
			e->tasks_cancelled = 1;
		}
		struct vine_task *task = vine_wait(e->manager, MAX(timeout, 0));
		while (task) {
			task = vine_wait(e->manager, 0);
		}
		return VINE_GRAPH_FAILED;
	}
	time_t stoptime = time(NULL) + MAX(timeout, 0);
	int wait_timeout = 0;
	int expired = 0;
	/* With nothing left to do, the wait still runs the Manager until the timeout or a wake, so Workers that connect,
	 * restores that nobody waits for anymore, and keepalives are handled while the run is idle. */
	int done = 0;
	while (!e->error) {
		int calls_left = vine_graph_executor_handle_calls(e);
		done = vine_graph_executor_unfinished(e) == 0 && set_size(e->fetch_pending) == 0;
		/* TaskVine removes a library that keeps failing to start, and then no node can run. */
		if (!done && e->library_seen && !vine_manager_find_library_template(e->manager, e->library_name)) {
			vine_graph_executor_fail_run(e, string_format("library %s failed to start on workers too many times and was removed; check that workers can run it and use the manager's environment (Python, cloudpickle, ndcctools), and set the manager tuning watch-library-logfiles to 1 to keep its logs", e->library_name));
			break;
		}
		/* Fetches come first, so a receive slot freed during the last wait goes to an output the caller waits for. */
		vine_graph_executor_process_vault(e);
		vine_graph_executor_process_fetches(e);
		vine_graph_executor_process_checkpoints(e);
		vine_graph_executor_remove_dropped(e, VINE_GRAPH_REMOVALS_PER_STEP);
		vine_graph_executor_measure(e);
		vine_graph_executor_check_fit(e);
		vine_graph_executor_check_stuck(e);
		/* The caller learns at once that a node finished or that a fetched output became readable. Results that
		 * arrived during the last Manager wait are settled above before any return. */
		if (list_size(e->finished) > 0 || list_size(e->fetched) > 0 || list_size(e->fetch_failed) > 0) {
			return VINE_GRAPH_RUNNING;
		}
		if (expired || calls_left) {
			if (done && !calls_left) {
				break;
			}
			return VINE_GRAPH_RUNNING;
		}
		/* Drain returned tasks without blocking, then block once for the rest of the timeout. A blocking wait that
		 * returns no task expired or was ended by vine_graph_executor_wake(). */
		if (wait_timeout > 0 && !vine_graph_executor_fall_asleep(e)) {
			wait_timeout = 0;
		}
		struct vine_task *task = vine_wait(e->manager, wait_timeout);
		if (wait_timeout > 0) {
			vine_graph_executor_wake_up(e);
			e->waited_idle = !task;
		}
		if (task) {
			/* Settle every task the Manager has already returned, so one call reports a batch of finished nodes.
			 * A wait of zero seconds only collects returned tasks. */
			do {
				vine_graph_executor_handle_task(e, task);
			} while ((task = vine_wait(e->manager, 0)));
			wait_timeout = 0;
		} else if (wait_timeout > 0 || time(NULL) >= stoptime) {
			expired = 1;
		} else {
			wait_timeout = MAX(stoptime - time(NULL), 1);
		}
	}

	vine_graph_executor_remove_dropped(e, VINE_GRAPH_REMOVALS_PER_STEP);
	return e->error ? VINE_GRAPH_FAILED : VINE_GRAPH_DONE;
}

void vine_graph_executor_wake(struct vine_graph_executor *e)
{
	if (vine_graph_executor_enter(e)) {
		vine_wake(e->manager);
		vine_graph_executor_unlock(e);
	}
}

/*************************************************************/
/* Queries */
/*************************************************************/

uint64_t vine_graph_executor_next_finished(struct vine_graph_executor *e)
{
	return e ? vine_graph_executor_next_report(e->finished) : 0;
}

uint64_t vine_graph_executor_next_removed(struct vine_graph_executor *e)
{
	return e ? vine_graph_id_queue_pop(&e->removed) : 0;
}

uint64_t vine_graph_executor_next_fetched(struct vine_graph_executor *e)
{
	uint64_t file_id;
	while (e && (file_id = (uint64_t)(uintptr_t)list_pop_head(e->fetched))) {
		/* An output released since is gone, and nobody waits for it anymore. Any other output that is gone is made
		 * again or was lost from disk, and the request goes on. */
		struct vine_graph_mount *mount = vine_graph_executor_find_key(e, file_id);
		if (mount && vine_graph_executor_has_copy(e, mount->file)) {
			return file_id;
		}
		if (mount && mount->node->state != VINE_GRAPH_NODE_RELEASED) {
			set_insert(e->fetch_pending, mount->file);
			vine_graph_executor_fetch_ready(e, mount->file);
		}
	}
	return 0;
}

uint64_t vine_graph_executor_next_fetch_failed(struct vine_graph_executor *e)
{
	return e ? (uint64_t)(uintptr_t)list_pop_head(e->fetch_failed) : 0;
}

uint64_t vine_graph_executor_next_unfit(struct vine_graph_executor *e)
{
	return e ? (uint64_t)(uintptr_t)list_pop_head(e->unfit) : 0;
}

vine_graph_state_t vine_graph_executor_get_node_state(struct vine_graph_executor *e, uint64_t node_id)
{
	struct vine_graph_node *node = e ? vine_graph_executor_get_node(e, node_id) : NULL;
	if (node && vine_graph_node_failed(node)) {
		return VINE_GRAPH_STATE_FAILED;
	}
	return node && vine_graph_node_completed(node) ? VINE_GRAPH_STATE_COMPLETED : VINE_GRAPH_STATE_WAITING;
}

uint64_t vine_graph_executor_get_failure_source(struct vine_graph_executor *e, uint64_t node_id)
{
	struct vine_graph_node *node = e ? vine_graph_executor_get_node(e, node_id) : NULL;
	return node && vine_graph_node_failed(node) ? node->failure_source_id : 0;
}

const char *vine_graph_executor_get_node_error(struct vine_graph_executor *e, uint64_t node_id)
{
	struct vine_graph_node *node = e ? vine_graph_executor_get_node(e, node_id) : NULL;
	struct vine_graph_node *source = node && vine_graph_node_failed(node) ? vine_graph_executor_get_node(e, node->failure_source_id) : NULL;
	return source ? source->error : NULL;
}

vine_graph_failure_t vine_graph_executor_get_node_failure(struct vine_graph_executor *e, uint64_t node_id)
{
	struct vine_graph_node *node = e ? vine_graph_executor_get_node(e, node_id) : NULL;
	struct vine_graph_node *source = node && vine_graph_node_failed(node) ? vine_graph_executor_get_node(e, node->failure_source_id) : NULL;
	return source ? source->failure : VINE_GRAPH_FAILURE_NONE;
}

int vine_graph_executor_get_node_exit_code(struct vine_graph_executor *e, uint64_t node_id)
{
	struct vine_graph_node *node = e ? vine_graph_executor_get_node(e, node_id) : NULL;
	struct vine_graph_node *source = node && vine_graph_node_failed(node) ? vine_graph_executor_get_node(e, node->failure_source_id) : NULL;
	if (!source || !vine_graph_get_command(e->graph, source)) {
		return -1;
	}
	if (source->failure == VINE_GRAPH_FAILURE_FUNCTION || (source->failure == VINE_GRAPH_FAILURE_RESOURCES && source->exit_code > 0)) {
		return source->exit_code;
	}
	return -1;
}

const char *vine_graph_executor_get_error(const struct vine_graph_executor *e)
{
	return e ? e->error : NULL;
}

uint64_t vine_graph_executor_get_makespan_us(const struct vine_graph_executor *e)
{
	if (!e || e->time_last_task_retrieved < e->time_first_task_dispatched) {
		return 0;
	}
	return e->time_last_task_retrieved - e->time_first_task_dispatched;
}

uint64_t vine_graph_executor_get_completed_recovery_tasks(const struct vine_graph_executor *e)
{
	return e ? e->completed_recovery_tasks : 0;
}

struct vine_graph_capacity vine_graph_executor_get_capacity(struct vine_graph_executor *e)
{
	struct vine_graph_capacity capacity = {0};
	if (!e) {
		return capacity;
	}
	struct vine_stats stats;
	vine_get_stats(e->manager, &stats);
	capacity.workers = stats.workers_connected;
	capacity.cores = stats.total_cores;
	capacity.memory = stats.total_memory;
	capacity.gpus = stats.total_gpus;
	capacity.largest = MAX((int64_t)e->manager->current_max_worker->cores, 0);
	capacity.largest_memory = MAX((int64_t)e->manager->current_max_worker->memory, 0);
	capacity.largest_gpus = MAX((int64_t)e->manager->current_max_worker->gpus, 0);
	return capacity;
}

struct vine_graph_vault_stats vine_graph_executor_get_vault(struct vine_graph_executor *e)
{
	struct vine_graph_vault_stats none = {0};
	return e ? vine_graph_vault_get_stats(e->vault) : none;
}

struct vine_graph_durability vine_graph_executor_get_durability(const struct vine_graph_executor *e)
{
	struct vine_graph_durability durability = {0};
	if (!e) {
		return durability;
	}
	durability = e->durability;
	durability.exposed = e->exposed_outputs;
	durability.pending = set_size(e->checkpoint_pending);
	durability.cut = e->cut;
	return durability;
}

static void vine_graph_executor_cancel_node(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	if (node->state == VINE_GRAPH_NODE_WAITING || node->state == VINE_GRAPH_NODE_RUNNING) {
		vine_graph_executor_fail_node(e, node, node->node_id, VINE_GRAPH_FAILURE_CANCELLED, xxstrdup("it was cancelled"));
	}
}
