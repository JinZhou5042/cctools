/*
Copyright (C) 2026- The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

#ifndef VINE_GRAPH_INTERNAL_H
#define VINE_GRAPH_INTERNAL_H

/* What the parts of the executor share, which nothing else includes. The executor is one object in four files:
 * vine_graph_executor.c runs the graph, vine_graph_frontend.c stands between it and the threads of the frontend, and
 * vine_graph_recovery.c keeps its results, as vine_graph_output.h decides, and vine_graph_key.c says by what others know
 * a node. The comment of each function is at its definition, with who may call it. */

#include <pthread.h>
#include <stdint.h>

#include "hash_table.h"
#include "itable.h"
#include "list.h"
#include "priority_queue.h"
#include "set.h"
#include "timestamp.h"

#include "taskvine.h"

#include "vine_graph.h"
#include "vine_graph_executor.h"
#include "vine_graph_journal.h"
#include "vine_graph_output.h"
#include "vine_graph_store.h"
#include "vine_graph_vault.h"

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

/* States that the frontend can see. */
#define VINE_GRAPH_SHOWN_STATES (VINE_GRAPH_STATE_CANCELLED + 1)

/* Why a cancelled node did not complete. */
#define VINE_GRAPH_CANCELLED_TEXT "it was cancelled"

/* Added to the priority of a task that restores lost outputs, so it goes ahead of every other task. It is above any
 * input size, depth, or time that orders the others. */
#define VINE_GRAPH_RESTORE_PRIORITY 1e18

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

/* A task that copies an output that the vault cannot take to a local file, as any task brings its outputs back. */
struct vine_graph_copy {
	struct vine_file *source; // a reference to the output
	struct vine_file *target; // the declared local file
	char *path;		  // owned path of the target
	int failures;		  // copy tasks of this output that failed before this one
};

/* What a call of the frontend asks of the run thread. */
typedef enum {
	VINE_GRAPH_CALL_LIBRARY, /* Install the library. */
	VINE_GRAPH_CALL_SUBMIT,	 /* Submit the node, or close an open one. */
	VINE_GRAPH_CALL_CANCEL,	 /* Cancel the node. */
	VINE_GRAPH_CALL_END,	 /* The frontend did the step of a client node. */
	VINE_GRAPH_CALL_DROP,	 /* The frontend let go of the node. */
	VINE_GRAPH_CALL_READ,	 /* Bring an output of the node to the Manager. */
	VINE_GRAPH_CALL_STATS,	 /* Read the statistics. */
	VINE_GRAPH_CALL_TUNE,	 /* Apply a setting. */
	VINE_GRAPH_CALL_HOLD,	 /* Release nothing before the matching resume. */
	VINE_GRAPH_CALL_RESUME	 /* End a hold. */
} vine_graph_call_type_t;

/* What a call waits for that the run thread answers. A caller that stops waiting leaves it to the run thread. */
struct vine_graph_request {
	struct vine_graph_request *next; // the next read that waits for an output of the same node
	struct vine_graph_pipe *pipe;	 // where the caller waits, or NULL when it left, or for a client node
	uint64_t step;			 // the client node that waits for the output, or 0 for a caller
	int output;			 // which output
	int looks;			 // the caller leaves when looked is set
	int looked;			 // the run thread found no answer yet
	int answered;
	int result; // a vine_graph_wait_t
	struct vine_graph_data data;
	struct vine_graph_stats stats;
};

/* A profile and whether the user heard already that no Worker is large enough for it. */
struct vine_graph_class {
	struct vine_graph_profile profile;
	int noticed;
};

/* One entry of the queue between the threads of the frontend and the run thread, allocated with what it points to. */
struct vine_graph_call {
	struct vine_graph_call *next;
	vine_graph_call_type_t type;
	uint64_t node_id;		    // looked up when the call is handled, since the node may be gone by then
	int value;			    // the kind of failure of a step, or 0
	int exit_code;			    // exit status of a step, or 0
	const char *message;		    // why a step failed, the name of a setting, or the function of the library
	const char *setting;		    // the value of a setting
	struct vine_graph_request *request; // what the caller waits for, or NULL
	struct vine_graph_task task;	    // copy of what to submit, with absolute paths
	struct vine_graph_source **sources; // for each input of the task the file that its path names, or NULL
};

/* By what others know a node. A second submission changes the key of an open client node, which the run thread does not
 * use meanwhile. */
struct vine_graph_keys {
	char run[VINE_GRAPH_KEY_LENGTH + 1];	// the same in every run of the program, for the journal, or empty
	char shared[VINE_GRAPH_KEY_LENGTH + 1]; // the same in every program, for the store, or empty
	int parts;				// how many outputs after the first one are only parts of it
	char refused;				// the vault refused an output that the store waits for, which a task copies instead
	char found;				// the store had its entry when it was submitted
	char logged;				// the journal has the key of the run, which only the run thread uses
};

/* One run of a graph on a Manager, or without one. The run thread, which calls vine_graph_executor_run(), owns
 * everything except what stands under lock. The lock is held for a few memory accesses and for writing or reading the
 * byte of a pipe, never while waiting, over a file operation, or over a call into the Manager other than
 * vine_wake(). */
struct vine_graph_executor {
	pthread_mutex_t lock;			 // guards the members up to the next comment, and the table of the nodes in graph
	int process;				 // vine_graph_process of the process that created the executor
	struct vine_graph_call *calls;		 // oldest call that the run thread did not take yet
	struct vine_graph_call **calls_end;	 // where the next call is linked
	int asleep;				 // the run thread waits, so the next call wakes it
	pthread_cond_t awake;			 // ends the wait of a run thread without a Manager
	int closed;				 // vine_graph_executor_stop() was called, after which every call does nothing
	int cleared;				 // the run was taken down, and only what the frontend may still ask for is left
	char *error;				 // why the run failed as a whole, or NULL, which never changes afterwards
	uint64_t shown[VINE_GRAPH_SHOWN_STATES]; // submitted nodes that progress counts, by what the frontend sees
	uint64_t entries;			 // completed nodes whose outputs the store still gets
	struct vine_graph_watch *watches;	 // every watch
	struct vine_graph_pipe *unused;		 // pipes for the next waits
	struct vine_graph_pipe *drains;		 // pipes of the threads that wait until every node ended
	struct priority_queue *steps;		 // ids of client nodes whose step the frontend can do, lowest first
	int ending;				 // steps that ended and that the run thread did not take in yet
	pthread_cond_t stepped;			 // a step was queued or taken in, or the executor was stopped
	struct hash_table *sources;		 // path -> owned vine_graph_source, so one file is declared once
	uint64_t last_source_id;		 // id given to the latest source
	struct vine_graph_source *unneeded;	 // sources that left the tables, which the run thread undeclares
	int library_taken;			 // the frontend gave a library already
	int ended_well;				 // vine_graph_executor_finish() was called
	struct vine_graph_store *store;		 // where outputs are kept for every program, or NULL, which is set once
	struct vine_graph_store_stats store_stats;
	int store_error;      // why an entry could not be written, or zero
	struct itable *equal; // with a journal, the start of a key before it got a number -> how many nodes had it

	/* Of the run thread. */
	struct vine_graph_call *taken; // calls taken from the queue and not handled yet
	struct vine_graph *graph;      // DAG executed by this executor
	struct vine_manager *manager;  // TaskVine runtime, or NULL for a run whose nodes are all done by the frontend
	struct vine_graph_vault *vault;
	char *directory;	   // owned path of a directory for the vault and for outputs that it cannot take
	int owns_manager;	   // vine_graph_executor_open() made the Manager, which ends with the run
	int port;		   // port of that Manager
	char *work_directory;	   // owned path of the directory of an open run, or NULL
	char *ssl_directory;	   // owned path of its temporary key and certificate, or NULL
	double vault_disk_limit;   // vault-disk-limit in GB, or 0 for no limit
	double vault_memory_limit; // vault-memory-limit in GB

	char *library_name;  // library that runs the calls, or NULL before it was installed
	char *function_name; // library function that runs one node

	struct itable *task_id_to_node;	   // maps Manager task id to the id of its graph node after submission
	struct itable *fit_nodes;	   // ids of submitted nodes of a profile other than the default, checked
					   // against the largest connected Worker while their outputs may be recomputed
	timestamp_t fit_check_time;	   // when fit_nodes was last checked
	int unfit_marked;		   // nodes that the last walk of fit_nodes left marked unfit
	struct vine_graph_class *profiles; // owned array of the interned profiles, indexed by profile id
	int profile_count;		   // profiles in use, at least the default profile 0
	int profile_capacity;		   // profiles the array holds
	struct hash_table *profile_ids;	   // "cores:memory:gpus" -> profile id + 1, so equal profiles are one
	struct list *checkpoint_failed;	   // files whose checkpoint or fetch failed, to requeue
	timestamp_t checkpoint_retry_time; // when failed files are requeued, so a lost source is not retried at once
	struct vine_graph_outputs outputs; // which outputs get a copy in the vault, and which are released

	struct set *fetch_pending;	      // borrowed outputs requested at the Manager and not in the vault yet
	struct list *fetch_ready;	      // borrowed pending fetches to try now, queued when one can make progress, maybe twice
	struct list *fetch_small;	      // the same for small files, which other slots receive
	struct itable *copies;		      // vine_file address -> owned path of an output that the vault cannot take, in directory or in the store
	struct itable *copy_tasks;	      // id of a task that makes such a copy -> its vine_graph_copy
	uint64_t next_copy;		      // number in the name of the next such copy
	struct vine_graph_id_queue removable; // ids of nodes let go by the frontend that may have become removable
	int vault_full_noticed;		      // the user was told once that the vault is full
	int failure_noticed;		      // the user was told once that a task failed that the program let go of
	int unsendable_noticed;		      // the user was told once that the vault cannot take an output

	vine_graph_priority_mode_t priority_mode; // order of ready nodes
	int max_retries;			  // failed attempts allowed per node before it fails
	int sync_noticed;			  // the user was told once that readers started before their inputs were anchored
	struct set *sync_waiting;		  // borrowed completed nodes whose children wait for them to be anchored (sync_wait)

	uint64_t state_counts[VINE_GRAPH_NODE_STATES]; // submitted nodes in each state, counted by vine_graph_executor_set_state()

	int workers_removed;	     // Workers that the Manager had removed at the last look for lost outputs
	timestamp_t loss_check_time; // no such look before

	uint64_t first_unfinished;    // every node with a smaller id finished, which is brought up to date when a run is stuck
	timestamp_t stuck_check_time; // when the run was last checked for being stuck
	int stuck_noticed;	      // the user was told once that the run is stuck

	timestamp_t time_first_task_dispatched; // earliest dispatch time among node tasks
	timestamp_t time_last_task_retrieved;	// latest node task retrieval time
	uint64_t completed_recovery_tasks;	// tasks that recomputed outputs of completed nodes

	/* Durability (see struct vine_graph_durability). */
	struct vine_graph_window window;	 // counts of the current measurement window
	struct vine_graph_durability durability; // what the last complete window measured
	int cut_setting;			 // checkpoint-cut: -1 adapts the band, 0 anchors every output, k fixes it
	int overloaded_windows;			 // consecutive windows in which large outputs always waited
	int underloaded_windows;		 // consecutive windows of a cut in which the vault would keep up
	int cut_noticed;			 // the user was told once that anchoring falls behind

	/* The token bucket of checkpoint-rate-limit (see vine_graph_executor_rate_allows()). */
	double rate_limit;     // bytes per second of outputs whose checkpoints may start, or 0 for no limit
	double rate_tokens;    // bytes that may start now, negative after a start until the limit has paid for it
	timestamp_t rate_time; // when the tokens were last filled

	struct itable *attempts; // node id -> owned vine_graph_attempts of a node whose own failures were retried

	/* For a run that a later one may go on with. */
	struct vine_graph_journal *journal; // NULL without resume_path
	int node_failed;		    // a node failed by itself that was not cancelled
	int store_noticed;		    // the user was told once that an entry could not be written

	int tasks_cancelled; // the tasks of a run that failed as a whole were cancelled
	int waited_idle;     // the last blocking wait of the Manager returned no task, so the next submission wakes it
};

/* vine_graph_executor.c */

int vine_graph_executor_lock(struct vine_graph_executor *e);
void vine_graph_executor_unlock(struct vine_graph_executor *e);
int vine_graph_executor_enter(struct vine_graph_executor *e);
struct vine_graph_node *vine_graph_executor_get_node(struct vine_graph_executor *e, uint64_t node_id);
void vine_graph_id_queue_push(struct vine_graph_id_queue *q, uint64_t id);
const char *vine_graph_node_name(const struct vine_graph_node *node);
void vine_graph_executor_set_state(struct vine_graph_executor *e, struct vine_graph_node *node, vine_graph_node_state_t state);
void vine_graph_executor_submit_task(struct vine_graph_executor *e, struct vine_graph_node *node);
void vine_graph_executor_submit_children(struct vine_graph_executor *e, struct vine_graph_node *node, int first);
const char *vine_graph_check_setting(const char *name, const char *value);

/* vine_graph_frontend.c */

void vine_graph_pipes_delete(struct vine_graph_pipe *p);
void vine_graph_waiter_finish(struct vine_graph_waiter *w);
int vine_graph_input_is_file(const struct vine_graph_input *input);
int vine_graph_executor_owns(const struct vine_graph_executor *e, const char *path);
int vine_graph_executor_settle(struct vine_graph_executor *e, struct vine_graph_node *node, vine_graph_state_t shown);
struct vine_graph_own_failure *vine_graph_describe_failure(vine_graph_failure_t kind, const char *text);
void vine_graph_own_failure_delete(struct vine_graph_own_failure *own);
void vine_graph_executor_fail_run(struct vine_graph_executor *e, char *error);
void vine_graph_executor_copy_output(struct vine_graph_executor *e, struct vine_file *file, struct vine_graph_data *d);
void vine_graph_executor_end_entry(struct vine_graph_executor *e);
int vine_graph_executor_answer(struct vine_graph_executor *e, struct vine_graph_request *request, int result, struct vine_file *file);
void vine_graph_executor_answer_output(struct vine_graph_executor *e, struct vine_graph_mount *output, int result);
void vine_graph_executor_queue_step(struct vine_graph_executor *e, struct vine_graph_node *node);
int vine_graph_executor_owns_copy(const struct vine_graph_executor *e, const char *path);
void vine_graph_copy_delete(struct vine_graph_executor *e, struct vine_graph_copy *copy);
void vine_graph_executor_handle_copy(struct vine_graph_executor *e, struct vine_graph_copy *copy, struct vine_task *task);
void vine_graph_executor_fetch_output(struct vine_graph_executor *e, struct vine_graph_node *node, struct vine_graph_request *request);
void vine_graph_executor_process_fetches(struct vine_graph_executor *e);
void vine_graph_executor_discard_output(struct vine_graph_executor *e, struct vine_graph_mount *output, int leave);
void vine_graph_executor_refuse_reads(struct vine_graph_executor *e);

/* vine_graph_files.c */

int vine_graph_path_is_url(const char *path);
void vine_graph_data_load(struct vine_graph_data *d);

/* Return a string of the frontend, for which the empty one counts as none. */
static inline const char *vine_graph_given(const char *string)
{
	return string && *string ? string : NULL;
}

/* vine_graph_key.c */

char **vine_graph_executor_stamp_inputs(struct vine_graph_executor *e, const struct vine_graph_task *t);
void vine_graph_stamps_delete(char **stamps, int count);
int vine_graph_executor_look_up_task(struct vine_graph_executor *e, const struct vine_graph_task *t, char **stamps, int parts, char key[VINE_GRAPH_KEY_LENGTH + 1]);
void vine_graph_executor_set_shared_key(struct vine_graph_executor *e, struct vine_graph_node *node, const struct vine_graph_task *t, const char *key, int found);
void vine_graph_executor_note_store_error(struct vine_graph_executor *e);
void vine_graph_executor_give_up_entry(struct vine_graph_executor *e, struct vine_graph_node *node);
int vine_graph_executor_take_entry(struct vine_graph_executor *e, struct vine_graph_node *node, int directories);
void vine_graph_executor_store_if_ready(struct vine_graph_executor *e, struct vine_graph_node *node);
void vine_graph_executor_make_run_key(struct vine_graph_executor *e, struct vine_graph_node *node, const struct vine_graph_task *t, char **stamps, int again);

/* vine_graph_recovery.c */

char *vine_graph_executor_saved_name(struct vine_graph_executor *e, struct vine_file *file);
void vine_graph_executor_measure(struct vine_graph_executor *e);
void vine_graph_executor_release(struct vine_graph_executor *e);
void vine_graph_executor_fetch_ready(struct vine_graph_executor *e, struct vine_file *file);
void vine_graph_executor_process_vault(struct vine_graph_executor *e);
void vine_graph_executor_process_checkpoints(struct vine_graph_executor *e);
void vine_graph_executor_count_stored(struct vine_graph_executor *e, struct vine_graph_mount *output);
int vine_graph_executor_start_restore(struct vine_graph_executor *e, struct vine_graph_node *node, struct vine_file *file, int asked);
int vine_graph_executor_misses_input(struct vine_graph_executor *e, const struct vine_graph_node *node, const struct vine_graph_mount *input);
int vine_graph_executor_output_lost(struct vine_graph_executor *e, struct vine_graph_node *producer, struct vine_file *file);
void vine_graph_executor_note_failure(struct vine_graph_executor *e, const struct vine_graph_node *node);
void vine_graph_executor_fail_node(struct vine_graph_executor *e, struct vine_graph_node *node, uint64_t source_id, vine_graph_failure_t failure, const char *error);
void vine_graph_executor_cancel_node(struct vine_graph_executor *e, struct vine_graph_node *node);
void vine_graph_executor_fail_own(struct vine_graph_executor *e, struct vine_graph_node *node, vine_graph_failure_t failure, char *error, int retryable);
void vine_graph_executor_complete_node(struct vine_graph_executor *e, struct vine_graph_node *node, int released);
void vine_graph_executor_handle_task(struct vine_graph_executor *e, struct vine_task *task);

#endif
