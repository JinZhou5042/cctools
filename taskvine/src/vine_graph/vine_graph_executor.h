#ifndef VINE_GRAPH_EXECUTOR_H
#define VINE_GRAPH_EXECUTOR_H

/* Execute one workflow graph on a TaskVine Manager. This is the interface every workflow frontend uses, whatever its
 * language. The frontend describes nodes and the files they read and write. The executor declares those files, runs
 * the nodes, retries infrastructure failures, releases intermediate data, checkpoints it to the Manager, fetches
 * results on request, and undeclares everything when it is deleted. It never terminates the process and never
 * installs signal handlers.
 *
 * Handles. Nodes and files are identified by ids that the executor assigns, starting from one. Zero means failure.
 * Ids are valid only for the executor that returned them, and they are never reused. A node the frontend drops is
 * removed once nothing in the run needs it, which frees its memory in a long run.
 *
 * Growth. The graph may grow while it runs, and a graph known in advance is the case where every node is submitted
 * before the first wait. A node gets its id first and then runs what its submission says. It may read only outputs of
 * nodes submitted before it, which keeps the graph acyclic. Nothing depends on nodes not submitted yet.
 *
 * Threads. Submitting, cancelling, dropping, keeping, and fetching may come from any thread, also while another one waits.
 * They take effect in the order they were made, once the thread that calls vine_graph_executor_wait() sees them, and wake it
 * when it sleeps. Everything else belongs to that thread.
 *
 * Outputs. Every node output is intermediate data: it stays on Workers, is checkpointed to the Manager, is released
 * once every submitted node that reads it no longer needs it, and is recomputed if lost. A node submitted later may
 * still read a released output, which is then recomputed. The outputs of a node are kept
 * while the frontend holds the node and either no node read it yet or the frontend wants it. An output can be fetched to
 * the Manager and read there.
 *
 * Failures. A node fails when its function fails, when a file only the frontend provides is lost, or when its tasks
 * fail more often than max-retries for other reasons. Any other node fails exactly when it needs an output of a failed
 * node that exists nowhere, neither at the Manager nor on a Worker: an unfinished node, or a completed node that must
 * recreate its own outputs. A failed node that never completed has no outputs. A node that fails because of another
 * names the node whose own failure explains it. Other nodes continue, including those that read only outputs of a
 * failed node that still exist. The run as a whole fails only when the executor itself cannot continue, such as when
 * TaskVine removes the library after it keeps failing to start on workers.
 *
 * Runner contract. Every node whose task has no command runs as a call of one function
 * in one TaskVine library that the frontend installs before the run and removes after it. Node tasks carry no infile,
 * so the library calls the function without arguments. Everything a node needs, including a description of what to run,
 * is a file the frontend mounts in the node's sandbox. A node succeeds when its function returns and every output file
 * it declares exists. A function that fails must exit its task process with a non-zero status. Its standard output then
 * becomes the node's error message. The executor never reads file contents, so their formats belong to the frontend and
 * its runner.
 *
 * Strings. Strings passed in are copied. Strings returned are owned by the executor and stay valid until it is
 * deleted, unless documented otherwise. */

#include <stdint.h>

#include "taskvine.h"
#include "vine_graph_vault.h"

/* State of a run, returned by vine_graph_executor_wait. */
typedef enum {
	VINE_GRAPH_RUNNING = 0, /* Submitted nodes or requested fetches remain. Call vine_graph_executor_wait again. */
	VINE_GRAPH_DONE,	/* Every submitted node completed or failed, and every requested fetch is available. */
	VINE_GRAPH_FAILED	/* The executor cannot continue. vine_graph_executor_get_error explains why. */
} vine_graph_status_t;

/* State of a node, returned by vine_graph_executor_get_node_state. */
typedef enum {
	VINE_GRAPH_STATE_WAITING = 0, /* Not submitted, or submitted and not finished. */
	VINE_GRAPH_STATE_COMPLETED,   /* Its function succeeded, and its outputs exist or can be recomputed. */
	VINE_GRAPH_STATE_FAILED	      /* It cannot complete, or its outputs cannot be restored. */
} vine_graph_state_t;

/* Why a node that is a failure source failed. */
typedef enum {
	VINE_GRAPH_FAILURE_NONE = 0,  /* The node did not fail. */
	VINE_GRAPH_FAILURE_FUNCTION,  /* Its function raised an exception or exited with an error status. */
	VINE_GRAPH_FAILURE_SIGNAL,    /* Its function was killed by a signal. */
	VINE_GRAPH_FAILURE_WORKERS,   /* It lost its Worker at the last try its retries allow, as when it exceeds the memory of Workers. */
	VINE_GRAPH_FAILURE_INPUT,     /* An input at the Manager is missing. */
	VINE_GRAPH_FAILURE_RETRIES,   /* More attempts failed for other reasons than max-retries allows. */
	VINE_GRAPH_FAILURE_CANCELLED, /* The frontend cancelled it. */
	VINE_GRAPH_FAILURE_SUBMIT,    /* Its task could not be created or submitted. */
	VINE_GRAPH_FAILURE_RESOURCES, /* It used more than it requested: a command of a profile with memory exited with
				       * status 137, as after a SIGKILL, or TaskVine reported it exhausted its resources or
				       * its sandbox. */
	VINE_GRAPH_FAILURE_TIMEOUT,   /* It ran longer than the time limit of its profile. */
	VINE_GRAPH_FAILURE_EXPAND     /* The frontend could not decide the inputs of an open node (vine_graph_executor_fail()). */
} vine_graph_failure_t;

/* Failures of a node's own task that the retries of its profile cover, as bits of vine_graph_profile.retry, besides a
 * function whose runner exits with VINE_GRAPH_RETRY_STATUS, which always counts: a time limit that passed, a use of
 * more than it requested, and a command's exit status other than zero. */
#define VINE_GRAPH_RETRY_TIMEOUT 1
#define VINE_GRAPH_RETRY_RESOURCES 2
#define VINE_GRAPH_RETRY_COMMAND 4

/* The exit status with which a function runner says that the function's failure is one its profile retries, because
 * it matched what the frontend retries. Any other non-zero status fails the node at once. */
#define VINE_GRAPH_RETRY_STATUS 75

/* An opaque executor. */
struct vine_graph_executor;

/* The workers connected to an executor's Manager and their resources. Each core runs one node of one core at a time.
 * The largest values are each the largest of any connected worker, which need not be one worker. */
struct vine_graph_capacity {
	int64_t workers;	/* workers connected */
	int64_t cores;		/* cores of those workers */
	int64_t largest;	/* cores of the largest of them, or zero without workers */
	int64_t memory;		/* MB of memory of those workers */
	int64_t gpus;		/* GPUs of those workers */
	int64_t largest_memory; /* MB of memory of the largest of them, or zero without workers */
	int64_t largest_gpus;	/* GPUs of the largest of them, or zero */
};

/* What the task of a node requests. Zeros request one core and nothing else. */
struct vine_graph_profile {
	int cores;	    /* cores, or library slots of a function call, or 0 for one */
	int64_t memory;	    /* MB of memory the task requests, or 0 for none */
	int gpus;	    /* GPUs the task requests, or 0 for none; a task without GPUs sees CUDA_VISIBLE_DEVICES empty */
	int64_t time_limit; /* seconds the task may run, or 0 for no limit; a task past it fails as TIMEOUT */
	int retries;	    /* new attempts after failures of the task itself that retry covers, 0 for none; when not 0, each
			     * attempt also fails as WORKERS once it loses its Worker after that many more tries, and otherwise
			     * a task runs again after a lost Worker without limit */
	int retry;	    /* VINE_GRAPH_RETRY_* bits: which failures of the task itself the retries cover */
};

/* Something that a node reads: an output of another node, a file, or bytes. Exactly one of node, file, and data is set. */
struct vine_graph_input {
	uint64_t node;	       /* a node submitted before, or 0 */
	int output;	       /* which of its outputs, counted from 0 */
	uint64_t file;	       /* an id from vine_graph_executor_add_file(), or 0 */
	const char *data;      /* bytes that go to the Worker with the task, or NULL */
	size_t length;	       /* how many */
	const char *task_path; /* the name in the sandbox, or NULL to only wait until it exists */
};

/* Flags of a task. */
#define VINE_GRAPH_TASK_STANDALONE 1 /* The command is a runner of functions (see the runner contract). */
#define VINE_GRAPH_TASK_CLIENT 2     /* The frontend does something itself before the node runs, and then submits it again. */
#define VINE_GRAPH_TASK_WANTED 4     /* Keep its outputs until it is dropped, whatever reads them. */

/* What a node runs. Zero is the default of every member, so a task of zeros calls the function of the library on one
 * core, and a frontend that clears the whole structure first stays right when members are added. */
struct vine_graph_task {
	const char *name;		   /* for messages, or NULL */
	const char *command;		   /* a shell command, or NULL to call the function of the library */
	struct vine_graph_profile profile; /* what it requests */
	int flags;			   /* VINE_GRAPH_TASK_* bits */
	int output_count;		   /* files that it writes */
	const char *const *outputs;	   /* their names in the sandbox */
	int input_count;		   /* files that it reads */
	const struct vine_graph_input *inputs;
	const char *const *adopt; /* for each output a local file that is the output already, so nothing runs, or NULL;
				   * the files must stay until the executor is deleted */
};

/* How far durability lags behind completions. An output is anchored when it has a copy in the vault, at the Manager.
 * Until then, or until its readers no longer need it and it is released, its loss makes its producer run again. Rates and the lag are measured over the last complete window of a few seconds. Large outputs are
 * those the vault receives over connections of their own, above 64 KiB. */
struct vine_graph_durability {
	int64_t exposed;       /* outputs of completed nodes that are neither anchored nor released */
	int64_t pending;       /* outputs queued for the vault or being received */
	double output_rate;    /* outputs per second that completed and needed the vault */
	double lag;	       /* mean seconds an output stayed exposed, from the mean exposed count by Little's law */
	double large_rate;     /* large outputs per second that completed and needed the vault */
	double large_capacity; /* large outputs per second the vault anchored while others waited, or 0 if not measured */
	int64_t cut;	       /* generations per anchored band of large outputs, or 0 while every output is anchored */
};

/* Create an executor whose nodes call function_name in the library library_name. It keeps copies of outputs in directory,
 * an existing one of its own, and listens for them on a port of the range, or of the default range if both ends are zero.
 * Return NULL on failure. */
struct vine_graph_executor *vine_graph_executor_create(struct vine_manager *manager, const char *library_name, const char *function_name, const char *directory, int low_port, int high_port);

/* End the run: cancel its tasks and undeclare every file it declared. Local files the frontend provided are left in
 * place. Every later call does nothing and returns failure, so a thread that still holds the executor does no harm. Only
 * the thread that calls vine_graph_executor_wait() may stop it, or any thread once that one ended. */
void vine_graph_executor_stop(struct vine_graph_executor *e);

/* Stop an executor that still runs, and free it. No thread may use it anymore. */
void vine_graph_executor_delete(struct vine_graph_executor *e);

/* Apply one setting. Return zero, or -1 for an unknown name or invalid value, which
 * vine_graph_executor_check_setting explains.
 * task-priority-mode     Order of ready nodes: largest-input-first (default), depth-first, or fifo.
 * max-retries            Failed attempts allowed per node for infrastructure failures (default 5). A lost
 *                        Worker is not one, see the retries of a profile.
 * release-outputs        1 (default) prunes a node's outputs once every reader is durable (the release rule), and 0
 *                        keeps every output of the run, as for a frontend that may add readers of any node later.
 *                        Unlike a wanted node, it does not anchor outputs off the checkpoint cut.
 * release-rule           When a reader lets go of what it read: durable (default) once it failed, or completed and
 *                        its own outputs are in the vault or released, so a lost output never needs a released one,
 *                        or done once it failed or completed, as runtimes that count references do. Under done a
 *                        lost output may need released outputs, which then run again. A released output leaves the
 *                        vault too, under either rule.
 * checkpoint-outputs     1 (default) checkpoints outputs into the vault in the background, and 0 checkpoints none,
 *                        so the vault receives only the outputs that the frontend fetches.
 * checkpoint-sync        0 (default) starts a node's readers when its task completes. 1 is write-through, a baseline
 *                        for experiments: the readers start only once the vault holds every output of the node,
 *                        every output is queued whatever checkpoint-cut says, and none waits for checkpoint-yield.
 *                        A lost output that the vault does not hold yet makes its node run again while its readers
 *                        wait. While the vault is full, or for an output that its Worker cannot send, the readers
 *                        start as with 0 and the user is told once. Releases and fetches are unchanged, and
 *                        with checkpoint-outputs 0 it does nothing.
 * checkpoint-rate-limit  Bytes per second of outputs whose checkpoints may start, as a token bucket that holds at
 *                        most one second of the limit, or 0 (default) for no limit. A checkpoint starts while the
 *                        bucket holds anything and takes the size of its output, so the bytes of the checkpoints
 *                        that start follow the limit over times long against one output. It bounds small and large
 *                        outputs together, and never an output that the frontend fetches.
 * checkpoint-cut         Anchoring of large outputs: auto (default) anchors every output while the vault keeps up,
 *                        and only the outputs on the boundaries of bands of generations while large outputs complete
 *                        faster than it anchors them, with bands just wide enough for it to keep up. 0 anchors every
 *                        output, and k anchors the boundaries of bands of k generations. Small outputs are always
 *                        anchored. A lost output then recomputes at most a band, never a longer chain. The bands of
 *                        auto are powers of two, from 2 to 32 generations, so the boundaries of a wider band are
 *                        boundaries of every narrower one. A node is judged when its task completes, and again when
 *                        the frontend wants it. A wanted node is on the boundary.
 * checkpoint-yield       Seconds a large output's checkpoint waits, once, while the node has children whose tasks run
 *                        and read it from the Worker that also sends the checkpoint (default 10, 0 disables it). An
 *                        output the frontend fetches never waits.
 * vault-disk-limit       GB of copies that the vault keeps, in memory and on disk, or 0 (default) for no limit. A full
 *                        vault takes no more checkpoints, but still every output that the frontend fetches.
 * vault-memory-limit     The part of that limit in GB for outputs of at most 64 KiB in memory. Further ones go to disk,
 *                        as all do with 0 (default). */
int vine_graph_executor_tune(struct vine_graph_executor *e, const char *name, const char *value);

/* Return NULL if vine_graph_executor_tune would accept a setting, or a static string that explains what the setting
 * accepts. A frontend reports it, and one that also runs tasks without an executor, such as for debugging, checks
 * settings by the same rules. */
const char *vine_graph_executor_check_setting(const char *name, const char *value);

/* Flags of a file that the frontend provides. Zero is a local file that tasks read and nobody deletes. */
#define VINE_GRAPH_FILE_URL 1	 /* The path is a URL of http, https, ftp, file, or root (XRootD), which Workers fetch. */
#define VINE_GRAPH_FILE_OWNED 2	 /* The executor deletes the file once nothing needs it. */
#define VINE_GRAPH_FILE_SHARED 4 /* The caller declared the same path to the Manager too, and both mean one file. */

/* Return the id of a local file or URL that nodes may read, or zero for no path. The same path with the same flags has
 * the same id. A local file must stay readable while a node may run that reads it, since its loss fails the node. */
uint64_t vine_graph_executor_add_file(struct vine_graph_executor *e, const char *path, int flags);

/* Let go of a file that no node submitted later reads. It goes once no node that may still run reads it. Return one
 * while some node does, and zero once none does. Adding the path again meanwhile takes the file back. */
int vine_graph_executor_drop_file(struct vine_graph_executor *e, uint64_t file);

/* Return the id of a new node, or zero. It says nothing to the run before it is submitted. */
uint64_t vine_graph_executor_new_node(struct vine_graph_executor *e);

/* Submit a node, which copies everything t points to. The node runs once every node that it reads has completed. The
 * whole submission is taken or none of it, and the run links nodes in the order they were submitted. A second
 * submission of a node does nothing, except that it closes a client node. It then adds its inputs to those of the first,
 * runs what its task says like any other node, and may read nodes that were submitted after the first, but none that
 * reads the node itself. Return zero, or -1 for an unknown node, an input that names no submitted node or file, or when
 * there is no memory. Everything that turns out later to be wrong with a task fails its node as SUBMIT. */
int vine_graph_executor_submit(struct vine_graph_executor *e, uint64_t node, const struct vine_graph_task *t);

/* Release nothing while a batch of nodes that read each other is submitted, so a node whose readers so far are done stays
 * for the readers that follow. Each hold needs one resume after the batch. Return zero, or -1 when there is no memory. */
int vine_graph_executor_hold_releases(struct vine_graph_executor *e);
int vine_graph_executor_resume_releases(struct vine_graph_executor *e);

/* Cancel a submitted node that did not finish: its task stops, and it fails with every node that depends on it. Return
 * zero, or -1 for an unknown node. */
int vine_graph_executor_cancel(struct vine_graph_executor *e, uint64_t node);

/* Let go of a node: no later call names it. One that was not submitted goes at once. A node that waits or runs
 * still runs, and everything that the executor holds for it goes once nothing in the run needs it. Return zero, or -1 for
 * an unknown node. */
int vine_graph_executor_drop(struct vine_graph_executor *e, uint64_t node);

/* Say whether the outputs of a node are kept until it is dropped, whatever reads them. Without this, the outputs of a
 * node that others read are released once they are no longer needed. Return zero, or -1 for an unknown node. */
int vine_graph_executor_keep(struct vine_graph_executor *e, uint64_t node, int keep);

/* Bring an output of a node to the Manager: with priority over checkpoints,
 * beyond the limits of the vault, and by running the node again when the output was released or lost. Return zero, or
 * -1 for an unknown node. */
int vine_graph_executor_fetch(struct vine_graph_executor *e, uint64_t node, int output);

/* Fail a client node whose step of the frontend failed, with a message that says why, instead of submitting it again. It
 * does nothing to any other node. Return zero, or -1 for an unknown node. */
int vine_graph_executor_fail(struct vine_graph_executor *e, uint64_t node, const char *message);

/* Return the next output whose fetch made it readable since the last call, as its node id * 65536 + its position, or
 * zero when none did. The calls below name outputs the same way. A requested output is
 * always reported, here or by vine_graph_executor_next_fetch_failed(), unless its node is released before. Its
 * bytes, when the Manager holds them in memory, are then available from vine_graph_executor_get_local_data(), and its
 * path from vine_graph_executor_get_local_path(), while the node is not released. */
uint64_t vine_graph_executor_next_fetched(struct vine_graph_executor *e);

/* Return the next file whose fetch failed, or zero when none did: its Worker cannot send it, such as a directory that
 * holds an entry the Worker cannot read, or its producer failed and the file exists nowhere.
 * Such a fetch is not tried again: another call of vine_graph_executor_fetch() tries again, which succeeds once
 * the producer has run again and written a file its Worker can send. */
uint64_t vine_graph_executor_next_fetch_failed(struct vine_graph_executor *e);

/* Return the next node that waits because its profile requests more cores, memory, or GPUs than the largest connected
 * Worker has, or zero when none does. A node is reported once, after two checks seconds apart found its task, a
 * restore of its outputs included, waiting while every connected Worker was too small for it. It keeps waiting for a
 * larger Worker. Without Workers, nodes wait unreported. */
uint64_t vine_graph_executor_next_unfit(struct vine_graph_executor *e);

/* Set data and length to the bytes of a fetched node output that the Manager holds in memory, a small result,
 * and return one. Return zero, and set data to NULL, when the Manager holds no copy of the file in memory, which
 * vine_graph_executor_get_local_path() then provides. The bytes stay valid until the next call into the executor, so
 * the caller copies them at once. Reading them never writes the file. */
int vine_graph_executor_get_local_data(struct vine_graph_executor *e, uint64_t file_id, const char **data, int64_t *length);

/* Return non-zero if the owner may execute a fetched node output that the Manager holds in memory. */
int vine_graph_executor_is_executable(struct vine_graph_executor *e, uint64_t file_id);

/* Return a readable local path of a file, or NULL while none is available. A provided file is at its source path. A
 * node output is available once fetched, and its path stays valid while its node is not released. An output in
 * memory has no path (see vine_graph_executor_get_local_data()). */
const char *vine_graph_executor_get_local_path(struct vine_graph_executor *e, uint64_t file_id);

/* Advance the run and return its state. The wait ends once a node finished or a requested fetch became available, or
 * after about timeout seconds, or at a wake. It runs the Manager for that time even when nothing remains, so Workers
 * that connect and restores are handled while the run is idle. More nodes may be submitted after DONE, and the
 * run continues with the next wait. */
vine_graph_status_t vine_graph_executor_wait(struct vine_graph_executor *e, int timeout);

/* End a wait that runs in another thread soon, so that thread can do something else. */
void vine_graph_executor_wake(struct vine_graph_executor *e);

/* Return the next node that completed or failed since the last call, or zero when none did. A completed node whose
 * outputs later cannot be restored is reported again as failed. */
uint64_t vine_graph_executor_next_finished(struct vine_graph_executor *e);
/* Return the state of a node. */
vine_graph_state_t vine_graph_executor_get_node_state(struct vine_graph_executor *e, uint64_t node_id);
/* Return the node whose own failure made this node fail, which is the node itself or one it depends on, or zero
 * when the node did not fail. */
uint64_t vine_graph_executor_get_failure_source(struct vine_graph_executor *e, uint64_t node_id);
/* Return why the failure source of a failed node failed, or NULL when the node did not fail. */
const char *vine_graph_executor_get_node_error(struct vine_graph_executor *e, uint64_t node_id);
/* Return the kind of failure of the failure source of a failed node, or VINE_GRAPH_FAILURE_NONE when the node did not
 * fail. */
vine_graph_failure_t vine_graph_executor_get_node_failure(struct vine_graph_executor *e, uint64_t node_id);

/* Return the exit status of the command whose failure made a command node, or a node that depends on it, fail, or -1
 * when the failure source is not a command that exited with an error status. A command that failed as
 * VINE_GRAPH_FAILURE_RESOURCES by its status 137 reports it too. */
int vine_graph_executor_get_node_exit_code(struct vine_graph_executor *e, uint64_t node_id);

/* Return why the run failed as a whole, or NULL. */
const char *vine_graph_executor_get_error(const struct vine_graph_executor *e);
/* Return the time from the first dispatch to the last retrieval of node tasks, in microseconds. */
uint64_t vine_graph_executor_get_makespan_us(const struct vine_graph_executor *e);
/* Return how many tasks recomputed outputs of completed nodes in this run. */
uint64_t vine_graph_executor_get_completed_recovery_tasks(const struct vine_graph_executor *e);
/* Return the workers connected now and their cores, at O(workers), or zeros for a NULL executor. */
struct vine_graph_capacity vine_graph_executor_get_capacity(struct vine_graph_executor *e);
/* Return what the vault holds, or zeros for a NULL executor. */
struct vine_graph_vault_stats vine_graph_executor_get_vault(struct vine_graph_executor *e);
/* Return how far durability lags behind completions, at O(1), or zeros for a NULL executor. */
struct vine_graph_durability vine_graph_executor_get_durability(const struct vine_graph_executor *e);

/* Remove dropped nodes that are removable, and the dropped parents that their removal makes removable in turn, taking
 * at most limit queued entries. Return the number of entries still queued, zero when none is. */
int vine_graph_executor_remove_dropped(struct vine_graph_executor *e, int limit);
/* Return the next node removed since the last call, or zero when none was. The frontend forgets it then. */
uint64_t vine_graph_executor_next_removed(struct vine_graph_executor *e);

#endif // VINE_GRAPH_EXECUTOR_H
