#ifndef VINE_GRAPH_EXECUTOR_H
#define VINE_GRAPH_EXECUTOR_H

/* Execute one workflow graph on a TaskVine Manager. This is the interface of every workflow frontend, whatever its
 * language, and the executor owns everything that is true about a node once it was submitted. A frontend says what a
 * node runs and which files it reads and writes, turns its values into bytes and back, and waits. The executor declares
 * the files, runs the nodes, tries them again, decides how each ended, releases intermediate data, copies it to the
 * Manager, and brings what is asked for.
 *
 * A frontend in short.
 *
 *     struct vine_graph_options options = {0};
 *     options.low_port = options.high_port = 9123;
 *     e = vine_graph_executor_open(&options);
 *     start a thread that calls vine_graph_executor_run(e);
 *     node = vine_graph_executor_new_node(e);
 *     vine_graph_executor_submit(e, node, &task);
 *     w = vine_graph_executor_watch(e, 0);
 *     vine_graph_watch_add(w, node);
 *     while (vine_graph_watch_next(w, 1000, &node) == VINE_GRAPH_WAIT_TIMEOUT) look whether to stop;
 *     do how = vine_graph_executor_read(e, node, 0, VINE_GRAPH_READ_KEEP, 1000, &data);
 *     while (how == VINE_GRAPH_WAIT_TIMEOUT), and look whether to stop;
 *     if (how == VINE_GRAPH_WAIT_DONE) use data and call vine_graph_data_free(&data);
 *     if (how == VINE_GRAPH_WAIT_FAILED) vine_graph_executor_get_failure(e, node, &failure);
 *
 *     vine_graph_watch_delete(w);
 *     vine_graph_executor_drop(e, node);
 *     vine_graph_executor_stop(e);
 *     join the thread;
 *     vine_graph_executor_delete(e);
 *
 * The program vine_graph/src/examples/vine_graph_example.c is a whole frontend.
 *
 * Threads. vine_graph_executor_run() belongs to one thread, any one, which it keeps until the executor is stopped, and
 * which alone uses the Manager meanwhile. Every other call may come from any thread at any time, and successive calls
 * of one logical thread may come from different threads of the system, since nothing is kept per thread. A call that
 * has no timeout takes a few microseconds and never waits for the Manager.
 *
 * Waiting. A call with a timeout in milliseconds ends when what it waits for happened, when the time passed, when the
 * run is over, or when its thread got a signal, and says which (vine_graph_wait_t). At a timeout or a signal the
 * frontend looks at whatever its runtime wants it to look at and calls again. A runtime that cannot interrupt a thread
 * in C waits in slices as short as it wants to react, or uses vine_graph_watch_get_fd(). The timeout 0 only looks, for
 * which a read of a node that ended and the statistics wait the moment that the run thread takes to answer, at most a
 * second. The executor handles no signal, installs no handler, and never ends the process. The child of a fork shares
 * nothing with the run, so there every call does nothing and returns failure at once.
 *
 * Ids. Nodes are numbers that the executor gives, starting from one. Zero means failure. They are valid only
 * for the executor that gave them, and they are never used again.
 *
 * Nodes. A frontend takes a number with vine_graph_executor_new_node() and then submits what the node runs. A node
 * reads only outputs of nodes submitted before it, which keeps the graph acyclic, and the graph may grow as long as the
 * executor runs. One node is one task. A node ends once, as COMPLETED, FAILED, or CANCELLED, and that never changes
 * afterwards. The frontend drops a node that it no longer names. A dropped node still runs, and it goes once nothing in
 * the run needs it, which frees its memory in a long run.
 *
 * Outputs. What a node writes stays on Workers, is copied to the Manager in the background, is released once every
 * submitted node that reads it no longer needs it. A lost output is computed again as soon as its Worker is gone if an
 * unfinished node reads it, and otherwise when something asks for it. A node submitted later may still read a released
 * output, which is then computed again, and so may the frontend. While the frontend holds the node, its outputs are kept
 * when no node read them yet, or when it asked to keep them.
 *
 * Failures. A node fails when its task fails by itself and has no retries left, when a file that only the frontend has
 * is gone, or when its task fails more often than max-retries for other reasons. Any other node fails exactly when it
 * needs an output of a failed node that exists nowhere, and it names the node whose own failure explains it. Other
 * nodes go on, including those that read only outputs of a failed node that still exist. The run as a whole fails only
 * when nothing can run anymore, as when the library cannot start on any Worker. A completed node whose output was lost
 * and cannot be made again stays COMPLETED, and reading the output fails.
 *
 * Runners. There are three ways to run a node, and one graph may mix them. In each, the task starts in an empty
 * directory of its own on the Worker, which holds the inputs of the node under the names that the submission gave them,
 * and must leave there every output under its name. A name may hold a slash, and its directories are then made for an
 * input. An input may be read only, a file keeps its permission to be executed, and bytes have it. A node succeeds when
 * its task exited with status 0 and every output exists, and the outputs of an attempt that failed are never used. All
 * that the task wrote to its standard output and standard error becomes the message of a failure, and is dropped
 * otherwise.
 *
 * 1. A command of the user, which is a shell script. What it prints to its standard output is the first output of the
 *    node, so the message of a failure holds only its standard error. A status other than 0 fails the node as COMMAND with
 *    that exit code, and so does a script that succeeds without writing the other outputs, with the status 1. The frontend
 *    quotes the text that it puts into the script.
 * 2. A program that runs functions of the frontend, such as the frontend's own executable started as a worker. The node
 *    has a command line too, with VINE_GRAPH_TASK_RUNNER. The program, and bytes that say which function to call with
 *    what, are inputs of the node, as in "./program --task spec". It needs no library and nothing installed on the
 *    Worker, and it reports as the calls of a library do. It exits with 0 when the function returned and its outputs
 *    are written. It writes the error to standard error and exits with VINE_GRAPH_RETRY_STATUS when the function failed
 *    in a way that should be tried again if the profile has retries left, or with any other status from 1 to 127 when
 *    it should not. Both fail as FUNCTION. A signal that kills it fails the node as SIGNAL.
 * 3. A call of one function of a TaskVine library, which stays loaded on the Worker, so a task starts without starting
 *    a program. The node has no command, and a call that runs is never stopped. Past its time limit or cancelled, it
 *    still keeps its cores until it returns. The library gets the name of the function and no arguments, so what to run
 *    is an input too, under a name on which the frontend and its library agreed. The process of the call exits as a
 *    runner does.
 *
 * A task finds the cores that it requested in the variable CORES, which a program that starts threads should respect, and
 * the memory in MEMORY if it requested any. The names infile and outfile and names that start with .taskvine.,
 * vine-graph-, or cctools-monitor belong to the runtime. vine_graph_name_files() gives none of them to a file, and a
 * frontend may use names with vine-graph- for files of its own.
 *
 * A runner of functions may say more. The last line of its output that starts with VINE_GRAPH_FAILURE_DATA is cut from
 * the message and kept apart for the frontend (vine_graph_failure.data), such as an encoded error value. An output with
 * VINE_GRAPH_RUNNER_BROKEN, followed by the name of the host, a newline, and the reason, says that no function can run
 * on this Worker, and fails the whole run instead of one node after the other.
 *
 * Going on after a crash. With vine_graph_options.resume_path, the directory there keeps what a later run needs when the
 * process of this one dies, however it dies. The later run is the same program, started again with the same directory,
 * which submits its nodes as before. A node that an earlier run completed then completes at its submission, without a
 * task, when its outputs are in the directory or nothing needed them anymore, and an output that is missing is computed
 * again when something reads it. What such a node wrote is what the earlier run computed, also for a function that
 * gives another result each time.
 *
 * The executor knows a node again by its digest, the files and nodes that it reads, and the names of its outputs. The
 * frontend gives the digest with the node (vine_graph_task.digest). It is any string that is the same in every run as
 * long as the node runs the same, and different otherwise. It covers the command, or the code of the function and its
 * arguments, every input that is given as bytes, every file in vine_graph_executor_get_directory(), and for a client
 * node all that its step reads besides its inputs. It says where each input is used, as in "the second argument is the
 * third input", and which part of it, but not what the input holds, since the executor takes care of that. A file that
 * no task reads but that decides what a client node does is an input without a task path. A local file counts as the same
 * while its path, size, and time of change are, a directory while those of its files are, and a URL while its address
 * is. The name and the profile of a node do not count. Equal nodes, such as ten simulations without a seed, are told
 * apart by the order in which they are submitted, so a frontend submits in the same order in every run as far as it
 * can. Nodes that are submitted while the step of a client node is done name that node (vine_graph_task.step), which
 * makes the order of steps irrelevant.
 *
 * A node without a digest runs in every run, and so does every node that reads one. The steps of client nodes are done
 * again in every run, and their second submission completes at once when an earlier run completed it. When the program
 * ended as it should, the frontend calls vine_graph_executor_finish() before vine_graph_executor_stop(), and the
 * directory is emptied unless a node failed. In any other case it stays. Without that option, all of this has no effect.
 *
 * The store. vine_graph_executor_set_store() names a directory that keeps outputs for every program that uses it, until
 * somebody deletes them. A node of VINE_GRAPH_TASK_CACHE whose outputs are there completes without a task, and those of
 * any other such node are written there once they are at the Manager, off the thread of the run. The executor knows the
 * node by the same digest. But a program that runs something else may ask for it, so the order of submission and the
 * step do not count, and equal nodes share one entry. A node is in the store only if it has a digest, reads no URL, whose
 * content may change, and reads only nodes that are in the store too. Any other one runs as usual. A directory that comes
 * from the store serves the program, and a task on a Worker that reads it makes the node run again.
 *
 * Without a Manager the frontend does the steps of its nodes itself. In the step of a node with the flag it takes the
 * outputs from vine_graph_executor_get_entry(), or makes them and gives them to vine_graph_executor_store().
 *
 * Strings and structures. An empty string counts as NULL. What a call is given is copied before it returns. What a
 * call returns through a structure belongs to the caller when a function is named that frees it, and is otherwise valid
 * as said there. A frontend clears a structure before it fills it, since zero is the default of every member, also of
 * those that a later version adds at the end. */

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* What the frontend sees of a node. */
typedef enum {
	VINE_GRAPH_STATE_NEW = 0,   /* Not submitted, or unknown. */
	VINE_GRAPH_STATE_RUNNING,   /* Submitted and not ended. */
	VINE_GRAPH_STATE_COMPLETED, /* Its outputs exist, or can be computed again. */
	VINE_GRAPH_STATE_FAILED,    /* It failed, or it needs something of a node that failed. */
	VINE_GRAPH_STATE_CANCELLED  /* It was cancelled, or it needs something of a node that was cancelled. */
} vine_graph_state_t;

/* Why a node failed by itself. */
typedef enum {
	VINE_GRAPH_FAILURE_NONE = 0,  /* It did not. */
	VINE_GRAPH_FAILURE_FUNCTION,  /* Its function reported an error. */
	VINE_GRAPH_FAILURE_COMMAND,   /* Its command exited with a status other than 0. */
	VINE_GRAPH_FAILURE_SIGNAL,    /* Its function was killed by a signal. */
	VINE_GRAPH_FAILURE_WORKERS,   /* It lost its Worker at the last try its retries allow, as when it exceeds the memory of Workers. */
	VINE_GRAPH_FAILURE_INPUT,     /* A file that it reads is missing at the Manager, or cannot be fetched from its URL. */
	VINE_GRAPH_FAILURE_RETRIES,   /* More attempts failed for other reasons than max-retries allows. */
	VINE_GRAPH_FAILURE_CANCELLED, /* The frontend cancelled it. */
	VINE_GRAPH_FAILURE_SUBMIT,    /* Its task could not be prepared, created, or submitted. */
	VINE_GRAPH_FAILURE_RESOURCES, /* It used more than it requested: the task of a profile with memory was killed, as by the
				       * out of memory killer, or TaskVine reported that it exhausted its resources or its
				       * sandbox. */
	VINE_GRAPH_FAILURE_TIMEOUT,   /* It ran longer than the time limit of its profile. */
	VINE_GRAPH_FAILURE_STEP,      /* The step of a client node failed, or a result that it reads could not be brought. */
	VINE_GRAPH_FAILURE_OUTPUT     /* It completed, but its Worker cannot send an output, such as a directory with an entry
				       * that nobody can read. */
} vine_graph_failure_t;

/* Failures of a node's own task, as bits of vine_graph_profile.retry. */
#define VINE_GRAPH_RETRY_TIMEOUT 1   /* It ran longer than its time limit. */
#define VINE_GRAPH_RETRY_RESOURCES 2 /* It used more than it requested. */
#define VINE_GRAPH_RETRY_COMMAND 4   /* Its command exited with a status other than zero. */
#define VINE_GRAPH_RETRY_FUNCTION 8  /* Its function failed, and the runner exited with VINE_GRAPH_RETRY_STATUS. */

/* What the runner of a function says to the executor (see the runners above). */
#define VINE_GRAPH_RETRY_STATUS 75
#define VINE_GRAPH_FAILURE_DATA "vine-graph-exception "
#define VINE_GRAPH_RUNNER_BROKEN "vine-graph-library-could-not-start "

/* How a call with a timeout ended. */
typedef enum {
	VINE_GRAPH_WAIT_TIMEOUT = 0, /* Nothing yet: the time passed, or a signal came. Call again. */
	VINE_GRAPH_WAIT_DONE,	     /* It happened. */
	VINE_GRAPH_WAIT_FAILED,	     /* It never will. Only a read ends so, and vine_graph_executor_get_failure() says why. */
	VINE_GRAPH_WAIT_STOPPED	     /* The run is over. vine_graph_executor_get_error() says why, or NULL after a stop. */
} vine_graph_wait_t;

/* A Manager of TaskVine, as taskvine.h declares it. */
struct vine_manager;

/* An opaque executor, and an opaque set of nodes that the frontend waits for. */
struct vine_graph_executor;
struct vine_graph_watch;

/* What the task of a node requests. Zeros request one core and nothing else. */
struct vine_graph_profile {
	int cores;	    /* cores, or library slots of a function call, or 0 for one */
	int64_t memory;	    /* MB of memory the task requests, or 0 for none */
	int gpus;	    /* GPUs the task requests, or 0 for none; a task without GPUs sees CUDA_VISIBLE_DEVICES empty */
	int64_t time_limit; /* seconds the task may run, or 0 for no limit; a task past it fails as TIMEOUT,
			     * which an idle Worker may notice 5 seconds late */
	int retries;	    /* new attempts after failures of the task itself that retry covers, 0 for none; when not 0, each
			     * attempt also fails as WORKERS once it loses its Worker after that many more tries, and otherwise
			     * a task runs again after a lost Worker without limit */
	int retry;	    /* VINE_GRAPH_RETRY_* bits: which failures the retries cover, or 0 for all of these */
};

/* Something that a node reads: an output of another node, bytes, or a file or directory of the frontend.
 *
 * A path that starts with a scheme is a URL of http, https, ftp, file, or root (XRootD), which Workers fetch. Any other
 * one is local, and a relative one counts from the working directory at the submission. One path is one file for the whole
 * run, which is sent to a Worker once, so it must neither change nor go while a node may run that reads it. */
struct vine_graph_input {
	uint64_t node;	       /* a node submitted before, or 0 */
	int output;	       /* which of its outputs, counted from 0 */
	const char *data;      /* bytes that go to the Worker with the task, or NULL */
	size_t length;	       /* how many */
	const char *path;      /* a file or URL, or beside a node or data only what vine_graph_name_files() names it after */
	const char *task_path; /* the name in the sandbox, or NULL to only wait until the node completed, or for a file that the
				* digest counts on and no task reads */
};

/* Flags of a task. */
#define VINE_GRAPH_TASK_RUNNER 1 /* The command runs functions of the frontend (see the runners above). */
#define VINE_GRAPH_TASK_CLIENT 2 /* The frontend does a step of its own for the node (see vine_graph_executor_next_step()). */
#define VINE_GRAPH_TASK_WANTED 4 /* Keep its outputs until it is dropped, whatever reads them. */
#define VINE_GRAPH_TASK_CACHE 8	 /* Take its outputs from the store, and keep them there (see the store above). */

/* What a node runs. Zero is the default of every member, so a task of zeros calls the function of the library on one
 * core. */
struct vine_graph_task {
	const char *name;		   /* for messages, or NULL */
	const char *command;		   /* a script for /bin/sh, or NULL to call the function of the library */
	struct vine_graph_profile profile; /* what it requests */
	int flags;			   /* VINE_GRAPH_TASK_* bits */
	size_t print_limit;		   /* bytes to which the first output of a command is cut, or 0 for all */
	int output_count;		   /* files or directories that it writes */
	const char *const *outputs;	   /* their names in the sandbox */
	int parts;			   /* how many outputs after the first one only repeat parts of it for tasks that need no
					    * more, each under a name that says which part */
	int input_count;		   /* what it reads */
	const struct vine_graph_input *inputs;
	const char *error;  /* why the frontend could not prepare the node, which fails it as SUBMIT, or NULL */
	const char *digest; /* what it runs, by which a later run and the store know it again, or NULL (see going on after a
			     * crash) */
	uint64_t step;	    /* the client node in whose step it is submitted, before that node is submitted again, or 0 */
};

/* Why a node did not complete. The strings never change, and stay valid until the node is dropped that was asked
 * about. */
struct vine_graph_failure {
	uint64_t node;	     /* the node whose own failure explains it, the node itself or one that it depends on */
	const char *name;    /* its name, or NULL */
	int kind;	     /* a vine_graph_failure_t */
	int exit_code;	     /* the exit status of its command, or -1 when that is not why */
	int attempts;	     /* how often it failed by itself, 1 without retries */
	const char *history; /* the kinds of the failures before the last, as in "timeout, function", or NULL */
	const char *message; /* a sentence that says it, as in "it was cancelled", or "its command exited with status 1:" with
			      * what it printed on the lines that follow; never NULL, and without a newline at its end */
	const char *data;    /* what its runner added after VINE_GRAPH_FAILURE_DATA, or NULL */
};

/* How far the nodes are that were submitted, dropped ones included. */
struct vine_graph_progress {
	uint64_t total;
	uint64_t running; /* not ended, whether waiting for others, for a Worker, or running */
	uint64_t completed;
	uint64_t failed;
	uint64_t cancelled;
};

/* An output at the Manager: a small one as bytes, and a larger one, a directory, or one that the store or an earlier run
 * kept as a path. VINE_GRAPH_READ_BYTES asks for bytes in every case but a directory. */
struct vine_graph_data {
	char *bytes;	/* followed by a zero byte that length does not count, or NULL */
	size_t length;	/* how many */
	int executable; /* whether the owner may execute a file that came as bytes */
	char *path;	/* a local file or directory, only to be read, which stays until the node is dropped or the run ends, or
			 * NULL */
	int lasting;	/* whether the path outlives the run, as one of the store or one that a later run reads, so
			 * vine_graph_data_save() copies the file and does not link it */
};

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

/* How far durability lags behind completions. An output is anchored when it has a copy in the vault, at the Manager.
 * Until then, or until its readers no longer need it and it is released, its loss makes its producer run again. Rates
 * and the lag are measured over the last complete window of a few seconds. Large outputs are those the vault receives
 * over connections of their own, above 64 KiB. */
struct vine_graph_durability {
	int64_t exposed;       /* outputs of completed nodes that are neither anchored nor released */
	int64_t pending;       /* outputs queued for the vault or being received */
	double output_rate;    /* outputs per second that completed and needed the vault */
	double lag;	       /* mean seconds an output stayed exposed, from the mean exposed count by Little's law */
	double large_rate;     /* large outputs per second that completed and needed the vault */
	double large_capacity; /* large outputs per second the vault anchored while others waited, or 0 if not measured */
	int64_t cut;	       /* generations per anchored band of large outputs, or 0 while every output is anchored */
};

/* Copies of outputs at the Manager, which are called the vault. */
struct vine_graph_vault_stats {
	int64_t bytes;	      /* Complete copies, in memory and on disk. */
	int64_t memory_bytes; /* The part of them in memory. */
	int64_t reserved;     /* Room for copies on their way, and of removed files not deleted yet. */
	int64_t entries;
	int64_t memory_entries;
	int64_t requests; /* Copies on their way. */

	/* Totals. Each admitted request ends as one of the others, so admitted = requests + stored + failed + removed. */
	int64_t admitted;
	int64_t stored;
	int64_t failed;	 /* With unsendable files. */
	int64_t removed; /* The file was removed before its request ended. */
};

/* What the executor measures of the run. */
struct vine_graph_stats {
	struct vine_graph_capacity capacity;	 /* Workers connected now */
	struct vine_graph_vault_stats vault;	 /* what is copied to the Manager */
	struct vine_graph_durability durability; /* how far that lags behind */
	uint64_t makespan_us;			 /* from the first dispatch to the last retrieval of a node's task */
	uint64_t recovery_tasks;		 /* tasks that computed outputs of completed nodes again */
};

/*************************************************************/
/* The run */
/*************************************************************/

/* The default port of TaskVine, to which Workers connect without further ado. */
#define VINE_GRAPH_DEFAULT_PORT 9123

/* What vine_graph_executor_open() makes a Manager with. Zero is the default of every member. */
struct vine_graph_options {
	int low_port;		       /* the first port of a range from which the Manager and the vault each take one, or 0 for any */
	int high_port;		       /* the last one; a range of one port is that of the Manager, and the vault takes any */
	const char *name;	       /* the name under which Workers find the Manager in the catalog, or NULL */
	int ssl;		       /* talk to Workers over SSL, with the key and certificate below, or with temporary ones */
	const char *ssl_key;	       /* a file in the PEM format, or NULL */
	const char *ssl_cert;	       /* a file in the PEM format, or NULL */
	const char *run_info_path;     /* directory of the logs of runs, or NULL for vine-run-info */
	const char *run_info_template; /* the name of the directory of this run in it, or NULL for the time */
	const char *staging_path;      /* directory for temporary files, or NULL for one in the directory of this run */
	const char *resume_path;       /* directory that lets a later run go on from this one, which is made, or is empty, or
					* comes from an earlier run, and which one run uses at a time, or NULL */
	char error[1024];	       /* filled with why the open failed */
};

/* Open a run: make a Manager and an executor on it, which share their end. Return NULL on failure. Ports are handed to
 * the Manager through the environment of the process, so no other thread should read or change it meanwhile. */
struct vine_graph_executor *vine_graph_executor_open(struct vine_graph_options *options);

/* Return the port to which Workers connect, or 0 without a Manager or once the run ended. */
int vine_graph_executor_get_port(struct vine_graph_executor *e);

/* Return the directory of an open run, where the frontend may put files that tasks read, or NULL. It goes with the run,
 * and a file in it goes before that once it was dropped and no node needs it. */
const char *vine_graph_executor_get_directory(struct vine_graph_executor *e);

/* Create an executor on a Manager that the caller made and deletes. It keeps copies of outputs in directory, an
 * existing one of its own, and listens for them on a port of the range, or of the default range if both ends are zero.
 * Without a manager and a directory there are no Workers, and every node must be a client node, which is how a frontend
 * runs a graph in its own process by the same rules. The Manager is tuned for graphs, which vine_graph_executor_tune()
 * changes. Return NULL on failure. */
struct vine_graph_executor *vine_graph_executor_create(struct vine_manager *manager, const char *directory, int low_port, int high_port);

/* Give the run a library of TaskVine, once, before the first node without a command is submitted, whose task then calls
 * function in it. The task says how an instance starts on a Worker: its name, which no other library of the Manager
 * has, its command, and the files and bytes that it finds in its directory. The instance shares its Worker with the
 * other tasks, runs as many calls at once as the Worker has cores for, and forks a process for each. Return zero, or -1
 * for a second library or an input that is unknown. */
int vine_graph_executor_set_library(struct vine_graph_executor *e, const char *function, const struct vine_graph_task *library);

/* Run the graph until vine_graph_executor_stop(), also while it is empty or failed as a whole, so Workers stay
 * connected and nodes can follow. Then it stops the tasks that still run, whose nodes stay RUNNING for ever, undeclares
 * every file, and ends a Manager that vine_graph_executor_open() made, with its directory. Other files of the frontend
 * stay. */
void vine_graph_executor_run(struct vine_graph_executor *e);

/* Say that the program ended as it should, so no later run goes on from this one. When the run ends, its resume_path is
 * emptied, unless a node failed other than by being cancelled or the run failed as a whole, so that a repaired program
 * can go on from there. Without resume_path it does nothing. */
void vine_graph_executor_finish(struct vine_graph_executor *e);

/* End the run and every wait. Those and all later ones return VINE_GRAPH_WAIT_STOPPED. It does not wait for
 * vine_graph_executor_run() to return, which the frontend does before it deletes a Manager of its own. Afterwards nodes
 * still tell how they ended, and every other call fails. */
void vine_graph_executor_stop(struct vine_graph_executor *e);

/* Free an executor whose run returned or never began, after its watches. No thread may use it anymore. */
void vine_graph_executor_delete(struct vine_graph_executor *e);

/* Return why the run failed as a whole, or NULL. Nothing completes afterwards, and every wait ends at once. The string
 * stays until the executor is deleted. */
const char *vine_graph_executor_get_error(struct vine_graph_executor *e);

/* Apply one setting, before every node that is submitted afterwards. Return NULL, or a static string that says why not, as
 * for an unknown name or an invalid value. Without an executor it only checks. Every name that vine_tune() of taskvine.h
 * knows is a setting too. The others are the following.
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
 * vault-disk-limit       GB of copies that the vault keeps, in memory and on disk (default 1536), or 0 for no limit. A full
 *                        vault takes no more checkpoints, but still every output that the frontend fetches.
 * vault-memory-limit     The part of that limit in GB for outputs of at most 64 KiB in memory (default 1). Further ones go
 *                        to disk, as all do with 0. */
const char *vine_graph_executor_tune(struct vine_graph_executor *e, const char *name, const char *value);

/*************************************************************/
/* Nodes */
/*************************************************************/

/* Return the id of a new node, or zero. The run hears nothing of it before it is submitted. */
uint64_t vine_graph_executor_new_node(struct vine_graph_executor *e);

/* Submit a node. It runs once every node that it reads has completed. The whole submission is taken or none of it, and
 * nodes are linked in the order they were submitted. Submitting a node again does nothing, except for a client node.
 * Return zero, or -1 for an unknown node, an input that names no submitted node, file, or data, or when there is no memory.
 * Everything that turns out later to be wrong with a task fails its node as SUBMIT. */
int vine_graph_executor_submit(struct vine_graph_executor *e, uint64_t node, const struct vine_graph_task *t);

/* Release nothing while a batch of nodes that read each other is submitted, so a node whose readers so far are done
 * stays for the readers that follow. Each hold needs one resume after the batch. Return zero, or -1 when there is no
 * memory. */
int vine_graph_executor_hold_releases(struct vine_graph_executor *e);
int vine_graph_executor_resume_releases(struct vine_graph_executor *e);

/* Cancel a submitted node. It ends as CANCELLED at once, its task is stopped, and every node that depends on it ends
 * alike. Return one, or zero when it had ended already or is unknown. */
int vine_graph_executor_cancel(struct vine_graph_executor *e, uint64_t node);

/* Let go of a node: no later call names it. Return zero, or -1 for an unknown node. */
int vine_graph_executor_drop(struct vine_graph_executor *e, uint64_t node);

/* Let go of a file or URL that no node submitted later reads, which a long run with many of them needs. It goes once no
 * node that may still run reads it. */
void vine_graph_executor_drop_file(struct vine_graph_executor *e, const char *path);

/*************************************************************/
/* Steps of the frontend */
/*************************************************************/

/* A client node, submitted with VINE_GRAPH_TASK_CLIENT, stands for something that the frontend does itself, at the
 * Manager, once the outputs that the node reads were brought there: decide which nodes come next, write a result
 * somewhere, or run a function in its own process. When it is ready, its id is handed out here once, to one caller, the
 * lowest id first. The frontend reads the inputs with vine_graph_executor_read() and no flags, which answers at once, and
 * then ends the step with vine_graph_executor_end_step(), or submits the node again.
 *
 * A second submission adds its inputs to those of the first, and may read nodes that were submitted after the first,
 * but none that reads the node itself. Without VINE_GRAPH_TASK_CLIENT the node then runs its command or the library
 * like any other, with the name and the outputs that the first submission gave it. With it, another step follows once
 * the new inputs are there.
 *
 * A client node is handed out one last time, with ended set, once it completed, failed, or was cancelled, so the
 * frontend can forget what it keeps for it. A node that a second submission turned into a task is not. Steps that were
 * ended are taken in before the next is handed out, so one thread that does every step does them in the order of their
 * ids as far as they are ready. This wait alone does not end early at a signal. */
vine_graph_wait_t vine_graph_executor_next_step(struct vine_graph_executor *e, int timeout_ms, uint64_t *node, int *ended);

/* End the step of a client node. With VINE_GRAPH_FAILURE_NONE the node completes, unless it has outputs, which only a
 * task can write. Otherwise it failed as the kind says, with a message as a runner would write it, its exit code with
 * COMMAND, and VINE_GRAPH_RETRY_STATUS as its exit code when it should be tried again. It is then retried as its
 * profile says, which hands out the step again, or fails. Return zero, or -1 for an unknown node. */
int vine_graph_executor_end_step(struct vine_graph_executor *e, uint64_t node, vine_graph_failure_t failure, int exit_code, const char *message);

/*************************************************************/
/* How nodes ended, and what they wrote */
/*************************************************************/

/* Return what is known of a node at this moment. */
vine_graph_state_t vine_graph_executor_get_state(struct vine_graph_executor *e, uint64_t node);

/* Fill f with why a node did not complete, or, once a read of it failed, why an output of a completed node cannot be
 * read. Return zero, or -1 when nothing failed. */
int vine_graph_executor_get_failure(struct vine_graph_executor *e, uint64_t node, struct vine_graph_failure *f);

/* Keep the outputs of nodes with VINE_GRAPH_TASK_CACHE in a directory, which is made when it is missing. Called at most
 * once, before any submission, also for an executor without a Manager. Return zero or an errno. */
int vine_graph_executor_set_store(struct vine_graph_executor *e, const char *path);

/* Return the directory of the entry that the store has for a task, which the caller frees, or NULL. It holds the first
 * output as 0, and the outputs after the parts as 1 and so on. When it lacks a part, the submission counts as one that the
 * store does not know, unless the caller first adds the part under its name, with a rename. */
char *vine_graph_executor_look_up(struct vine_graph_executor *e, const struct vine_graph_task *t);

/* Return the same for a submitted node, or NULL if the store did not know it then. */
char *vine_graph_executor_get_entry(struct vine_graph_executor *e, uint64_t node);

/* Write local files or directories as the outputs of a node to the store, for a node whose step made them. Return zero,
 * also when there is an entry already, or an errno, which is EINVAL for a node that the store does not take. */
int vine_graph_executor_store(struct vine_graph_executor *e, uint64_t node, const char *const *outputs, int output_count);

/* What the store did for a run. */
struct vine_graph_store_stats {
	uint64_t hits;	   /* nodes that it knew */
	uint64_t stored;   /* entries written */
	uint64_t uncached; /* nodes with the flag that it does not take */
};
struct vine_graph_store_stats vine_graph_executor_get_store_stats(struct vine_graph_executor *e);

/* Return a text that changes when a local file changes, or any file of a directory, which the caller frees. A digest uses
 * it for files that a node reads without naming them, such as those of a library. */
char *vine_graph_stamp_file(const char *path);

/* Return how far the nodes are, at O(1). */
struct vine_graph_progress vine_graph_executor_get_progress(struct vine_graph_executor *e);

/* Draw a progress bar while the watch waits, when standard output is a terminal. It shows the nodes that did not end
 * when the watch was made and those submitted since. */
#define VINE_GRAPH_WATCH_PROGRESS_BAR 1

/* Create an empty watch, or return NULL. One thread at a time waits on a watch, and any may add to it. flags holds
 * VINE_GRAPH_WATCH_* bits. */
struct vine_graph_watch *vine_graph_executor_watch(struct vine_graph_executor *e, int flags);

/* Wait for a submitted node too. A node that ended already is handed out at once, and one that was added twice is
 * handed out twice. Return zero, or -1 for an unknown node. */
int vine_graph_watch_add(struct vine_graph_watch *w, uint64_t node);

/* Hand out the next node of a watch that ended, in the order they ended, once each. After the end of the run it first
 * hands out those that ended before. Node is zero unless the call returns DONE. */
vine_graph_wait_t vine_graph_watch_next(struct vine_graph_watch *w, int timeout_ms, uint64_t *node);

/* Return a file descriptor that is readable when vine_graph_watch_next() may have something to say, so a runtime can wait
 * for many watches in an event loop of its own and needs no thread for each. It calls vine_graph_watch_next() with the
 * timeout 0 until that returns VINE_GRAPH_WAIT_TIMEOUT, and only then waits for the descriptor. That one belongs to the
 * watch, so nobody else reads or closes it. Return -1 when the system has none left. */
int vine_graph_watch_get_fd(const struct vine_graph_watch *w);

/* Free a watch, before its executor is deleted. */
void vine_graph_watch_delete(struct vine_graph_watch *w);

/* Wait until every submitted node ended, and the store has what it gets of them. */
vine_graph_wait_t vine_graph_executor_drain(struct vine_graph_executor *e, int timeout_ms);

/* Flags of a read. */
#define VINE_GRAPH_READ_KEEP 1	/* Keep the outputs of the node until it is dropped, since they may be asked for again. */
#define VINE_GRAPH_READ_BYTES 2 /* Return a file as bytes whatever its size. A directory still comes as a path. */

/* Bring an output of a node to the Manager and return it, also of a node that did not end yet. It goes ahead of every
 * other copy and beyond the limits of the vault, and the node runs again when the output was released or lost. A read
 * that timed out goes on, also one with the timeout 0, and the next one finds what it brought, for which the node is kept
 * as with VINE_GRAPH_READ_KEEP. The caller frees what DONE returns in d with vine_graph_data_free(), and d is empty
 * otherwise. */
vine_graph_wait_t vine_graph_executor_read(struct vine_graph_executor *e, uint64_t node, int output, int flags, int timeout_ms, struct vine_graph_data *d);

/* Put what a read returned at a local path of the caller's choice, and return zero or an errno. Directories on the way
 * are made. A file is linked where that works and copied otherwise, as a lasting one is, and replaces a file that is
 * there. A directory takes a path that does not exist yet. */
int vine_graph_data_save(const struct vine_graph_data *saved, const char *path);

/* Free what a read returned, and empty it. */
void vine_graph_data_free(struct vine_graph_data *d);

/* Choose the names of the files that a node reads, before its command is made from them and the node is submitted, which
 * depend on no other node. Each input with a path and no task_path gets one. It is the last part of the path, so a tool
 * finds an index next to its data, or a numbered name when that is missing, when several files have it, when the runtime
 * uses it or the node writes it, or when a command would take it for an option. A task_path stays, as a name that the user
 * chose. Return zero, with the memory of the names in text, or -1 when a task_path cannot be used, with the end of a
 * sentence in text that starts with the node. The caller frees text, the names after the submission. Inputs with names of
 * the frontend's own, which start with vine-graph-, are added afterwards. */
int vine_graph_name_files(struct vine_graph_input *inputs, int count, const char *const *outputs, int output_count, char **text);

/* Return the owned script that a node with a command and these outputs runs, for a frontend that runs a command itself in
 * the step of a client node. */
char *vine_graph_command_text(const char *command, const char *const *outputs, int output_count, size_t print_limit);

/* Fill s with what the executor measures, which may take long while the run thread receives a file from a Worker that
 * hangs. */
vine_graph_wait_t vine_graph_executor_get_stats(struct vine_graph_executor *e, int timeout_ms, struct vine_graph_stats *s);

#ifdef __cplusplus
}
#endif

#endif // VINE_GRAPH_EXECUTOR_H
