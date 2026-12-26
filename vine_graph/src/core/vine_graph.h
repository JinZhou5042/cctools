#ifndef VINE_GRAPH_H
#define VINE_GRAPH_H

/* Internal to the executor. The DAG of one run in TaskVine terms: each node is one task, and each edge is a file that
 * one node writes and another reads. Dependencies are derived from those files, never declared separately.
 *
 * The graph grows while it runs. Each node is linked when it is submitted, and it may only read outputs of nodes
 * submitted before it, so the graph stays acyclic without a global check. Nothing in the graph depends on nodes that
 * have not been submitted yet.
 *
 * A node outlives the tasks of its attempts. The graph holds no run
 * configuration.
 *
 * A node the frontend no longer needs is removed once every child was removed, so no node that remains reads an
 * output of a removed one. Its parents still list it until they are removed too, so the node's structure stays, marked
 * as removed, until no entry refers to it. Ids are never reused. */

#include <stdint.h>

#include "itable.h"

#include "taskvine.h"

/* A file or URL that the frontend provides. Threads of the frontend find, hold, and let go of it under the lock of the
 * executor. Only the run thread touches file and stamp. */
struct vine_graph_source {
	uint64_t id;			// dense id, starting from one
	char *path;			// owned absolute path or URL
	int url;			// it is a URL
	int own;			// it lies in the directory of the run and is deleted with the source
	int held;			// the frontend has not let go of it
	int64_t readers;		// submitted nodes that mount it and were not removed, once for each mount
	struct vine_file *file;		// the declared file, or NULL before the first node that reads it is linked
	char *stamp;			// owned text that changes with the file, which tells a later run whether it did, or NULL
	struct vine_graph_source *next; // the next source that nobody needs, once it left the tables
};

/* A file mounted in a node's task sandbox, allocated together with its task path. */
struct vine_graph_mount {
	struct vine_file *file;		  // a reference of its own, so undeclaring the file leaves the mount valid, or NULL
					  // on an input that only orders the node after one without this output
	struct vine_graph_source *source; // on an input, the file of the frontend, else NULL
	struct vine_graph_node *node;	  // borrowed node that writes the file, or NULL on an input that no node writes
	unsigned state : 8;		  // on an output, a vine_graph_output_state_t, which only vine_graph_output.c changes
	unsigned copying : 1;		  // on an output, a task copies it to the Manager for a read or the store
	unsigned after : 1;		  // on an input, it only orders the node after its producer: never sent to the task
	unsigned owned : 1;		  // on an input, the node owns the declaration, which goes with it
	int index;			  // on an output, its position among the outputs of the node
	char task_path[];		  // path inside the task sandbox
};

/* Pointers that a node keeps in the order they were added: its mounts, parents, or children. Most arrays hold one
 * pointer, such as the output of a node or its manifest, which stays in the array itself, so such an
 * array costs no allocation to fill or to free. The array must therefore stay where it is while it holds pointers. */
struct vine_graph_array {
	void **items; // the pointers: NULL while empty, &first while one fits there, else an owned allocation
	int count;    // pointers in use
	int capacity; // pointers that items can hold
	void *first;  // storage of the only pointer while capacity is one
};

/* The life of a node. Only vine_graph_executor_set_state() changes it. */
typedef enum {
	VINE_GRAPH_NODE_NEW = 0,   // not submitted, so files may still be mounted on it
	VINE_GRAPH_NODE_WAITING,   // submitted, and no task of it was started yet
	VINE_GRAPH_NODE_RUNNING,   // a task of it was started, and none succeeded yet
	VINE_GRAPH_NODE_DONE,	   // its task succeeded, and its outputs are kept
	VINE_GRAPH_NODE_RELEASED,  // it was done, and its outputs were deleted because nothing needs them
	VINE_GRAPH_NODE_RERUNNING, // it was done or released, and a new task makes lost or deleted outputs again
	VINE_GRAPH_NODE_LOST,	   // it was done, and an output that was needed again cannot be made again
	VINE_GRAPH_NODE_FAILED,	   // it never succeeded and never will
	VINE_GRAPH_NODE_REMOVED,   // it left the graph, and only the entries counted in refs still hold the structure
} vine_graph_node_state_t;

#define VINE_GRAPH_NODE_STATES (VINE_GRAPH_NODE_REMOVED + 1)

/* Why a node failed by itself, published once and never changed. */
struct vine_graph_own_failure {
	int kind;      // a vine_graph_failure_t
	int exit_code; // exit status of its command, or -1
	int attempts;  // how often its own task failed
	char *history; // owned kinds of the failures before the last one, such as "timeout, function", or NULL
	char *data;    // what the runner added for the frontend, in the same allocation as text, or NULL
	char text[];   // the message
};

/* One node of the graph, executed as one task. */
struct vine_graph_node {
	uint64_t node_id; // dense id assigned by the graph, starting from one
	vine_graph_node_state_t state;

	/* Under the lock of the executor. */
	char submitted;			    // the frontend submitted it, and the run thread links it before anything that reads it
	char closing;			    // a client node that the frontend did not submit again yet
	char queued;			    // in the queue of steps for the frontend
	char told;			    // the frontend heard that its client node ended
	char seen;			    // the frontend asked how the node ended, or was told
	char shown;			    // what the frontend sees, a vine_graph_state_t, which never changes again once the node ended
	int output_count;		    // outputs that the submission named
	char *name;			    // owned name for messages, or NULL
	uint64_t failure_source_id;	    // the node whose own failure made this one fail, or 0
	struct vine_graph_own_failure *own; // why the node failed or cannot send an output, set only on a failure source
	struct vine_graph_waiter *waiters;  // watches that wait for the node to end
	struct vine_graph_keys *keys;	    // owned keys by which others know the node, or NULL; the run thread reads them freely

	/* Of the run thread. */
	struct vine_task *task; // latest attempt until the Manager returns it, then NULL
	int task_id;		// Manager id of the latest attempt, or zero before the first submission
	uint32_t profile;	// the executor's profile of what the task requests, 0 for the default of one core

	struct vine_graph_array inputs;	  // owned mounts the task reads
	struct vine_graph_array outputs;  // owned mounts the task writes
	struct vine_graph_array parents;  // borrowed producers of input files, set by vine_graph_link_node
	struct vine_graph_array children; // borrowed submitted consumers of output files, which grow as the graph grows

	unsigned asked : 1;	 // runs again because the frontend asked for it after its release
	unsigned let_go : 1;	 // the frontend no longer needs the node, which is removed once every child was removed
	unsigned wanted : 1;	 // the frontend asked for its outputs and may ask again, so they are kept until it lets go
	unsigned has_reader : 1; // a node that reads it was submitted at some time
	unsigned reading : 1;	 // submitted and not finished, so counted in each parent's readers
	unsigned unfit : 1;	 // waited for more than the largest Worker had at the last check
	unsigned runner : 1;	 // its command runs a function of the frontend and reports as a call of the library does
	unsigned open : 1;	 // a client node whose step or second submission is still to come, so it has no task
	unsigned stepped : 1;	 // its step was handed to the frontend, or queued for it
	unsigned keyed : 1;	 // a later run knows it by a key, which only a run with a journal gives
	unsigned read_again : 1; // it has a key, and something that a later run does again read it
	unsigned storing : 1;	 // the store gets its outputs once the vault has all of them
	unsigned sync_wait : 1;	 // completed under checkpoint-sync and not anchored yet, so its children still count it as a
				 // parent that has not completed (remaining_parents) and none of them starts
	unsigned held : 1;	 // runs again, and has no task until the inputs that exist nowhere were made again
	unsigned listed : 1;	 // on the list of nodes that the release rule judges next

	int linked_inputs;	    // inputs whose producers vine_graph_link_node() linked
	int remaining_parents;	    // parents not completed yet
	int depth;		    // longest path from a source, computed by vine_graph_link_node
	int failures;		    // failed attempts, bounded by the executor's retry limit
	int stored_outputs;	    // outputs of which the vault has a copy
	int settled_children;	    // the release rule's check: every child before this index was settled when checked
	int found_inputs;	    // the check of a node held back: every input before this index existed when checked
	int tries;		    // dispatches of a task that only lacked an input, which its next task goes on counting
	int readers;		    // submitted children that have not finished, before which large checkpoints wait
	int exit_code;		    // exit status of the last attempt of its command, or 0
	int refs;		    // entries that point to the node in its parents' children arrays and in the executor's lists
	uint64_t execution_time_us; // latest successful execution time on a Worker

	struct vine_graph_request *requests; // reads that wait for an output of the node, those of steps last
	int missing_inputs;		     // inputs of a ready client node that did not reach the Manager yet
	int live_children;		     // children not removed yet
};

/* Nodes, and the producer of each output file. */
struct vine_graph {
	struct itable *nodes;	  // node id -> owned node that was not removed
	uint64_t last_node_id;	  // id given to the latest node
	struct itable *producers; // address of an output's vine_file -> borrowed output mount, whose node is the producer
	struct itable *commands;  // node id -> owned shell command line of a command node, kept apart from the nodes
				  // because most nodes are function calls, for which a pointer in each would cost memory
};

/* Return non-zero when the node's own task succeeded, whatever became of its outputs. */
static inline int vine_graph_node_completed(const struct vine_graph_node *node)
{
	return node->state >= VINE_GRAPH_NODE_DONE && node->state <= VINE_GRAPH_NODE_LOST;
}

/* Return non-zero when no task of the node will run anymore because of a failure. */
static inline int vine_graph_node_failed(const struct vine_graph_node *node)
{
	return node->state == VINE_GRAPH_NODE_LOST || node->state == VINE_GRAPH_NODE_FAILED;
}

/* Append a pointer to an array, and free an array's storage, which leaves it empty. */
void vine_graph_array_push(struct vine_graph_array *array, void *item);
void vine_graph_array_clear(struct vine_graph_array *array);

/* Create an empty graph. Return NULL on allocation failure. */
struct vine_graph *vine_graph_create(void);

/* Add a node and return its id, or zero on failure. */
uint64_t vine_graph_add_node(struct vine_graph *g);

/* Look up a node by id. Return NULL when the id is unknown. Threads of the frontend add nodes, so every use of the table
 * of nodes holds the lock of the executor. The run thread alone removes nodes, so a node that it found stays valid. */
struct vine_graph_node *vine_graph_get_node(const struct vine_graph *g, uint64_t node_id);

/* Mount a declared file at task_path as an output of a node that is not submitted yet. A file has at most one producer.
 * Return the mount, or NULL. */
struct vine_graph_mount *vine_graph_add_output(struct vine_graph *g, struct vine_graph_node *node, struct vine_file *file, const char *task_path);

/* Mount a declared file, which producer writes unless it is NULL, at task_path as an input of a node that is not submitted
 * yet, or of an open node. Without a file the mount only orders the node after producer. Return the mount, or NULL for
 * any other node. */
struct vine_graph_mount *vine_graph_add_input(struct vine_graph_node *node, struct vine_file *file, struct vine_graph_node *producer, const char *task_path);

/* Make a node that is not submitted yet, or an open one, a command node, which runs a shell command line as a standard
 * task instead of a function call. The graph keeps a copy of the command until it removes the node. Return zero, or -1 for any other
 * node. */
int vine_graph_set_command(struct vine_graph *g, struct vine_graph_node *node, const char *command);

/* Return the command line of a command node, or NULL for a function call. */
const char *vine_graph_get_command(const struct vine_graph *g, const struct vine_graph_node *node);

/* Return the node that writes a file, or NULL for a file no node writes. An output is found by the address of its
 * vine_file, the one that the graph records for it. */
struct vine_graph_node *vine_graph_get_producer(const struct vine_graph *g, struct vine_file *file);

/* Return the output mount of a file, or NULL for a file no node writes. */
struct vine_graph_mount *vine_graph_find_output(const struct vine_graph *g, struct vine_file *file);

/* Link a node to the producers of the inputs mounted since it was linked before, and compute its depth and the number of
 * parents it still waits for. A node is linked when it is submitted, and an open node once more when it is closed.
 * Every producer was submitted before, since a submission that reads another node is refused. */
void vine_graph_link_node(struct vine_graph_node *node);

/* Free a node in the state REMOVED that left the table, whose children were all removed: delete its task and mounts, forget it as a
 * producer, and leave the entries of its parents' children arrays. The caller undeclares the node's outputs and updates
 * its parents first. */
void vine_graph_remove_node(struct vine_graph *g, struct vine_graph_node *node);

/* Drop one entry that points to a node, and free the structure of a removed node that no entry points to anymore. */
void vine_graph_node_unref(struct vine_graph_node *node);

/* Free everything of the graph but the nodes, of which only the members under the lock of the executor stay. Files are not
 * undeclared. The executor drops its own entries first. */
void vine_graph_clear(struct vine_graph *g);

/* Free a cleared graph and its nodes. */
void vine_graph_delete(struct vine_graph *g);

#endif // VINE_GRAPH_H
