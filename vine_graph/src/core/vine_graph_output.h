/*
Copyright (C) 2026- The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

/*
The life of the outputs of a run. This module decides which outputs get a copy that no lost Worker takes along, in which
order, and when the outputs of a node are deleted. It only keeps states, queues, and a list. The executor tells it what
happened, with the events below, and carries out what it decides, so it calls neither the vault, nor the journal, nor the
Manager.

These are the states of the copy of an output.

 PLAIN -----> QUEUED --> ASKED ----> STORED
   |          ^ |  ^      | ^  \
   v          | v  |      v |   \--> REFUSED
 SKIPPED -----/ HELD --> READY

An output goes back to PLAIN when its copy is withdrawn, because the node is released or writes the output again, or
when the output is lost before it was copied. A copy that a read brought makes any output STORED, and the vault may
refuse any output that it was asked for.

This is what happens to a node whose task succeeded.

 who needs it | all STORED | some pending | some neither STORED nor pending
 -------------+------------+--------------+--------------------------------
 nobody       | RELEASE    | RELEASE      | RELEASE
 later        | LEAVE      | KEEP         | PASS
 this run     | KEEP       | KEEP         | KEEP

Pending is an output that waits for its copy, from QUEUED to ASKED. So is one that is REFUSED while the store waits for the
node, since a task then brings it to the Manager for the entry.

This run needs a node while the program may ask for it or waits for it, or while a reader is not settled. A reader is
settled when it will not read its inputs again whatever Workers are lost, because all its outputs are STORED, it was
released, or it failed. So a lost output needs at most the parents of its node, never a chain of released ancestors. The
loss of the Manager is the loss of every Worker, and what the program, a failed node, a node without a key, or the step
of a client node read before is read again in the later run. While the vault is full no reader becomes settled through
its copies, so their parents stay on Workers.

The executor keeps an order on disk. The files of a node come first, then its key in the journal, and only then are files
deleted that it was made from. So whenever the Manager dies, the journal names no node whose files are missing while a
later run needs them. The store gets its entry of a node in the same order, once all outputs are at the Manager. Until
then the node is needed LATER, like one that a later run reads, and the executor clears storing when it passed the entry
on or gave it up. A node whose directories come from the store has them REFUSED, so they serve the program, and a reader
on a Worker runs the node again.

A policy that weighs storage against recomputing has two places to change. vine_graph_output_gets_copy() chooses the
outputs that get a copy, and vine_graph_output_judge() judges a release.

All functions belong to the run thread. Each costs O(1), or O(outputs) or O(degree) of the node it is about.
*/

#ifndef VINE_GRAPH_OUTPUT_H
#define VINE_GRAPH_OUTPUT_H

#include <stdint.h>

#include "list.h"
#include "priority_queue.h"
#include "timestamp.h"

#include "vine_graph.h"

/* Where the copy of an output stands. */
typedef enum {
	VINE_GRAPH_OUTPUT_PLAIN = 0, // no copy, and nothing was decided, since the output was not written, or went away again
	VINE_GRAPH_OUTPUT_SKIPPED,   // written, and chosen to get no copy, so its loss runs its node again
	VINE_GRAPH_OUTPUT_QUEUED,    // waits in a queue for the vault
	VINE_GRAPH_OUTPUT_HELD,	     // left the queue to let the readers of its node go first
	VINE_GRAPH_OUTPUT_READY,     // waits in a queue again, and is not held a second time
	VINE_GRAPH_OUTPUT_ASKED,     // the vault was asked for it, and is asked again if that fails
	VINE_GRAPH_OUTPUT_STORED,    // the vault has a complete copy
	VINE_GRAPH_OUTPUT_REFUSED,   // the vault cannot take it, as it takes no directory
} vine_graph_output_state_t;

/* Who needs a node whose task succeeded. It is computed when the node is judged and never stored. */
typedef enum {
	VINE_GRAPH_NEED_NONE = 0, // nobody could ask for it, whatever is lost
	VINE_GRAPH_NEED_LATER,	  // only a run after this one, if the Manager is lost now or through the store
	VINE_GRAPH_NEED_NOW,	  // this run, for the program, a reader, or a recovery
} vine_graph_need_t;

/* What happens to the outputs of a node. */
typedef enum {
	VINE_GRAPH_VERDICT_KEEP = 0, // nothing, until something changes
	VINE_GRAPH_VERDICT_RELEASE,  // they are deleted everywhere
	VINE_GRAPH_VERDICT_LEAVE,    // they are deleted too, but the files of the vault stay on disk for a later run
	VINE_GRAPH_VERDICT_PASS,     // they are deleted everywhere, and a later run makes them again from the parents
} vine_graph_verdict_t;

/* The settings that decide about outputs, and the outputs and nodes that wait for something. */
struct vine_graph_outputs {
	struct vine_graph *graph; // borrowed, to find the output of a queued file

	int release;	      // release-outputs: 1 lets the release rule delete outputs, 0 keeps them all
	int release_done;     // release-rule: 0 settles a reader once its outputs are stored, 1 once it is done
	int checkpoint;	      // checkpoint-outputs: 1 chooses outputs for a copy, 0 chooses none
	int sync;	      // checkpoint-sync: the readers of a node wait for its copies, so each output gets one at once
	int cut;	      // generations per band of large outputs of which only the boundary gets copies, or 0 to copy each
	timestamp_t yield_us; // checkpoint-yield: how long a large output waits for the readers of its node, or 0

	/* The queues and the holds have a reference to each file, so an entry whose output left the state that it was made
	 * for, or whose node was removed, stays valid until it is met and dropped. A withdrawal thus needs no search. */
	struct priority_queue *large; // files for which the vault opens a connection, longest producer first
	struct priority_queue *small; // the same for the others, which other slots receive
	struct list *holds;	      // owned holds in the order they started
	uint64_t sequence;	      // number of the next entry, which breaks ties of priority

	struct vine_graph_array listed; // nodes to judge, each counted in its refs, so a node that was removed stays valid
	int paused;			// holds of the frontend, during which nodes are listed and not judged

	int64_t pending; // outputs that wait for a copy, from QUEUED to ASKED
	int64_t exposed; // outputs of nodes that are done of which the vault has no copy, counted with each change of either state
};

/* Start without outputs and with the default settings. The graph is borrowed. */
void vine_graph_outputs_init(struct vine_graph_outputs *o, struct vine_graph *graph);

/* Free what waits, before the graph is cleared. */
void vine_graph_outputs_clear(struct vine_graph_outputs *o);

/* Return non-zero for a file that the vault receives over a connection of its own, rather than over the connection of
 * its Worker. */
int vine_graph_file_is_large(struct vine_file *file);

/* Return non-zero while an output waits for its copy. */
static inline int vine_graph_output_is_pending(const struct vine_graph_mount *output)
{
	return output->state >= VINE_GRAPH_OUTPUT_QUEUED && output->state <= VINE_GRAPH_OUTPUT_ASKED;
}

/* Return non-zero when the vault has a copy of every output of a node. */
static inline int vine_graph_node_is_stored(const struct vine_graph_node *node)
{
	return node->stored_outputs == node->outputs.count;
}

/* A task of the node succeeded. Each output without a copy is queued for one or skipped. */
void vine_graph_output_written(struct vine_graph_outputs *o, struct vine_graph_node *node);

/* The program reads the node and may do so again until it lets go of it. */
void vine_graph_output_wanted(struct vine_graph_outputs *o, struct vine_graph_node *node);

/* Something that a later run does again reads the node, or the parents of a node that a later run does again. Nodes
 * without a key are left out, since a later run makes their outputs again anyway. */
void vine_graph_output_read_again(struct vine_graph_outputs *o, struct vine_graph_node *node);
void vine_graph_output_parents_read_again(struct vine_graph_outputs *o, struct vine_graph_node *node);

/* The node started to read its parents, and it finished, failed, or goes away. Large outputs wait for such readers. */
void vine_graph_output_reader_start(struct vine_graph_outputs *o, struct vine_graph_node *node);
void vine_graph_output_reader_end(struct vine_graph_outputs *o, struct vine_graph_node *node);

/* Take the next output to copy out of a queue. Return NULL when none is left. The caller asks the vault for it, or puts
 * it back. */
struct vine_graph_mount *vine_graph_output_next_checkpoint(struct vine_graph_outputs *o, int large);
void vine_graph_output_put_back(struct vine_graph_outputs *o, struct vine_graph_mount *output);

/* The vault was asked for a pending output, and that has to be done again, as it failed. */
void vine_graph_output_asked(struct vine_graph_outputs *o, struct vine_graph_mount *output);
void vine_graph_output_ask_again(struct vine_graph_outputs *o, struct vine_graph_mount *output);

/* The vault has a copy of an output, or cannot take one. */
void vine_graph_output_stored(struct vine_graph_outputs *o, struct vine_graph_mount *output);
void vine_graph_output_refused(struct vine_graph_outputs *o, struct vine_graph_mount *output);

/* An output that waited for its copy exists nowhere. */
void vine_graph_output_lost(struct vine_graph_outputs *o, struct vine_graph_mount *output);

/* The copy of an output, or the wait for one, ends, since the caller removes it from the vault. */
void vine_graph_output_withdraw(struct vine_graph_outputs *o, struct vine_graph_mount *output);

/* A node ended, was released, or lost a reader or the program. It is judged again, and so are its parents if it is
 * settled. The events above do this themselves. */
void vine_graph_output_changed(struct vine_graph_outputs *o, struct vine_graph_node *node);

/* Return who needs a node that is done. */
vine_graph_need_t vine_graph_output_need(const struct vine_graph_outputs *o, struct vine_graph_node *node);

/* Judge the listed nodes up to the next one that is not kept, and return it with its verdict, or NULL when none is left
 * or releases are paused. The caller carries the verdict out, changes the state of the node to RELEASED, and calls
 * vine_graph_output_changed(). */
struct vine_graph_node *vine_graph_output_next_release(struct vine_graph_outputs *o, vine_graph_verdict_t *verdict);

#endif
