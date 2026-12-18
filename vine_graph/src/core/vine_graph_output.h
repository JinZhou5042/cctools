/*
Copyright (C) 2026- The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

/*
The outputs of the nodes, and the copies of them that no lost Worker takes along. This module decides which outputs get
a copy and in which order. It only keeps states and queues. The executor tells it what happened and carries out what it
decides, so it calls neither the vault nor the Manager.

 PLAIN -----> QUEUED --> ASKED ----> STORED
   |          ^ |  ^      | ^  \
   v          | v  |      v |   \--> REFUSED
 SKIPPED -----/ HELD --> READY

An output goes back to PLAIN when its copy is withdrawn, because the node is released or writes the output again, or
when the output is lost before it was copied. A copy that a read brought makes any output STORED, and the vault may
refuse any output that it was asked for.

All functions belong to the run thread. Each costs O(1), or O(outputs) or O(parents) of the node it is about.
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

/* The settings that decide about outputs, and the outputs that wait for something. */
struct vine_graph_outputs {
	struct vine_graph *graph; // borrowed, to find the output of a queued file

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

	int64_t pending; // outputs that wait for a copy, from QUEUED to ASKED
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

/* A task of the node succeeded. Each output without a copy is queued for one or skipped. */
void vine_graph_output_written(struct vine_graph_outputs *o, struct vine_graph_node *node);

/* The program reads the node and may do so again until it lets go of it. */
void vine_graph_output_wanted(struct vine_graph_outputs *o, struct vine_graph_node *node);

/* A later run reads the node again. */
void vine_graph_output_read_again(struct vine_graph_outputs *o, struct vine_graph_node *node);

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

#endif
