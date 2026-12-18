/*
Copyright (C) 2026- The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

#include "vine_graph_output.h"

#include <inttypes.h>
#include <stdlib.h>

#include "debug.h"

#include "vine_file.h"

#include "vine_graph_vault.h"

/* Seconds that a large output waits by default for the readers of its node. */
#define VINE_GRAPH_CHECKPOINT_YIELD_DEFAULT 10

/* A large output that waits for the readers of its node. */
struct vine_graph_hold {
	struct vine_file *file; // a reference to the held file
	timestamp_t start;	// when the hold started, so the holds expire in list order whatever checkpoint-yield is
};

void vine_graph_outputs_init(struct vine_graph_outputs *o, struct vine_graph *graph)
{
	*o = (struct vine_graph_outputs){.graph = graph, .checkpoint = 1, .yield_us = VINE_GRAPH_CHECKPOINT_YIELD_DEFAULT * 1000000ULL};
	o->large = priority_queue_create(0);
	o->small = priority_queue_create(0);
	o->holds = list_create();
}

void vine_graph_outputs_clear(struct vine_graph_outputs *o)
{
	struct priority_queue *queues[] = {o->large, o->small};
	for (int i = 0; i < 2; i++) {
		struct vine_file *file;
		while ((file = priority_queue_pop(queues[i]))) {
			vine_file_delete(file);
		}
		priority_queue_delete(queues[i]);
	}
	struct vine_graph_hold *hold;
	while ((hold = list_pop_head(o->holds))) {
		vine_file_delete(hold->file);
		free(hold);
	}
	list_delete(o->holds);
}

int vine_graph_file_is_large(struct vine_file *file)
{
	return vine_file_size(file) > VINE_GRAPH_VAULT_SMALL_FILE;
}

/* Change the state of an output. Every change goes through here, so the counts are always right. */
static void vine_graph_output_set_state(struct vine_graph_outputs *o, struct vine_graph_mount *output, vine_graph_output_state_t state)
{
	o->pending -= vine_graph_output_is_pending(output);
	output->node->stored_outputs -= output->state == VINE_GRAPH_OUTPUT_STORED;
	output->state = state;
	o->pending += vine_graph_output_is_pending(output);
	output->node->stored_outputs += output->state == VINE_GRAPH_OUTPUT_STORED;
}

/*************************************************************/
/* Which outputs get a copy, and when */
/*************************************************************/

/* Return non-zero when an output that was written gets a copy. Small outputs always do, because that costs little, and
 * so does every output while the cut is 0. Otherwise a large output does when its node is on the boundary of its band
 * of cut generations (depth / cut), because a submitted node that reads it lies in a later band, or because nothing
 * reads it yet. Every path in the graph then crosses a copied node within cut generations, and a lost output recomputes
 * at most its band. The program and a later run read a node from outside the graph, so a node that either reads is on
 * the boundary like a node without readers. */
static int vine_graph_output_gets_copy(const struct vine_graph_outputs *o, const struct vine_graph_mount *output)
{
	const struct vine_graph_node *node = output->node;
	if (!o->checkpoint) {
		return 0;
	}
	if (o->cut == 0 || o->sync || node->wanted || node->read_again || !vine_graph_file_is_large(output->file)) {
		return 1;
	}
	int readers = 0;
	for (int i = 0; i < node->children.count; i++) {
		const struct vine_graph_node *child = node->children.items[i];
		if (child->state == VINE_GRAPH_NODE_REMOVED) {
			continue;
		}
		if (child->depth / o->cut > node->depth / o->cut) {
			return 1;
		}
		readers++;
	}
	return readers == 0;
}

/* Let an output wait in the queue of its size now, ordered by the execution time of its producer with the longest
 * first. A fraction below one microsecond breaks ties in queue order without reordering distinct execution times. */
void vine_graph_output_put_back(struct vine_graph_outputs *o, struct vine_graph_mount *output)
{
	if (output->state != VINE_GRAPH_OUTPUT_QUEUED && output->state != VINE_GRAPH_OUTPUT_READY) {
		return;
	}
	double priority = (double)output->node->execution_time_us + 1.0 / (2.0 + (double)o->sequence++);
	priority_queue_push(vine_graph_file_is_large(output->file) ? o->large : o->small, vine_file_addref(output->file), priority);
}

static void vine_graph_output_queue(struct vine_graph_outputs *o, struct vine_graph_mount *output, vine_graph_output_state_t state)
{
	vine_graph_output_set_state(o, output, state);
	vine_graph_output_put_back(o, output);
	debug(D_VINE, "checkpoint queued: %s node %" PRIu64 " runtime_us=%" PRIu64, vine_file_cached_name(output->file), output->node->node_id, output->node->execution_time_us);
}

/* Decide about each output of a node that nothing was decided about or that was skipped. */
static void vine_graph_output_choose(struct vine_graph_outputs *o, struct vine_graph_node *node)
{
	for (int i = 0; i < node->outputs.count; i++) {
		struct vine_graph_mount *output = node->outputs.items[i];
		if (output->state != VINE_GRAPH_OUTPUT_PLAIN && output->state != VINE_GRAPH_OUTPUT_SKIPPED) {
			continue;
		}
		if (vine_graph_output_gets_copy(o, output)) {
			vine_graph_output_queue(o, output, VINE_GRAPH_OUTPUT_QUEUED);
		} else {
			vine_graph_output_set_state(o, output, VINE_GRAPH_OUTPUT_SKIPPED);
		}
	}
}

void vine_graph_output_written(struct vine_graph_outputs *o, struct vine_graph_node *node)
{
	vine_graph_output_choose(o, node);
}

/* A node is judged against the cut when its task completes. A reader outside the graph puts it on the boundary later,
 * and its outputs are then kept until that reader is gone, so without copies they would hold what the node read on
 * Workers for that long. */
void vine_graph_output_wanted(struct vine_graph_outputs *o, struct vine_graph_node *node)
{
	if (!node->wanted) {
		node->wanted = 1;
		if (node->state == VINE_GRAPH_NODE_DONE) {
			vine_graph_output_choose(o, node);
		}
	}
}

void vine_graph_output_read_again(struct vine_graph_outputs *o, struct vine_graph_node *node)
{
	if (!node->read_again) {
		node->read_again = 1;
		if (node->state == VINE_GRAPH_NODE_DONE) {
			vine_graph_output_choose(o, node);
		}
	}
}

/*************************************************************/
/* The wait for a copy */
/*************************************************************/

/* Readers come first. A reader of a large output fetches it from the Worker that produced it, which at the same time
 * sends the copy to the Manager through the same network link, so on a host with a slow link the reader waits for both.
 * A large output therefore waits while its node has children whose tasks were submitted and have not finished, at most
 * checkpoint-yield seconds, and only once. Small outputs never wait, because they cost the link little. An output that
 * the program reads does not wait either, since the read asks the vault itself. */

/* Hold an output taken from the queue of large files if it has to wait for readers. Return non-zero if so. */
static int vine_graph_output_hold(struct vine_graph_outputs *o, struct vine_graph_mount *output)
{
	if (o->yield_us == 0 || o->sync || output->state != VINE_GRAPH_OUTPUT_QUEUED || output->node->readers <= 0) {
		return 0;
	}
	struct vine_graph_hold *hold = malloc(sizeof(*hold));
	if (!hold) {
		return 0;
	}
	hold->file = vine_file_addref(output->file);
	hold->start = timestamp_get();
	list_push_tail(o->holds, hold);
	vine_graph_output_set_state(o, output, VINE_GRAPH_OUTPUT_HELD);
	debug(D_VINE, "checkpoint waits for readers: %s node %" PRIu64 " readers=%d", vine_file_cached_name(output->file), output->node->node_id, output->node->readers);
	return 1;
}

/* Queue the held outputs again whose time is up. */
static void vine_graph_output_expire_holds(struct vine_graph_outputs *o)
{
	struct vine_graph_hold *hold;
	while ((hold = list_peek_head(o->holds)) && hold->start + o->yield_us <= timestamp_get()) {
		list_pop_head(o->holds);
		struct vine_graph_mount *output = vine_graph_find_output(o->graph, hold->file);
		if (output && output->state == VINE_GRAPH_OUTPUT_HELD) {
			vine_graph_output_queue(o, output, VINE_GRAPH_OUTPUT_READY);
		}
		vine_file_delete(hold->file);
		free(hold);
	}
}

void vine_graph_output_reader_start(struct vine_graph_outputs *o, struct vine_graph_node *node)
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

void vine_graph_output_reader_end(struct vine_graph_outputs *o, struct vine_graph_node *node)
{
	if (!node->reading) {
		return;
	}
	node->reading = 0;
	for (int i = 0; i < node->parents.count; i++) {
		struct vine_graph_node *parent = node->parents.items[i];
		if (--parent->readers > 0) {
			continue;
		}
		for (int j = 0; j < parent->outputs.count; j++) {
			struct vine_graph_mount *output = parent->outputs.items[j];
			if (output->state == VINE_GRAPH_OUTPUT_HELD) {
				vine_graph_output_queue(o, output, VINE_GRAPH_OUTPUT_READY);
			}
		}
	}
}

struct vine_graph_mount *vine_graph_output_next_checkpoint(struct vine_graph_outputs *o, int large)
{
	if (large) {
		vine_graph_output_expire_holds(o);
	}
	struct vine_file *file;
	while ((file = priority_queue_pop(large ? o->large : o->small))) {
		struct vine_graph_mount *output = vine_graph_find_output(o->graph, file);
		vine_file_delete(file);
		int waits = output && (output->state == VINE_GRAPH_OUTPUT_QUEUED || output->state == VINE_GRAPH_OUTPUT_READY);
		if (waits && !(large && vine_graph_output_hold(o, output))) {
			return output;
		}
	}
	return NULL;
}

/*************************************************************/
/* What became of a copy */
/*************************************************************/

void vine_graph_output_asked(struct vine_graph_outputs *o, struct vine_graph_mount *output)
{
	if (vine_graph_output_is_pending(output)) {
		vine_graph_output_set_state(o, output, VINE_GRAPH_OUTPUT_ASKED);
	}
}

void vine_graph_output_ask_again(struct vine_graph_outputs *o, struct vine_graph_mount *output)
{
	if (output->state == VINE_GRAPH_OUTPUT_ASKED) {
		vine_graph_output_queue(o, output, VINE_GRAPH_OUTPUT_READY);
	}
}

void vine_graph_output_stored(struct vine_graph_outputs *o, struct vine_graph_mount *output)
{
	vine_graph_output_set_state(o, output, VINE_GRAPH_OUTPUT_STORED);
}

void vine_graph_output_refused(struct vine_graph_outputs *o, struct vine_graph_mount *output)
{
	vine_graph_output_set_state(o, output, VINE_GRAPH_OUTPUT_REFUSED);
}

void vine_graph_output_lost(struct vine_graph_outputs *o, struct vine_graph_mount *output)
{
	vine_graph_output_set_state(o, output, VINE_GRAPH_OUTPUT_PLAIN);
}

void vine_graph_output_withdraw(struct vine_graph_outputs *o, struct vine_graph_mount *output)
{
	if (vine_graph_output_is_pending(output)) {
		debug(D_VINE, "checkpoint withdrawn: %s", vine_file_cached_name(output->file));
	}
	vine_graph_output_set_state(o, output, VINE_GRAPH_OUTPUT_PLAIN);
}
