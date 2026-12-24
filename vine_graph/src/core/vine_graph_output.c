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
	*o = (struct vine_graph_outputs){.graph = graph, .release = 1, .checkpoint = 1, .yield_us = VINE_GRAPH_CHECKPOINT_YIELD_DEFAULT * 1000000ULL};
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
	for (int i = 0; i < o->listed.count; i++) {
		vine_graph_node_unref(o->listed.items[i]);
	}
	vine_graph_array_clear(&o->listed);
}

int vine_graph_file_is_large(struct vine_file *file)
{
	return vine_file_size(file) > VINE_GRAPH_VAULT_SMALL_FILE;
}

/* Change the state of an output. Every change goes through here, so the counts are always right. */
static void vine_graph_output_set_state(struct vine_graph_outputs *o, struct vine_graph_mount *output, vine_graph_output_state_t state)
{
	struct vine_graph_node *node = output->node;
	int stored = (state == VINE_GRAPH_OUTPUT_STORED) - (output->state == VINE_GRAPH_OUTPUT_STORED);
	o->pending -= vine_graph_output_is_pending(output);
	output->state = state;
	o->pending += vine_graph_output_is_pending(output);
	node->stored_outputs += stored;
	if (node->state == VINE_GRAPH_NODE_DONE) {
		o->exposed -= stored;
	}
}

/*************************************************************/
/* Which outputs get a copy, and when */
/*************************************************************/

/* Return non-zero when an output that was written gets a copy. Small outputs always do, because that costs little, and
 * so does every output while the cut is 0. Otherwise a large output does when its node is on the boundary of its band
 * of cut generations (depth / cut), because a submitted node that reads it lies in a later band, or because nothing
 * reads it yet. So it does when a reader is not deeper than its node, as one that was submitted before the client node
 * that it reads was closed, since a band bounds a path only while the depth rises along it. This is decided when a task
 * of the node completes, from the readers submitted by then. For those readers every path crosses a copied node within
 * cut generations once the copies are written, and a lost output recomputes at most its band. A reader submitted later
 * in a later band does not give the output a copy. The program and a later run read a node from outside the graph, so a
 * node that either reads is on the boundary like a node without readers, also when that begins later, and an entry of
 * the store needs every output. */
static int vine_graph_output_gets_copy(const struct vine_graph_outputs *o, const struct vine_graph_mount *output)
{
	const struct vine_graph_node *node = output->node;
	if (node->storing) {
		return 1;
	}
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
		if (child->depth <= node->depth || child->depth / o->cut > node->depth / o->cut) {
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
	vine_graph_output_changed(o, node);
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
	if (node->keyed && !node->read_again) {
		node->read_again = 1;
		if (node->state == VINE_GRAPH_NODE_DONE) {
			vine_graph_output_choose(o, node);
		}
	}
}

void vine_graph_output_parents_read_again(struct vine_graph_outputs *o, struct vine_graph_node *node)
{
	for (int i = 0; i < node->parents.count; i++) {
		vine_graph_output_read_again(o, node->parents.items[i]);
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
	if (vine_graph_node_is_stored(output->node)) {
		vine_graph_output_changed(o, output->node);
	}
}

void vine_graph_output_refused(struct vine_graph_outputs *o, struct vine_graph_mount *output)
{
	vine_graph_output_set_state(o, output, VINE_GRAPH_OUTPUT_REFUSED);
	vine_graph_output_changed(o, output->node);
}

void vine_graph_output_lost(struct vine_graph_outputs *o, struct vine_graph_mount *output)
{
	vine_graph_output_set_state(o, output, VINE_GRAPH_OUTPUT_PLAIN);
	vine_graph_output_changed(o, output->node);
}

void vine_graph_output_withdraw(struct vine_graph_outputs *o, struct vine_graph_mount *output)
{
	if (vine_graph_output_is_pending(output)) {
		debug(D_VINE, "checkpoint withdrawn: %s", vine_file_cached_name(output->file));
	}
	vine_graph_output_set_state(o, output, VINE_GRAPH_OUTPUT_PLAIN);
}

/*************************************************************/
/* The release rule */
/*************************************************************/

/* Return non-zero when a node will not read its parents again in this run, whatever Workers are lost. A node that runs
 * again reads them, so it holds them until it is done again. */
static int vine_graph_output_settled(const struct vine_graph_outputs *o, const struct vine_graph_node *reader)
{
	if (reader->state == VINE_GRAPH_NODE_DONE) {
		return o->release_done || vine_graph_node_is_stored(reader);
	}
	return reader->state == VINE_GRAPH_NODE_RELEASED || reader->state == VINE_GRAPH_NODE_REMOVED || vine_graph_node_failed(reader);
}

/* Return non-zero when every submitted reader of a node is settled. A reader that is settled usually stays so, so the
 * check goes on at the first one that was not settled the last time, and costs O(1) until that one changes. Once it
 * passed the last reader, a full pass confirms the result, because a reader may run again, and starts over at it. */
static int vine_graph_output_readers_settled(const struct vine_graph_outputs *o, struct vine_graph_node *node)
{
	while (node->settled_children < node->children.count) {
		if (!vine_graph_output_settled(o, node->children.items[node->settled_children])) {
			return 0;
		}
		node->settled_children++;
	}
	for (int i = 0; i < node->children.count; i++) {
		if (!vine_graph_output_settled(o, node->children.items[i])) {
			node->settled_children = i;
			return 0;
		}
	}
	return 1;
}

vine_graph_need_t vine_graph_output_need(const struct vine_graph_outputs *o, struct vine_graph_node *node)
{
	/* The program may ask for what it wanted before, and for what nothing read yet, and it waits for what it asked for. */
	if (!node->let_go && (node->wanted || !node->has_reader || node->requests)) {
		return VINE_GRAPH_NEED_NOW;
	}
	if (!vine_graph_output_readers_settled(o, node)) {
		return VINE_GRAPH_NEED_NOW;
	}
	return node->read_again || node->storing ? VINE_GRAPH_NEED_LATER : VINE_GRAPH_NEED_NONE;
}

/* Judge a node by the table in the header. */
static vine_graph_verdict_t vine_graph_output_judge(const struct vine_graph_outputs *o, struct vine_graph_node *node)
{
	if (!o->release || node->state != VINE_GRAPH_NODE_DONE) {
		return VINE_GRAPH_VERDICT_KEEP;
	}
	vine_graph_need_t need = vine_graph_output_need(o, node);
	if (need == VINE_GRAPH_NEED_NOW) {
		return VINE_GRAPH_VERDICT_KEEP;
	}
	if (need == VINE_GRAPH_NEED_NONE) {
		return VINE_GRAPH_VERDICT_RELEASE;
	}
	if (vine_graph_node_is_stored(node)) {
		return VINE_GRAPH_VERDICT_LEAVE;
	}
	for (int i = 0; i < node->outputs.count; i++) {
		const struct vine_graph_mount *output = node->outputs.items[i];
		int for_store = node->storing && output->state == VINE_GRAPH_OUTPUT_REFUSED;
		if (output->state != VINE_GRAPH_OUTPUT_STORED && !vine_graph_output_is_pending(output) && !for_store) {
			return VINE_GRAPH_VERDICT_PASS;
		}
	}
	return VINE_GRAPH_VERDICT_KEEP;
}

/* Put a node on the list unless it is there. Only a node that is done can be released. */
static void vine_graph_output_list(struct vine_graph_outputs *o, struct vine_graph_node *node)
{
	if (node->state == VINE_GRAPH_NODE_DONE && !node->listed) {
		node->listed = 1;
		node->refs++;
		vine_graph_array_push(&o->listed, node);
	}
}

void vine_graph_output_changed(struct vine_graph_outputs *o, struct vine_graph_node *node)
{
	vine_graph_output_list(o, node);
	if (vine_graph_output_settled(o, node)) {
		for (int i = 0; i < node->parents.count; i++) {
			vine_graph_output_list(o, node->parents.items[i]);
		}
	}
}

struct vine_graph_node *vine_graph_output_next_release(struct vine_graph_outputs *o, vine_graph_verdict_t *verdict)
{
	while (o->paused == 0 && o->listed.count > 0) {
		struct vine_graph_node *node = o->listed.items[--o->listed.count];
		node->listed = 0;
		*verdict = vine_graph_output_judge(o, node);
		/* This frees a node that was removed, which is always kept. */
		vine_graph_node_unref(node);
		if (*verdict != VINE_GRAPH_VERDICT_KEEP) {
			return node;
		}
	}
	return NULL;
}
