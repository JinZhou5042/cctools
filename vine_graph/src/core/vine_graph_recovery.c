/*
Copyright (C) 2026- The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

/* What keeps the results of a run through lost Workers and failed tasks. It asks the vault for the copies that
 * vine_graph_output.c chooses, carries out the releases that it decides, and settles what becomes of a node when its task
 * ends, which runs again, completes, or fails with its dependents. */

#include "vine_graph_internal.h"

#include <inttypes.h>
#include <limits.h>
#include <math.h>
#include <signal.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/wait.h>

#include "debug.h"
#include "macros.h"
#include "stringtools.h"
#include "xxmalloc.h"

#include "vine_file.h"
#include "vine_manager.h"
#include "vine_task.h"
#include "vine_temp.h"

/* Bytes of a node's failure message that the debug log keeps. The message ends with the function's output, which may
 * be long, while the frontend reads the whole message. */
#define VINE_GRAPH_ERROR_LOGGED 4096

/* Seconds of one durability measurement window. */
#define VINE_GRAPH_WINDOW_SECONDS 5

/* The widest band of generations that adaptive cut anchoring uses, which bounds what one loss recomputes. It is a power
 * of two, as every band of the adaptive cut is (see vine_graph_executor_adapt_cut()). */
#define VINE_GRAPH_CUT_MAX 32

/* Seconds of checkpoint-rate-limit that may be saved up while no checkpoint starts, which bounds the burst after it. */
#define VINE_GRAPH_RATE_BURST_SECONDS 1

/* Time in microseconds after which a failed receive is tried again. */
#define VINE_GRAPH_VAULT_RETRY_TIME 1000000

static void vine_graph_executor_sync_release(struct vine_graph_executor *e, struct vine_graph_node *node, const char *why);

/*************************************************************/
/* Release and checkpoints */
/*************************************************************/

/* With a journal, a later run goes on where this one died. The journal tells which nodes are done, by keys that are the
 * same in every run that computes the same. A node goes into it once all its outputs are stored, or once it is released
 * because nothing needs it, not even a later run. One thread of the vault writes the files, then the journal, and then
 * deletes files, in the order in which this file asks for it. The files stay until a run ends well, while the graph
 * releases and removes the nodes. */

/* Return the owned name that an output has in every run, or NULL. */
char *vine_graph_executor_saved_name(struct vine_graph_executor *e, struct vine_file *file)
{
	const struct vine_graph_mount *mount = e->journal ? vine_graph_find_output(e->graph, file) : NULL;
	return mount && mount->node->keyed ? string_format("%s.%d", mount->node->keys->run, mount->index) : NULL;
}

/* Tell the journal that a node is done for a later run too. */
static void vine_graph_executor_log_node(struct vine_graph_executor *e, const struct vine_graph_node *node)
{
	if (node->keyed && !node->keys->logged) {
		node->keys->logged = 1;
		vine_graph_journal_add(e->journal, node->keys->run);
	}
}

/* Take in that the vault has a copy of an output, whose file is written before the journal gets the node. */
void vine_graph_executor_count_stored(struct vine_graph_executor *e, struct vine_graph_mount *output)
{
	struct vine_file *file = output->file;
	char *name = vine_graph_executor_saved_name(e, file);
	if (name) {
		vine_graph_vault_save(e->vault, file, name, file->mode);
		free(name);
	}
	vine_graph_output_stored(&e->outputs, output);
	if (vine_graph_node_is_stored(output->node)) {
		vine_graph_executor_log_node(e, output->node);
	}
	vine_graph_executor_store_if_ready(e, output->node);
	if (vine_graph_file_is_large(file)) {
		e->window.large_anchor++;
	}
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
	if (e->cut_setting >= 0 || e->outputs.sync) {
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
	int cut = e->outputs.cut;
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
	if (cut == e->outputs.cut) {
		return;
	}
	e->overloaded_windows = 0;
	e->underloaded_windows = 0;
	debug(D_VINE, "checkpoint cut %d -> %d: large outputs %.1f/s, vault capacity %.1f/s", e->outputs.cut, cut, d->large_rate, d->large_capacity);
	if (cut > 0 && !e->cut_noticed) {
		e->cut_noticed = 1;
		debug(D_NOTICE | D_VINE, "large outputs complete faster than the vault anchors them (%.1f/s against %.1f/s), so only the outputs on the boundaries of bands of %d generations are anchored, and a lost output recomputes at most its band", d->large_rate, d->large_capacity, cut);
	}
	e->outputs.cut = cut;
}

/* Integrate the exposed outputs over time, and close the measurement window when it is over: the rates of completed
 * and anchored outputs, the lag by Little's law, and the vault's capacity for large outputs, measured while some of
 * them always waited for it, and otherwise at least what it anchored. */
void vine_graph_executor_measure(struct vine_graph_executor *e)
{
	struct vine_graph_window *w = &e->window;
	timestamp_t now = timestamp_get();
	w->exposure_area += (double)e->outputs.exposed * (double)(now - w->sampled) / 1e6;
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

/* Release each node that the rule of vine_graph_output.h gives up since something changed for it. The key of a node that a
 * later run does not compute again is recorded before any file is deleted. */
void vine_graph_executor_release(struct vine_graph_executor *e)
{
	struct vine_graph_node *node;
	vine_graph_verdict_t verdict;
	while ((node = vine_graph_output_next_release(&e->outputs, &verdict))) {
		if (verdict == VINE_GRAPH_VERDICT_PASS) {
			vine_graph_output_parents_read_again(&e->outputs, node);
			vine_graph_executor_give_up_entry(e, node);
		} else {
			vine_graph_executor_log_node(e, node);
		}
		for (int i = 0; i < node->outputs.count; i++) {
			struct vine_graph_mount *mount = node->outputs.items[i];
			vine_graph_executor_discard_output(e, mount, verdict == VINE_GRAPH_VERDICT_LEAVE);
			vine_prune_file(e->manager, mount->file);
		}
		vine_graph_executor_set_state(e, node, VINE_GRAPH_NODE_RELEASED);
		vine_graph_output_changed(&e->outputs, node);
		if (node->let_go) {
			vine_graph_id_queue_push(&e->removable, node->node_id);
		}
		debug(D_VINE, "released node %" PRIu64, node->node_id);
		/* Its children all failed or were removed, so none starts, and a reader linked later makes it run again. */
		vine_graph_executor_sync_release(e, node, NULL);
	}
}

/* Queue a pending fetch to be tried in the next round, when its file may have become receivable, in the list of its
 * size: a small file needs another slot, so it must not wait behind large files that find no
 * receive slot. The entry holds a reference to its file. */
void vine_graph_executor_fetch_ready(struct vine_graph_executor *e, struct vine_file *file)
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
	char *name = vine_graph_executor_saved_name(e, file);
	vine_graph_vault_answer_t answer = vine_graph_vault_request(e->vault, file, 0, name);
	free(name);
	if (e->rate_limit > 0 && answer == VINE_GRAPH_VAULT_ADMITTED) {
		e->rate_tokens -= (double)vine_file_size(file);
	}
	return answer;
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
	vine_graph_executor_submit_children(e, node, 1);
}

/* Let every node that waits under checkpoint-sync start its children, because a full vault copies nothing until outputs
 * are released, which needs their readers to run. Each node is collected once, before any child is submitted. */
static void vine_graph_executor_sync_release_all(struct vine_graph_executor *e)
{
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
}

/* An output that waits for its copy exists nowhere. A reader that needs it starts its node again, but under
 * checkpoint-sync the readers wait for the copy, so the node starts here. */
static void vine_graph_executor_lose_output(struct vine_graph_executor *e, struct vine_graph_mount *output)
{
	struct vine_graph_node *node = output->node;
	vine_graph_output_lost(&e->outputs, output);
	if (node->sync_wait && node->state != VINE_GRAPH_NODE_RERUNNING) {
		if (vine_graph_executor_start_restore(e, node, output->file, 0)) {
			vine_graph_executor_submit_task(e, node);
		}
	}
}

/* Ask the vault for the outputs of one queue in their order until it refuses, and return zero when it is full or
 * checkpoint-rate-limit lets no checkpoint start now, either of which holds for both queues. BUSY means no free slot for
 * this kind of receive, and an output without a ready source, or one larger than the vault, cannot be received now. Such
 * an output is set aside for this round so it does not block others, and the round stops after SKIP_LIMIT of them. */
static int vine_graph_executor_admit_checkpoints(struct vine_graph_executor *e, int large)
{
	enum { SKIP_LIMIT = 16 };
	struct vine_graph_mount *aside[SKIP_LIMIT];
	int skips = 0;
	int room = 1;
	struct vine_graph_mount *output;
	while (room && skips < SKIP_LIMIT && (output = vine_graph_output_next_checkpoint(&e->outputs, large))) {
		if (!vine_graph_executor_rate_allows(e)) {
			aside[skips++] = output;
			room = 0;
			continue;
		}
		vine_graph_vault_answer_t answer = vine_graph_executor_start_checkpoint(e, output->file);
		if (answer == VINE_GRAPH_VAULT_ADMITTED || answer == VINE_GRAPH_VAULT_PRESENT) {
			vine_graph_output_asked(&e->outputs, output);
		} else if (answer == VINE_GRAPH_VAULT_NO_SOURCE && !vine_temp_exists_somewhere(e->manager, output->file)) {
			vine_graph_executor_lose_output(e, output);
		} else {
			aside[skips++] = output;
			if (answer == VINE_GRAPH_VAULT_FULL) {
				/* No release makes room for an output larger than the vault, so the others do not wait for that. */
				room = vine_file_size(output->file) > e->vault_disk_limit * 1e9;
				vine_graph_executor_note_vault_full(e);
				vine_graph_executor_sync_release_all(e);
			}
		}
	}
	for (int i = 0; i < skips; i++) {
		vine_graph_output_put_back(&e->outputs, aside[i]);
	}
	return room;
}

/* Settle the requests that the vault ended. A copy serves both a checkpoint and a fetch. */
void vine_graph_executor_process_vault(struct vine_graph_executor *e)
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
		if (result == VINE_GRAPH_VAULT_STORED) {
			vine_graph_executor_count_stored(e, mount);
			if (set_remove(e->fetch_pending, file)) {
				vine_graph_executor_answer_output(e, mount, VINE_GRAPH_WAIT_DONE);
			}
			if (vine_graph_node_is_stored(producer)) {
				vine_graph_executor_sync_release(e, producer, NULL);
			}
		} else {
			if (vine_graph_output_is_pending(mount) && !e->unsendable_noticed) {
				e->unsendable_noticed = 1;
				debug(D_NOTICE | D_VINE, "the vault cannot take the output %s of a task, which is a directory, or its Worker cannot reach port %d of the Manager, so such outputs stay on Workers and are computed again if they are lost", mount->task_path, vine_graph_vault_port(e->vault));
			}
			vine_graph_output_refused(&e->outputs, mount);
			if (producer->storing) {
				producer->keys->refused = 1;
				set_insert(e->fetch_pending, file);
			}
			vine_graph_executor_fetch_ready(e, file);
			vine_graph_executor_sync_release(e, producer, "the vault cannot take an output");
		}
	}
	vine_graph_executor_release(e);
}

/* Ask the vault for the outputs of each queue in their order until it refuses. Failed files return to the queue once
 * their retry time passed. FULL means no vault space and stops admission. Large and small files wait in queues of
 * their own, because they wait for different slots: a small output whose producer ran briefly would otherwise wait
 * behind every large output that finds no receive slot. */
void vine_graph_executor_process_checkpoints(struct vine_graph_executor *e)
{
	struct vine_file *file;
	while (timestamp_get() >= e->checkpoint_retry_time && (file = list_pop_head(e->checkpoint_failed))) {
		vine_graph_executor_fetch_ready(e, file);
		struct vine_graph_mount *output = vine_graph_find_output(e->graph, file);
		if (output) {
			vine_graph_output_ask_again(&e->outputs, output);
		}
		vine_file_delete(file);
	}

	/* Small files first, because a refusal of either kind says nothing about the other's slots, and the vault takes small
	 * files from memory. A full vault refuses a large file when it refuses a small one, and so does the rate limit. */
	if (vine_graph_executor_admit_checkpoints(e, 0)) {
		vine_graph_executor_admit_checkpoints(e, 1);
	}
	/* A round that leaves no large output waiting shows that the vault keeps up. Entries of withdrawn files count until
	 * they reach the head. */
	if (priority_queue_size(e->outputs.large) == 0) {
		e->window.drained = 1;
	}
	vine_graph_executor_release(e);
}

/*************************************************************/
/* Failures and the end of tasks */
/*************************************************************/

/* Mark a completed node to run again because its output file exists nowhere, and return non-zero, unless the store has
 * what is missing. asked tells that the frontend asked for the output, or for one of a descendant, rather than that only
 * a loss needs it. */
int vine_graph_executor_start_restore(struct vine_graph_executor *e, struct vine_graph_node *node, struct vine_file *file, int asked)
{
	/* A reader on a Worker cannot use a directory of the store. */
	if (vine_graph_executor_take_entry(e, node, 0)) {
		debug(D_VINE, "node %" PRIu64 " takes %s from the store", node->node_id, vine_file_cached_name(file));
		if (node->state == VINE_GRAPH_NODE_RELEASED) {
			node->wanted |= asked;
			vine_graph_executor_set_state(e, node, VINE_GRAPH_NODE_DONE);
		}
		for (int i = 0; i < node->outputs.count; i++) {
			struct vine_graph_mount *output = node->outputs.items[i];
			if (output->state != VINE_GRAPH_OUTPUT_STORED && vine_graph_vault_contains(e->vault, output->file)) {
				vine_graph_executor_count_stored(e, output);
			}
			vine_graph_executor_fetch_ready(e, output->file);
		}
		vine_graph_executor_sync_release(e, node, NULL);
		return 0;
	}
	debug(D_VINE, "node %" PRIu64 " runs again to restore %s", node->node_id, vine_file_cached_name(file));
	node->asked = asked && node->state == VINE_GRAPH_NODE_RELEASED;
	vine_graph_executor_set_state(e, node, VINE_GRAPH_NODE_RERUNNING);
	return 1;
}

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
int vine_graph_executor_output_lost(struct vine_graph_executor *e, struct vine_graph_node *producer, struct vine_file *file)
{
	return !vine_graph_node_completed(producer) || (file && !vine_temp_exists_somewhere(e->manager, file));
}

/* Return non-zero when a node cannot go on because of an input from another node. An input that only orders the node is
 * there for good once its producer completed. A client node also reads the copy that a task brought to the Manager. */
int vine_graph_executor_misses_input(struct vine_graph_executor *e, const struct vine_graph_node *node, const struct vine_graph_mount *input)
{
	if (input->after) {
		/* A completed node only restores its outputs, whose task does not wait for the order. */
		return !vine_graph_node_completed(node) && !vine_graph_node_completed(input->node);
	}
	if (node->open && vine_graph_node_completed(input->node) && itable_lookup(e->copies, (uint64_t)(uintptr_t)input->file)) {
		return 0;
	}
	return vine_graph_executor_output_lost(e, input->node, input->file);
}

/* Return non-zero when a node misses an input that parent writes. */
static int vine_graph_executor_misses_parent(struct vine_graph_executor *e, struct vine_graph_node *node, struct vine_graph_node *parent)
{
	for (int i = 0; i < node->inputs.count; i++) {
		struct vine_graph_mount *mount = node->inputs.items[i];
		if (mount->node == parent && vine_graph_executor_misses_input(e, node, mount)) {
			return 1;
		}
	}
	return 0;
}

/* Tell the user once that a task failed which the program let go of without having looked, with the last line of why,
 * since nobody can ask for it. */
void vine_graph_executor_note_failure(struct vine_graph_executor *e, const struct vine_graph_node *node)
{
	const struct vine_graph_node *source = vine_graph_executor_get_node(e, node->failure_source_id);
	if (e->failure_noticed || node->seen || (source && source->own && source->own->kind == VINE_GRAPH_FAILURE_CANCELLED)) {
		return;
	}
	e->failure_noticed = 1;
	const char *text = source && source->own ? source->own->text : "";
	const char *last = strrchr(text, '\n');
	last = last ? last + 1 : text;
	debug(D_NOTICE | D_VINE, "%s failed%s%.*s (printed once, for a task that the program does not hold; its progress counts them all)", vine_graph_node_name(source), *last ? ": " : "", VINE_GRAPH_ERROR_LOGGED, last);
}

/* Mark a node failed because of the node source_id, cancel its active task, and tell the frontend unless it
 * had completed. */
static void vine_graph_executor_mark_failed(struct vine_graph_executor *e, struct vine_graph_node *node, uint64_t source_id)
{
	vine_graph_executor_give_up_entry(e, node);
	node->held = 0;
	vine_graph_executor_set_state(e, node, vine_graph_node_completed(node) ? VINE_GRAPH_NODE_LOST : VINE_GRAPH_NODE_FAILED);
	vine_graph_output_parents_read_again(&e->outputs, node);
	vine_graph_output_changed(&e->outputs, node);
	struct vine_graph_node *source = vine_graph_executor_get_node(e, source_id);
	int cancelled = source && source->own && source->own->kind == VINE_GRAPH_FAILURE_CANCELLED;
	if (vine_graph_executor_lock(e)) {
		node->failure_source_id = source_id;
		vine_graph_executor_settle(e, node, cancelled ? VINE_GRAPH_STATE_CANCELLED : VINE_GRAPH_STATE_FAILED);
		vine_graph_executor_unlock(e);
	}
	if (node->let_go && node->state == VINE_GRAPH_NODE_FAILED) {
		vine_graph_executor_note_failure(e, node);
	}
	vine_graph_output_reader_end(&e->outputs, node);
	vine_graph_executor_cancel_task(e, node->task_id);
	for (int i = 0; i < node->outputs.count; i++) {
		struct vine_graph_mount *mount = node->outputs.items[i];
		vine_graph_executor_fetch_ready(e, mount->file);
	}
	if (node->let_go) {
		vine_graph_id_queue_push(&e->removable, node->node_id);
	}
	/* A failed node is never anchored. Its children start, or fail when they read an output that exists nowhere. */
	vine_graph_executor_sync_release(e, node, NULL);
}

/* Fail each dependent of a failed node that needs one of its outputs that exists nowhere, with the same failure
 * source, and continue from each dependent that fails. An unfinished node needs its inputs, and so does a completed
 * node that restores its outputs. Other completed nodes keep their outputs. Failed nodes no longer hold back the
 * release of their parents. */
static void vine_graph_executor_fail_dependents(struct vine_graph_executor *e, struct vine_graph_node *start)
{
	struct list *worklist = list_create();
	list_push_tail(worklist, start);
	struct vine_graph_node *current;
	while ((current = list_pop_head(worklist))) {
		/* A child that needs only outputs that still exist continues. Its inputs are searched only when the failed
		 * node completed before. */
		int lost = 0;
		for (int i = 0; i < current->outputs.count; i++) {
			struct vine_graph_mount *mount = current->outputs.items[i];
			lost += vine_graph_executor_output_lost(e, current, mount->file);
		}
		/* A failed node without outputs never completed, so everything that waits for it fails. */
		if (lost == 0 && vine_graph_node_completed(current)) {
			continue;
		}
		for (int i = 0; i < current->children.count; i++) {
			struct vine_graph_node *child = current->children.items[i];
			int unfinished = child->state == VINE_GRAPH_NODE_WAITING || child->state == VINE_GRAPH_NODE_RUNNING;
			if (!unfinished && child->state != VINE_GRAPH_NODE_RERUNNING) {
				continue;
			}
			/* A completed child that restores its outputs needs only the mounts its task reads. */
			if ((unfinished && !vine_graph_node_completed(current)) || vine_graph_executor_misses_parent(e, child, current)) {
				vine_graph_executor_mark_failed(e, child, current->failure_source_id);
				list_push_tail(worklist, child);
			}
		}
	}
	list_delete(worklist);
}

/* Fail a node because of the node source_id, whose own failure explains it, and the dependents that need its lost
 * outputs. failure and error are set only when node is the source. */
void vine_graph_executor_fail_node(struct vine_graph_executor *e, struct vine_graph_node *node, uint64_t source_id, vine_graph_failure_t failure, const char *error)
{
	if (vine_graph_node_failed(node)) {
		return;
	}
	if (node->node_id == source_id) {
		e->node_failed |= failure != VINE_GRAPH_FAILURE_CANCELLED;
		struct vine_graph_own_failure *own = vine_graph_describe_failure(failure, error);
		struct vine_graph_attempts *attempts = itable_lookup(e->attempts, node->node_id);
		if (own) {
			own->exit_code = node->exit_code > 0 ? node->exit_code : -1;
			own->attempts = attempts ? attempts->own_failures + 1 : 1;
			own->history = attempts && attempts->history ? xxstrdup(attempts->history) : NULL;
		}
		if (vine_graph_executor_lock(e)) {
			/* The frontend may have said first why it could not prepare the node. */
			if (!node->own) {
				node->own = own;
				own = NULL;
			}
			vine_graph_executor_unlock(e);
		}
		vine_graph_own_failure_delete(own);
		debug(D_VINE, "node %" PRIu64 " failed: %.*s", node->node_id, VINE_GRAPH_ERROR_LOGGED, error ? error : "");
	}
	vine_graph_executor_mark_failed(e, node, source_id);
	vine_graph_executor_fail_dependents(e, node);
	vine_graph_executor_release(e);
}

/* Fail a node by itself with a message that this frees. */
static void vine_graph_executor_fail_free(struct vine_graph_executor *e, struct vine_graph_node *node, vine_graph_failure_t failure, char *error)
{
	vine_graph_executor_fail_node(e, node, node->node_id, failure, error);
	free(error);
}

/* Cancel a node that did not end. */
void vine_graph_executor_cancel_node(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	if (node->state == VINE_GRAPH_NODE_WAITING || node->state == VINE_GRAPH_NODE_RUNNING) {
		vine_graph_executor_fail_node(e, node, node->node_id, VINE_GRAPH_FAILURE_CANCELLED, VINE_GRAPH_CANCELLED_TEXT);
	}
}

/* Return the first Manager-local input of a node whose source is no longer readable, or NULL. Edata and user input
 * files are VINE_FILEs that cannot be recomputed. */
static struct vine_file *vine_graph_executor_find_lost_input(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	for (int i = 0; i < node->inputs.count; i++) {
		struct vine_graph_mount *mount = node->inputs.items[i];
		if (!mount->file || vine_file_type(mount->file) != VINE_FILE) {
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
		if (!mount->file) {
			continue;
		}
		vine_file_type_t type = vine_file_type(mount->file);
		if ((type == VINE_URL || type == VINE_MINI_TASK) && mount->file->origin_failures > 0) {
			return mount->file;
		}
	}
	return NULL;
}

/* Return non-zero when the node function or command ran and exited with an error, such as an exception. Its outputs are
 * then missing only because of that error, and its standard output may be longer than the Manager keeps. */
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
static const char *vine_graph_failure_name(vine_graph_failure_t failure)
{
	switch (failure) {
	case VINE_GRAPH_FAILURE_FUNCTION:
		return "function";
	case VINE_GRAPH_FAILURE_COMMAND:
		return "command";
	case VINE_GRAPH_FAILURE_SIGNAL:
		return "signal";
	case VINE_GRAPH_FAILURE_RESOURCES:
		return "resources";
	case VINE_GRAPH_FAILURE_TIMEOUT:
		return "timeout";
	case VINE_GRAPH_FAILURE_STEP:
		return "step";
	default:
		return "failure";
	}
}

/* Handle a failure of a node's own task, of a kind its profile may retry. A failure that retry covers, while the node
 * has retries left, submits a new task of the node and is remembered. Any other fails the node. It frees error. */
void vine_graph_executor_fail_own(struct vine_graph_executor *e, struct vine_graph_node *node, vine_graph_failure_t failure, char *error, int retryable)
{
	const struct vine_graph_profile *profile = &e->profiles[node->profile].profile;
	struct vine_graph_attempts *attempts = itable_lookup(e->attempts, node->node_id);
	int earlier = attempts ? attempts->own_failures : 0;
	const char *name = vine_graph_failure_name(failure);
	if (retryable && earlier < profile->retries) {
		if (!attempts) {
			attempts = calloc(1, sizeof(*attempts));
			if (!attempts) {
				vine_graph_executor_fail_node(e, node, node->node_id, failure, error);
				free(error);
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
	vine_graph_executor_fail_node(e, node, node->node_id, failure, error);
	free(error);
}

/* Handle a failed attempt with its result. A failure of the task itself (a function that raised, a command that
 * exited with an error, a time limit that passed, a use of more than requested) is retried as its profile says, and
 * otherwise fails the node with its dependents, and so do a lost Manager-local input and too many other failures.
 * Other failures are infrastructure failures, after which the executor submits a new task. A task that came back
 * because an output it reads was lost did not fail, and its new task waits for that output. missing_output names an
 * output that the task did not create, or is NULL. */
static void vine_graph_executor_handle_failure(struct vine_graph_executor *e, struct vine_graph_node *node, struct vine_task *task, vine_result_t result, const char *missing_output)
{
	const struct vine_graph_profile *profile = &e->profiles[node->profile].profile;
	node->exit_code = 0;
	node->tries = result == VINE_RESULT_INPUT_MISSING ? task->try_count : 0;
	if (result == VINE_RESULT_MAX_WALL_TIME) {
		vine_graph_executor_fail_own(e, node, VINE_GRAPH_FAILURE_TIMEOUT, string_format("it ran longer than its time limit of %" PRId64 " s", profile->time_limit), profile->retry & VINE_GRAPH_RETRY_TIMEOUT);
		return;
	}
	if (vine_graph_task_function_failed(task)) {
		const char *output = vine_task_get_stdout(task);
		output = output ? output : "";
		const char *broken = node->runner || !vine_graph_get_command(e->graph, node) ? strstr(output, VINE_GRAPH_RUNNER_BROKEN) : NULL;
		if (broken) {
			/* No task can run on such a Worker, and the next one would fail alike. */
			vine_graph_executor_fail_run(e, string_format("the runner of tasks could not start on the Worker at %s", broken + strlen(VINE_GRAPH_RUNNER_BROKEN)));
			return;
		}
		int status = vine_task_get_exit_code(task);
		int retry_resources = profile->retry & VINE_GRAPH_RETRY_RESOURCES;
		int retry_function = profile->retry & VINE_GRAPH_RETRY_FUNCTION;
		if (node->runner) {
			/* A function that runs as a standard task reports the exit status of the shell that started its
			 * runner, so a signal reads as 128 + N, the status a shell gives a child that a signal killed. */
			if (status > 128 && profile->memory > 0) {
				vine_graph_executor_fail_own(e, node, VINE_GRAPH_FAILURE_RESOURCES, string_format("it used more than it requested (memory %" PRId64 " MB): its function was killed by signal %d (%s):\n%s", profile->memory, status - 128, strsignal(status - 128), output), retry_resources);
			} else if (status > 128) {
				vine_graph_executor_fail_own(e, node, VINE_GRAPH_FAILURE_SIGNAL, string_format("its function was killed by signal %d (%s):\n%s", status - 128, strsignal(status - 128), output), 0);
			} else {
				vine_graph_executor_fail_own(e, node, VINE_GRAPH_FAILURE_FUNCTION, string_format("its function failed:\n%s", output), retry_function && status == VINE_GRAPH_RETRY_STATUS);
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
			vine_graph_executor_fail_own(e, node, VINE_GRAPH_FAILURE_COMMAND, string_format("its command exited with status %d:\n%s", status, output), profile->retry & VINE_GRAPH_RETRY_COMMAND);
			return;
		}
		/* A function call reports the status that waitpid() returned for its process. */
		if (WIFSIGNALED(status)) {
			vine_graph_executor_fail_own(e, node, VINE_GRAPH_FAILURE_SIGNAL, string_format("its function was killed by signal %d (%s):\n%s", WTERMSIG(status), strsignal(WTERMSIG(status)), output), 0);
		} else {
			vine_graph_executor_fail_own(e, node, VINE_GRAPH_FAILURE_FUNCTION, string_format("its function failed:\n%s", output), retry_function && WIFEXITED(status) && WEXITSTATUS(status) == VINE_GRAPH_RETRY_STATUS);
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
		vine_graph_executor_fail_free(e, node, VINE_GRAPH_FAILURE_WORKERS, string_format("%d workers disconnected while running it; a task that exceeds the memory of its worker or crashes it makes the worker exit", profile->retries + 1));
		return;
	}
	struct vine_file *lost = result == VINE_RESULT_INPUT_MISSING ? vine_graph_executor_find_lost_input(e, node) : NULL;
	if (lost) {
		/* A frontend may declare a link of its own to the caller's file, whose path is what the caller knows. */
		char target[PATH_MAX];
		ssize_t length = readlink(vine_file_source(lost), target, sizeof(target) - 1);
		if (length > 0) {
			target[length] = 0;
			vine_graph_executor_fail_free(e, node, VINE_GRAPH_FAILURE_INPUT, string_format("its input %s is missing or unreadable at the Manager", target));
		} else {
			vine_graph_executor_fail_free(e, node, VINE_GRAPH_FAILURE_INPUT, string_format("its input %s is missing or unreadable at the Manager", vine_file_source(lost)));
		}
		return;
	}
	struct vine_file *dead = result == VINE_RESULT_INPUT_MISSING ? vine_graph_executor_find_dead_url(e, node) : NULL;
	if (dead) {
		vine_graph_executor_fail_free(e, node, VINE_GRAPH_FAILURE_INPUT, string_format("its input %s could not be fetched from its origin", vine_file_source(dead)));
		return;
	}
	if (result == VINE_RESULT_INPUT_MISSING && vine_graph_executor_input_exists_nowhere(e, node)) {
		vine_graph_executor_submit_task(e, node);
		return;
	}
	if (++node->failures > e->max_retries) {
		if (missing_output) {
			vine_graph_executor_fail_free(e, node, VINE_GRAPH_FAILURE_RETRIES, string_format("it failed %d times; last result: %s: the task did not create its output %s", node->failures, vine_result_string(result), missing_output));
		} else {
			vine_graph_executor_fail_free(e, node, VINE_GRAPH_FAILURE_RETRIES, string_format("it failed %d times; last result: %s", node->failures, vine_result_string(result)));
		}
		return;
	}
	debug(D_VINE, "node %" PRIu64 " task %d failed (%s), failure %d of at most %d", node->node_id, vine_task_get_id(task), vine_result_string(result), node->failures, e->max_retries);
	vine_graph_executor_submit_task(e, node);
}

/* Tell the frontend that a node completed, unless the frontend cancelled it first, which fails it instead. Return zero
 * then. */
static int vine_graph_executor_publish_success(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	int completed = 0;
	if (vine_graph_executor_lock(e)) {
		completed = vine_graph_executor_settle(e, node, VINE_GRAPH_STATE_COMPLETED);
		vine_graph_executor_unlock(e);
	}
	if (!completed) {
		vine_graph_executor_cancel_node(e, node);
	}
	return completed;
}

/* Handle a successful attempt. Every temporary output is queued for the vault. A task that restores the outputs of a
 * completed node changes nothing else. The node's first successful task completes the node, releases what it no longer
 * needs, and submits the children it unblocks. */
static void vine_graph_executor_handle_success(struct vine_graph_executor *e, struct vine_graph_node *node, struct vine_task *task, int restores)
{
	node->execution_time_us = (uint64_t)vine_task_get_metric(task, "time_workers_execute_last");
	node->task = NULL;
	if (!restores && !vine_graph_executor_publish_success(e, node)) {
		return;
	}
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
	if (node->outputs.count == 0) {
		/* No copy of an output will tell that it is done. */
		vine_graph_executor_log_node(e, node);
	}
	vine_graph_output_written(&e->outputs, node);
	for (int i = 0; i < node->outputs.count; i++) {
		struct vine_graph_mount *mount = node->outputs.items[i];
		e->window.outputs++;
		e->window.large += vine_graph_file_is_large(mount->file);
		if (node->storing) {
			/* The store waits for it like a reader of the program. */
			set_insert(e->fetch_pending, mount->file);
		}
		vine_graph_executor_fetch_ready(e, mount->file);
	}

	if (restores) {
		e->completed_recovery_tasks++;
		/* The readers it ran for hold it until they finish. If they are gone and nobody wants it, it is released. */
		vine_graph_executor_release(e);
		/* An output that was lost during the restore is still pending. */
		for (int i = 0; node->state == VINE_GRAPH_NODE_DONE && i < node->outputs.count; i++) {
			struct vine_graph_mount *mount = node->outputs.items[i];
			if (mount->file->state == VINE_FILE_STATE_PENDING) {
				if (vine_graph_executor_start_restore(e, node, mount->file, 0)) {
					vine_graph_executor_submit_task(e, node);
				}
				break;
			}
		}
		if (node->state == VINE_GRAPH_NODE_DONE && !e->outputs.checkpoint) {
			/* No copy comes anymore, since the setting changed while the children waited for one. */
			vine_graph_executor_sync_release(e, node, "checkpoint-outputs is off");
		}
		vine_graph_executor_submit_children(e, node, 0);
		return;
	}
	e->time_last_task_retrieved = MAX(e->time_last_task_retrieved, (timestamp_t)vine_task_get_metric(task, "time_when_retrieval"));
	vine_graph_output_reader_end(&e->outputs, node);
	vine_graph_executor_release(e);
	/* Under checkpoint-sync the children wait until the vault holds every output, which were all queued above. */
	if (e->outputs.sync && e->outputs.checkpoint && node->state == VINE_GRAPH_NODE_DONE && !vine_graph_node_is_stored(node)) {
		node->sync_wait = 1;
		set_insert(e->sync_waiting, node);
		return;
	}
	vine_graph_executor_submit_children(e, node, 1);
}

/* Complete a node without a task: its outputs come from the store or from an earlier run, as if its task had run and
 * the vault had checkpointed them, or the frontend did its step. With released set it was released since. */
void vine_graph_executor_complete_node(struct vine_graph_executor *e, struct vine_graph_node *node, int released)
{
	if (!vine_graph_executor_publish_success(e, node)) {
		return;
	}
	node->open = 0;
	vine_graph_executor_set_state(e, node, VINE_GRAPH_NODE_DONE);
	for (int i = 0; i < node->outputs.count; i++) {
		struct vine_graph_mount *mount = node->outputs.items[i];
		if (!released && vine_graph_vault_contains(e->vault, mount->file)) {
			vine_graph_executor_count_stored(e, mount);
		} else if (!released) {
			vine_graph_output_refused(&e->outputs, mount);
		}
		vine_graph_executor_fetch_ready(e, mount->file);
	}
	if (released) {
		vine_graph_executor_set_state(e, node, VINE_GRAPH_NODE_RELEASED);
		if (node->let_go) {
			vine_graph_id_queue_push(&e->removable, node->node_id);
		}
	}
	if (node->outputs.count == 0) {
		vine_graph_executor_log_node(e, node);
	}
	vine_graph_output_reader_end(&e->outputs, node);
	vine_graph_output_changed(&e->outputs, node);
	vine_graph_executor_release(e);
	vine_graph_executor_submit_children(e, node, 1);
	debug(D_VINE, "completed node %" PRIu64 " without a task", node->node_id);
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

/* Handle one task returned by the Manager. */
void vine_graph_executor_handle_task(struct vine_graph_executor *e, struct vine_task *task)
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
