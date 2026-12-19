/*
Copyright (C) 2026- The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

/* What stands between the frontend and the run. The threads of the frontend queue calls, look at nodes, and wait for them,
 * all under the lock of the executor. The run thread brings the outputs that they read to the Manager and answers them. */

#include "vine_graph_internal.h"

#include <ctype.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <poll.h>
#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include "debug.h"
#include "macros.h"
#include "progress_bar.h"
#include "stringtools.h"
#include "unlink_recursive.h"
#include "xxmalloc.h"

#include "vine_file.h"
#include "vine_task.h"
#include "vine_temp.h"

/* Milliseconds between two looks of a thread that the system gave no pipe to wait on. */
#define VINE_GRAPH_POLL_MS 10

/* How long a call with the timeout 0 waits at most for the run thread to look, in milliseconds. */
#define VINE_GRAPH_LOOK_MS 1000

/* A pipe on which one thread of the frontend waits. A signal interrupts poll(), which no condition variable offers. */
struct vine_graph_pipe {
	struct vine_graph_pipe *next; // the next unused pipe, or the next of the threads that wait for the same thing
	int fds[2];		      // both -1 when the system gave no pipe, and then the thread looks every few milliseconds
	int signalled;		      // a byte is in the pipe
};

/* One node that a watch waits for. It is in the list of its node and in the list of its watch, and once the node ended
 * only in the list of the watch that holds what is ready. */
struct vine_graph_waiter {
	struct vine_graph_watch *watch;
	uint64_t node_id;
	struct vine_graph_waiter **link, *next;		    // neighbours in the list of the node
	struct vine_graph_waiter **watch_link, *watch_next; // neighbours in the list of the watch
};

/* Nodes that the frontend waits for, everything under the lock of the executor. */
struct vine_graph_watch {
	struct vine_graph_executor *executor;
	struct vine_graph_watch **link, *next; // neighbours in the list of the executor
	struct vine_graph_pipe *pipe;
	struct vine_graph_waiter *waiting;    // for nodes that did not end
	struct vine_graph_waiter *ready;      // for nodes that ended, oldest first
	struct vine_graph_waiter **ready_end; // where the next one is linked

	/* Of the thread that waits. */
	struct ProgressBar *bar;      // the progress bar, or NULL
	struct ProgressBarPart *part; // its only part
	uint64_t ended_before;	      // nodes that had ended when the watch was made, which it leaves out
	uint64_t drawn;		      // how many ended nodes the bar shows
};

/*************************************************************/
/* The queue of calls */
/*************************************************************/

/* End the wait of the run thread, or its next one. Called with the lock held, so the Manager is still there. */
static void vine_graph_executor_wake(struct vine_graph_executor *e)
{
	e->asleep = 0;
	if (e->manager) {
		vine_wake(e->manager);
	} else {
		pthread_cond_signal(&e->awake);
	}
}

/* Append a call to the queue, and wake the run thread when it sleeps. Called with the lock held. */
static void vine_graph_executor_append(struct vine_graph_executor *e, struct vine_graph_call *call)
{
	*e->calls_end = call;
	e->calls_end = &call->next;
	if (e->asleep) {
		vine_graph_executor_wake(e);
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
	return vine_graph_given(string) ? strlen(string) + 1 : 0;
}

static char *vine_graph_pack_string(char **space, const char *string)
{
	return vine_graph_pack(space, vine_graph_given(string), vine_graph_string_size(string));
}

/* Return whether an input is a file or URL of the frontend. */
int vine_graph_input_is_file(const struct vine_graph_input *input)
{
	return !input->node && !input->data && vine_graph_given(input->path);
}

static int vine_graph_path_is_relative(const char *path)
{
	return path[0] != '/' && !vine_graph_path_is_url(path);
}

/* Return non-zero for a file in the directory of the run. */
int vine_graph_executor_owns(const struct vine_graph_executor *e, const char *path)
{
	size_t length = e->work_directory ? strlen(e->work_directory) : 0;
	return length > 0 && !strncmp(path, e->work_directory, length) && path[length] == '/';
}

/* Return the file with an absolute path or URL, which is added when it is new. Called with the lock held. */
static struct vine_graph_source *vine_graph_executor_get_source(struct vine_graph_executor *e, const char *path)
{
	struct vine_graph_source *source = hash_table_lookup(e->sources, path);
	if (!source) {
		source = xxcalloc(1, sizeof(*source));
		source->id = ++e->last_source_id;
		source->path = xxstrdup(path);
		source->url = vine_graph_path_is_url(path);
		source->own = vine_graph_executor_owns(e, path);
		hash_table_insert(e->sources, path, source);
	}
	return source;
}

/* Add the files that the task of a call reads, with their stamps if there are any, and count it as their reader. Called
 * with the lock held. */
static void vine_graph_executor_hold_sources(struct vine_graph_executor *e, struct vine_graph_call *call, char **stamps)
{
	for (int i = 0; i < call->task.input_count; i++) {
		if (vine_graph_input_is_file(&call->task.inputs[i]) && call->task.inputs[i].task_path) {
			struct vine_graph_source *source = call->sources[i] = vine_graph_executor_get_source(e, call->task.inputs[i].path);
			source->readers++;
			source->held = 1;
			if (stamps && stamps[i] && !source->stamp) {
				source->stamp = xxstrdup(stamps[i]);
			}
		}
	}
}

/* Append a call that needs no more than a node, or 0 for none, two numbers, and a message or NULL. Return zero, or -1
 * for a node that is not submitted. */
static int vine_graph_executor_call(struct vine_graph_executor *e, vine_graph_call_type_t type, uint64_t node_id, int value, int exit_code, const char *message)
{
	struct vine_graph_call *call = calloc(1, sizeof(*call) + vine_graph_string_size(message));
	if (!call) {
		return -1;
	}
	char *space = (char *)(call + 1);
	call->message = vine_graph_pack_string(&space, message);
	call->type = type;
	call->value = value;
	call->exit_code = exit_code;
	if (!vine_graph_executor_enter(e)) {
		free(call);
		return -1;
	}
	call->node_id = node_id;
	struct vine_graph_node *node = node_id ? vine_graph_get_node(e->graph, node_id) : NULL;
	int known = !node_id || (node && node->submitted);
	if (known) {
		e->ending += type == VINE_GRAPH_CALL_END;
		vine_graph_executor_append(e, call);
	}
	vine_graph_executor_unlock(e);
	if (!known) {
		free(call);
	}
	return known ? 0 : -1;
}

/* Copy a task with everything it points to, and a message or NULL, into one allocation. Paths of files become absolute,
 * where a relative one counts from the working directory at this moment. Return NULL when there is no memory or no such
 * directory. */
static struct vine_graph_call *vine_graph_pack_task(const struct vine_graph_task *t, const char *message)
{
	size_t arrays = (sizeof(*t->inputs) + sizeof(struct vine_graph_source *)) * t->input_count + sizeof(char *) * t->output_count;
	char *here = NULL;
	size_t bytes = vine_graph_string_size(t->name) + vine_graph_string_size(t->command) + vine_graph_string_size(message) + vine_graph_string_size(t->digest);
	for (int i = 0; i < t->input_count; i++) {
		const struct vine_graph_input *input = &t->inputs[i];
		bytes += vine_graph_string_size(input->task_path) + (input->data ? input->length : 0);
		if (vine_graph_input_is_file(input)) {
			here = here || !vine_graph_path_is_relative(input->path) ? here : realpath(".", NULL);
			if (!here && vine_graph_path_is_relative(input->path)) {
				return NULL;
			}
			bytes += vine_graph_string_size(here) + vine_graph_string_size(input->path);
		}
	}
	for (int i = 0; i < t->output_count; i++) {
		bytes += vine_graph_string_size(t->outputs[i]);
	}
	struct vine_graph_call *call = calloc(1, sizeof(*call) + arrays + bytes);
	if (!call) {
		free(here);
		return NULL;
	}
	call->task = *t;
	struct vine_graph_input *inputs = (struct vine_graph_input *)(call + 1);
	call->sources = (struct vine_graph_source **)(inputs + t->input_count);
	const char **outputs = (const char **)(call->sources + t->input_count);
	char *space = (char *)(outputs + t->output_count);
	call->message = vine_graph_pack_string(&space, message);
	call->task.name = vine_graph_pack_string(&space, t->name);
	call->task.command = vine_graph_pack_string(&space, t->command);
	call->task.digest = vine_graph_pack_string(&space, t->digest);
	for (int i = 0; i < t->input_count; i++) {
		inputs[i] = t->inputs[i];
		inputs[i].task_path = vine_graph_pack_string(&space, t->inputs[i].task_path);
		inputs[i].data = vine_graph_pack(&space, t->inputs[i].data, t->inputs[i].data ? t->inputs[i].length : 0);
		inputs[i].path = NULL;
		if (vine_graph_input_is_file(&t->inputs[i])) {
			inputs[i].path = space;
			space += sprintf(space, "%s%s%s", vine_graph_path_is_relative(t->inputs[i].path) ? here : "", vine_graph_path_is_relative(t->inputs[i].path) ? "/" : "", t->inputs[i].path) + 1;
		}
	}
	free(here);
	for (int i = 0; i < t->output_count; i++) {
		outputs[i] = vine_graph_pack_string(&space, t->outputs[i]);
	}
	call->task.inputs = inputs;
	call->task.outputs = outputs;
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
/* Waiting, and what the frontend sees */
/*************************************************************/

/* Take a pipe to wait on. Called with the lock held, which it gives up while it makes one. */
static struct vine_graph_pipe *vine_graph_executor_take_pipe(struct vine_graph_executor *e)
{
	struct vine_graph_pipe *p = e->unused;
	if (p) {
		e->unused = p->next;
		p->next = NULL;
		return p;
	}
	vine_graph_executor_unlock(e);
	p = calloc(1, sizeof(*p));
	if (p && pipe(p->fds) != 0) {
		p->fds[0] = p->fds[1] = -1;
	}
	for (int i = 0; p && p->fds[0] >= 0 && i < 2; i++) {
		fcntl(p->fds[i], F_SETFD, FD_CLOEXEC);
		fcntl(p->fds[i], F_SETFL, O_NONBLOCK);
	}
	vine_graph_executor_lock(e);
	return p;
}

static void vine_graph_pipe_signal(struct vine_graph_pipe *p)
{
	if (!p->signalled) {
		p->signalled = 1;
		if (p->fds[1] >= 0 && write(p->fds[1], "x", 1) < 0) {
			/* An empty pipe takes one byte, and a thread that misses it looks again within its slice. */
			p->signalled = 0;
		}
	}
}

/* Take back the signal of a pipe. Called with the lock held. */
static void vine_graph_pipe_drain(struct vine_graph_pipe *p)
{
	char byte;
	if (p->signalled && (p->fds[0] < 0 || read(p->fds[0], &byte, 1) == 1)) {
		p->signalled = 0;
	}
}

static void vine_graph_executor_give_pipe(struct vine_graph_executor *e, struct vine_graph_pipe *p)
{
	vine_graph_pipe_drain(p);
	p->next = e->unused;
	e->unused = p;
}

void vine_graph_pipes_delete(struct vine_graph_pipe *p)
{
	while (p) {
		struct vine_graph_pipe *next = p->next;
		if (p->fds[0] >= 0) {
			close(p->fds[0]);
			close(p->fds[1]);
		}
		free(p);
		p = next;
	}
}

/* Wait until a pipe is signalled, a signal came, or the deadline passed. Return zero in the last two cases. Called with
 * the lock held, which it gives up meanwhile. */
static int vine_graph_executor_sleep(struct vine_graph_executor *e, struct vine_graph_pipe *p, timestamp_t deadline)
{
	timestamp_t now = timestamp_get();
	if (p->signalled || now >= deadline) {
		vine_graph_pipe_drain(p);
		return now < deadline;
	}
	/* A wait that ended early by less than a millisecond would only turn again. */
	int timeout = (int)MIN((deadline - now + 999) / 1000, (timestamp_t)INT_MAX);
	struct pollfd poll_fd = {.fd = p->fds[0], .events = POLLIN};
	vine_graph_executor_unlock(e);
	int interrupted = poll(&poll_fd, 1, p->fds[0] < 0 ? MIN(timeout, VINE_GRAPH_POLL_MS) : timeout) < 0;
	vine_graph_executor_lock(e);
	vine_graph_pipe_drain(p);
	return !interrupted;
}

static timestamp_t vine_graph_deadline(int timeout_ms)
{
	return timestamp_get() + (timestamp_t)MAX(timeout_ms, 0) * 1000;
}

static void vine_graph_waiter_unlink(struct vine_graph_waiter *w)
{
	if (w->link) {
		*w->link = w->next;
		if (w->next) {
			w->next->link = w->link;
		}
		w->link = NULL;
		*w->watch_link = w->watch_next;
		if (w->watch_next) {
			w->watch_next->watch_link = w->watch_link;
		}
		w->watch_next = NULL;
	}
}

/* Hand a waiter whose node ended to its watch. */
void vine_graph_waiter_finish(struct vine_graph_waiter *w)
{
	struct vine_graph_watch *watch = w->watch;
	vine_graph_waiter_unlink(w);
	*watch->ready_end = w;
	watch->ready_end = &w->watch_next;
	vine_graph_pipe_signal(watch->pipe);
}

/* Queue a client node for the frontend, once at a time. Called with the lock held. */
static void vine_graph_executor_offer(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	if (!node->queued && !node->told) {
		node->queued = 1;
		priority_queue_push(e->steps, (void *)(uintptr_t)node->node_id, -(double)node->node_id);
		pthread_cond_signal(&e->stepped);
	}
}

/* Wake the threads that wait until everything ended, if it did. Called with the lock held. */
static void vine_graph_executor_end_drains(struct vine_graph_executor *e)
{
	if (e->shown[VINE_GRAPH_STATE_RUNNING] + e->entries == 0) {
		for (struct vine_graph_pipe *p = e->drains; p; p = p->next) {
			vine_graph_pipe_signal(p);
		}
	}
}

/* Publish how a node ended, once, and wake everyone who waits for it. Nothing else changes what the frontend sees of a
 * submitted node. Called with the lock held. Return zero when the node had ended already. */
int vine_graph_executor_settle(struct vine_graph_executor *e, struct vine_graph_node *node, vine_graph_state_t shown)
{
	if (node->shown != VINE_GRAPH_STATE_RUNNING) {
		return 0;
	}
	node->shown = shown;
	e->shown[VINE_GRAPH_STATE_RUNNING]--;
	e->shown[shown]++;
	e->entries += shown == VINE_GRAPH_STATE_COMPLETED && node->storing;
	while (node->waiters) {
		vine_graph_waiter_finish(node->waiters);
	}
	if (node->closing) {
		vine_graph_executor_offer(e, node);
	}
	vine_graph_executor_end_drains(e);
	return 1;
}

/* Count an entry that the store got, or that was given up. Called with the lock held. */
void vine_graph_executor_end_entry(struct vine_graph_executor *e)
{
	e->entries--;
	vine_graph_executor_end_drains(e);
}

/* End every wait, because the executor stopped or the run failed as a whole. Called with the lock held. */
static void vine_graph_executor_end_waits(struct vine_graph_executor *e)
{
	for (struct vine_graph_watch *watch = e->watches; watch; watch = watch->next) {
		vine_graph_pipe_signal(watch->pipe);
	}
	for (struct vine_graph_pipe *p = e->drains; p; p = p->next) {
		vine_graph_pipe_signal(p);
	}
	pthread_cond_broadcast(&e->stepped);
}

/* Describe the own failure of a node, in a text without white space at its end. The output of a runner may end with a line
 * for the frontend, which is kept apart, and a text that only announces an output loses its colon. Return NULL when there
 * is no memory. */
struct vine_graph_own_failure *vine_graph_describe_failure(vine_graph_failure_t kind, const char *text)
{
	text = text ? text : "it failed";
	size_t length = strlen(text) + 1;
	struct vine_graph_own_failure *own = calloc(1, sizeof(*own) + length);
	if (!own) {
		return NULL;
	}
	own->kind = kind;
	own->exit_code = -1;
	own->attempts = 1;
	memcpy(own->text, text, length);
	char *mark = NULL;
	for (char *next = own->text; (next = strstr(next, "\n" VINE_GRAPH_FAILURE_DATA)); next++) {
		mark = next;
	}
	if (mark) {
		mark[1] = 0;
		own->data = mark + strlen("\n" VINE_GRAPH_FAILURE_DATA);
		own->data[strcspn(own->data, "\n")] = 0;
	}
	char *end = own->text + strlen(own->text);
	while (end > own->text && isspace((unsigned char)end[-1])) {
		end--;
	}
	*end = 0;
	if (end > own->text && end[-1] == ':' && !strchr(own->text, '\n')) {
		end[-1] = 0;
	}
	return own;
}

void vine_graph_own_failure_delete(struct vine_graph_own_failure *own)
{
	if (own) {
		free(own->history);
		free(own);
	}
}

/* Record why the run failed as a whole. The first reason wins. */
void vine_graph_executor_fail_run(struct vine_graph_executor *e, char *error)
{
	debug(D_ERROR, "vine_graph run failed: %s", error);
	if (!vine_graph_executor_lock(e)) {
		return;
	}
	if (!e->error) {
		e->error = error;
		error = NULL;
		vine_graph_executor_end_waits(e);
	}
	vine_graph_executor_unlock(e);
	free(error);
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

/* Return zero when a submission can be accepted: its node is new or a client node, its parents are submitted, and every
 * input names something. Called with the lock held. */
static int vine_graph_executor_check_submission(struct vine_graph_executor *e, const struct vine_graph_node *node, const struct vine_graph_task *t)
{
	if (!node) {
		return -1;
	}
	for (int i = 0; i < t->input_count; i++) {
		const struct vine_graph_input *input = &t->inputs[i];
		if (input->node) {
			const struct vine_graph_node *parent = vine_graph_get_node(e->graph, input->node);
			if (!parent || !parent->submitted || parent == node) {
				return -1;
			}
			if (input->task_path && (input->output < 0 || input->output >= parent->output_count)) {
				return -1;
			}
		} else if (!input->data && !input->path) {
			return -1;
		}
	}
	return 0;
}

/* Mark a node submitted, and end it at once when the frontend could not prepare it, or when it reads a node that failed
 * or was cancelled. The run thread later finds the same and lets go of what the node holds. Called with the lock
 * held. */
static void vine_graph_executor_accept(struct vine_graph_executor *e, struct vine_graph_node *node, const struct vine_graph_task *t)
{
	node->submitted = 1;
	node->output_count = t->output_count;
	node->shown = VINE_GRAPH_STATE_RUNNING;
	node->closing = (t->flags & VINE_GRAPH_TASK_CLIENT) != 0;
	e->shown[VINE_GRAPH_STATE_RUNNING]++;
	if (node->own) {
		node->failure_source_id = node->node_id;
		vine_graph_executor_settle(e, node, VINE_GRAPH_STATE_FAILED);
		return;
	}
	for (int i = 0; i < t->input_count; i++) {
		const struct vine_graph_node *parent = t->inputs[i].node ? vine_graph_get_node(e->graph, t->inputs[i].node) : NULL;
		if (parent && (parent->shown == VINE_GRAPH_STATE_FAILED || parent->shown == VINE_GRAPH_STATE_CANCELLED)) {
			node->failure_source_id = parent->failure_source_id ? parent->failure_source_id : parent->node_id;
			vine_graph_executor_settle(e, node, parent->shown);
			return;
		}
	}
}

/* Return non-zero when a submission with a digest makes keys, and tell whether it is for the store. */
static int vine_graph_executor_needs_keys(struct vine_graph_executor *e, const struct vine_graph_task *t, int *for_store)
{
	if (!vine_graph_executor_enter(e)) {
		return 0;
	}
	*for_store = e->store && (t->flags & VINE_GRAPH_TASK_CACHE);
	int needed = e->journal || *for_store;
	vine_graph_executor_unlock(e);
	return needed && vine_graph_given(t->digest);
}

char *vine_graph_executor_look_up(struct vine_graph_executor *e, const struct vine_graph_task *t)
{
	struct vine_graph_call *call = vine_graph_pack_task(t, NULL);
	int for_store = 0;
	char *entry = NULL;
	if (call && vine_graph_executor_needs_keys(e, t, &for_store) && for_store) {
		char key[VINE_GRAPH_KEY_LENGTH + 1];
		char **stamps = vine_graph_executor_stamp_inputs(e, &call->task);
		if (vine_graph_executor_look_up_task(e, &call->task, stamps, 0, key)) {
			entry = vine_graph_store_entry(e->store, key);
		}
		vine_graph_stamps_delete(stamps, t->input_count);
	}
	free(call);
	return entry;
}

int vine_graph_executor_submit(struct vine_graph_executor *e, uint64_t node_id, const struct vine_graph_task *t)
{
	if (!t || t->input_count < 0 || t->output_count < 0 || t->parts < 0 || (t->parts && t->parts >= t->output_count)) {
		return -1;
	}
	struct vine_graph_call *call = vine_graph_pack_task(t, NULL);
	const char *error = vine_graph_given(t->error);
	char *name = vine_graph_given(t->name) ? strdup(t->name) : NULL;
	struct vine_graph_own_failure *own = error ? vine_graph_describe_failure(VINE_GRAPH_FAILURE_SUBMIT, error) : NULL;
	/* Files are looked at before the lock is taken. */
	int for_store = 0;
	int found = 0;
	char shared[VINE_GRAPH_KEY_LENGTH + 1] = "";
	char **stamps = call && vine_graph_executor_needs_keys(e, t, &for_store) ? vine_graph_executor_stamp_inputs(e, &call->task) : NULL;
	if (stamps && for_store) {
		found = vine_graph_executor_look_up_task(e, &call->task, stamps, 1, shared);
	}
	if (!call || (call->task.name && !name) || (error && !own) || !vine_graph_executor_enter(e)) {
		vine_graph_stamps_delete(stamps, t->input_count);
		vine_graph_own_failure_delete(own);
		free(name);
		free(call);
		return -1;
	}
	call->type = VINE_GRAPH_CALL_SUBMIT;
	call->node_id = node_id;
	struct vine_graph_node *node = vine_graph_get_node(e->graph, node_id);
	/* A second submission closes a client node, and says nothing new of any other. */
	int known = node && node->submitted && !node->closing;
	int result = known ? 0 : vine_graph_executor_check_submission(e, node, &call->task);
	if (!known && result == 0) {
		vine_graph_executor_hold_sources(e, call, stamps);
		int again = node->submitted;
		if (!again) {
			node->name = name;
			node->own = own;
			name = NULL;
			own = NULL;
			vine_graph_executor_accept(e, node, t);
		} else {
			node->closing = (t->flags & VINE_GRAPH_TASK_CLIENT) != 0;
		}
		if (e->journal) {
			vine_graph_executor_make_run_key(e, node, &call->task, stamps, again);
		}
		if (for_store && !again) {
			vine_graph_executor_set_shared_key(e, node, t, shared, found);
		}
		vine_graph_executor_append(e, call);
		call = NULL;
	}
	vine_graph_executor_unlock(e);
	vine_graph_stamps_delete(stamps, t->input_count);
	vine_graph_own_failure_delete(own);
	free(name);
	free(call);
	return result;
}

int vine_graph_executor_cancel(struct vine_graph_executor *e, uint64_t node_id)
{
	struct vine_graph_call *call = calloc(1, sizeof(*call));
	if (!call || !vine_graph_executor_enter(e)) {
		free(call);
		return 0;
	}
	struct vine_graph_node *node = vine_graph_get_node(e->graph, node_id);
	int cancelled = node && vine_graph_executor_settle(e, node, VINE_GRAPH_STATE_CANCELLED);
	if (cancelled) {
		node->failure_source_id = node_id;
		call->type = VINE_GRAPH_CALL_CANCEL;
		call->node_id = node_id;
		vine_graph_executor_append(e, call);
		call = NULL;
	}
	vine_graph_executor_unlock(e);
	free(call);
	return cancelled;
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
		free(node);
		return 0;
	}
	return vine_graph_executor_call(e, VINE_GRAPH_CALL_DROP, node_id, 0, 0, NULL);
}

int vine_graph_executor_hold_releases(struct vine_graph_executor *e)
{
	return vine_graph_executor_call(e, VINE_GRAPH_CALL_HOLD, 0, 0, 0, NULL);
}

int vine_graph_executor_resume_releases(struct vine_graph_executor *e)
{
	return vine_graph_executor_call(e, VINE_GRAPH_CALL_RESUME, 0, 0, 0, NULL);
}

vine_graph_state_t vine_graph_executor_get_state(struct vine_graph_executor *e, uint64_t node_id)
{
	if (!vine_graph_executor_lock(e)) {
		return VINE_GRAPH_STATE_NEW;
	}
	struct vine_graph_node *node = vine_graph_get_node(e->graph, node_id);
	vine_graph_state_t state = node ? (vine_graph_state_t)node->shown : VINE_GRAPH_STATE_NEW;
	if (state > VINE_GRAPH_STATE_RUNNING) {
		node->seen = 1;
	}
	vine_graph_executor_unlock(e);
	return state;
}

int vine_graph_executor_get_failure(struct vine_graph_executor *e, uint64_t node_id, struct vine_graph_failure *f)
{
	memset(f, 0, sizeof(*f));
	f->exit_code = -1;
	if (!vine_graph_executor_lock(e)) {
		return -1;
	}
	const struct vine_graph_node *node = vine_graph_get_node(e->graph, node_id);
	f->node = node ? node->failure_source_id : 0;
	struct vine_graph_node *source = f->node ? vine_graph_get_node(e->graph, f->node) : NULL;
	if (source) {
		source->seen = 1;
		f->name = source->name;
		if (source->own) {
			f->kind = source->own->kind;
			f->exit_code = source->own->exit_code;
			f->attempts = source->own->attempts;
			f->history = source->own->history;
			f->message = source->own->text;
			f->data = source->own->data;
		} else {
			/* A cancelled node says so before the run thread heard of it. */
			f->kind = VINE_GRAPH_FAILURE_CANCELLED;
			f->attempts = 1;
			f->message = VINE_GRAPH_CANCELLED_TEXT;
		}
	}
	vine_graph_executor_unlock(e);
	return source ? 0 : -1;
}

struct vine_graph_progress vine_graph_executor_get_progress(struct vine_graph_executor *e)
{
	struct vine_graph_progress p = {0};
	if (vine_graph_executor_lock(e)) {
		p.running = e->shown[VINE_GRAPH_STATE_RUNNING];
		p.completed = e->shown[VINE_GRAPH_STATE_COMPLETED];
		p.failed = e->shown[VINE_GRAPH_STATE_FAILED];
		p.cancelled = e->shown[VINE_GRAPH_STATE_CANCELLED];
		p.total = p.running + p.completed + p.failed + p.cancelled;
		vine_graph_executor_unlock(e);
	}
	return p;
}

const char *vine_graph_executor_get_error(struct vine_graph_executor *e)
{
	if (!vine_graph_executor_lock(e)) {
		return NULL;
	}
	const char *error = e->error;
	vine_graph_executor_unlock(e);
	return error;
}

/* Draw what ended since the watch was made. Called without the lock, by the thread that waits. */
static void vine_graph_watch_draw(struct vine_graph_watch *w)
{
	struct vine_graph_progress p = vine_graph_executor_get_progress(w->executor);
	uint64_t total = p.total - w->ended_before;
	uint64_t ended = p.total - p.running - w->ended_before;
	if (total != w->part->total) {
		progress_bar_set_part_total(w->bar, w->part, total);
	}
	if (ended > w->drawn) {
		progress_bar_update_part(w->bar, w->part, ended - w->drawn);
		w->drawn = ended;
	}
}

struct vine_graph_watch *vine_graph_executor_watch(struct vine_graph_executor *e, int flags)
{
	struct vine_graph_watch *w = calloc(1, sizeof(*w));
	if (!w || !vine_graph_executor_lock(e)) {
		free(w);
		return NULL;
	}
	w->executor = e;
	w->ready_end = &w->ready;
	w->pipe = vine_graph_executor_take_pipe(e);
	if (w->pipe) {
		w->link = &e->watches;
		w->next = e->watches;
		if (w->next) {
			w->next->link = &w->next;
		}
		e->watches = w;
	}
	vine_graph_executor_unlock(e);
	if (!w->pipe) {
		free(w);
		return NULL;
	}
	if ((flags & VINE_GRAPH_WATCH_PROGRESS_BAR) && isatty(STDOUT_FILENO)) {
		struct vine_graph_progress p = vine_graph_executor_get_progress(e);
		w->ended_before = p.total - p.running;
		w->bar = progress_bar_init("Executing Tasks");
		progress_bar_set_update_interval(w->bar, 0.1);
		w->part = progress_bar_create_part("Tasks", p.running);
		progress_bar_bind_part(w->bar, w->part);
	}
	return w;
}

int vine_graph_watch_add(struct vine_graph_watch *w, uint64_t node_id)
{
	struct vine_graph_waiter *waiter = calloc(1, sizeof(*waiter));
	if (!waiter || !w || !vine_graph_executor_lock(w->executor)) {
		free(waiter);
		return -1;
	}
	struct vine_graph_node *node = vine_graph_get_node(w->executor->graph, node_id);
	int known = node && node->submitted;
	if (known) {
		waiter->watch = w;
		waiter->node_id = node_id;
		waiter->link = &node->waiters;
		waiter->next = node->waiters;
		if (waiter->next) {
			waiter->next->link = &waiter->next;
		}
		node->waiters = waiter;
		waiter->watch_link = &w->waiting;
		waiter->watch_next = w->waiting;
		if (waiter->watch_next) {
			waiter->watch_next->watch_link = &waiter->watch_next;
		}
		w->waiting = waiter;
		if (node->shown != VINE_GRAPH_STATE_RUNNING) {
			vine_graph_waiter_finish(waiter);
		}
	}
	vine_graph_executor_unlock(w->executor);
	if (!known) {
		free(waiter);
	}
	return known ? 0 : -1;
}

/* Return what a wait says that has nothing to hand out. Called with the lock held. */
static vine_graph_wait_t vine_graph_executor_waited(const struct vine_graph_executor *e)
{
	return e->closed || e->error ? VINE_GRAPH_WAIT_STOPPED : VINE_GRAPH_WAIT_TIMEOUT;
}

vine_graph_wait_t vine_graph_watch_next(struct vine_graph_watch *w, int timeout_ms, uint64_t *node_id)
{
	timestamp_t deadline = vine_graph_deadline(timeout_ms);
	*node_id = 0;
	if (!w || !vine_graph_executor_lock(w->executor)) {
		return VINE_GRAPH_WAIT_STOPPED;
	}
	struct vine_graph_executor *e = w->executor;
	while (!w->ready && !e->closed && !e->error && vine_graph_executor_sleep(e, w->pipe, deadline)) {
	}
	vine_graph_wait_t result = w->ready ? VINE_GRAPH_WAIT_DONE : vine_graph_executor_waited(e);
	struct vine_graph_waiter *waiter = w->ready;
	if (waiter) {
		*node_id = waiter->node_id;
		w->ready = waiter->watch_next;
		if (!w->ready) {
			w->ready_end = &w->ready;
		}
		struct vine_graph_node *node = vine_graph_get_node(e->graph, waiter->node_id);
		if (node) {
			node->seen = 1;
		}
	}
	vine_graph_executor_unlock(e);
	free(waiter);
	if (w->bar) {
		vine_graph_watch_draw(w);
	}
	return result;
}

int vine_graph_watch_get_fd(const struct vine_graph_watch *w)
{
	/* The byte that wakes a waiting thread stays in the pipe until a call finds nothing to hand out. */
	return w ? w->pipe->fds[0] : -1;
}

void vine_graph_watch_delete(struct vine_graph_watch *w)
{
	if (w && w->bar) {
		progress_bar_finish(w->bar);
		progress_bar_delete(w->bar);
		fflush(stdout);
	}
	if (!w || !vine_graph_executor_lock(w->executor)) {
		return;
	}
	struct vine_graph_waiter *waiters = w->ready;
	struct vine_graph_waiter *waiter;
	while ((waiter = w->waiting)) {
		vine_graph_waiter_unlink(waiter);
		waiter->watch_next = waiters;
		waiters = waiter;
	}
	*w->link = w->next;
	if (w->next) {
		w->next->link = w->link;
	}
	vine_graph_executor_give_pipe(w->executor, w->pipe);
	vine_graph_executor_unlock(w->executor);
	while ((waiter = waiters)) {
		waiters = waiter->watch_next;
		free(waiter);
	}
	free(w);
}

vine_graph_wait_t vine_graph_executor_drain(struct vine_graph_executor *e, int timeout_ms)
{
	timestamp_t deadline = vine_graph_deadline(timeout_ms);
	if (!vine_graph_executor_lock(e)) {
		return VINE_GRAPH_WAIT_STOPPED;
	}
	struct vine_graph_pipe *p = NULL;
	while (e->shown[VINE_GRAPH_STATE_RUNNING] + e->entries > 0 && !e->closed && !e->error) {
		if (!p) {
			p = vine_graph_executor_take_pipe(e);
			if (!p) {
				break;
			}
			p->next = e->drains;
			e->drains = p;
			continue;
		}
		if (!vine_graph_executor_sleep(e, p, deadline)) {
			break;
		}
	}
	vine_graph_wait_t result = e->shown[VINE_GRAPH_STATE_RUNNING] + e->entries > 0 ? vine_graph_executor_waited(e) : VINE_GRAPH_WAIT_DONE;
	if (p) {
		struct vine_graph_pipe **link = &e->drains;
		while (*link != p) {
			link = &(*link)->next;
		}
		*link = p->next;
		vine_graph_executor_give_pipe(e, p);
	}
	vine_graph_executor_unlock(e);
	return result;
}

/* Queue a call with its request, and wait for the answer, which says how the call of the frontend ended. The caller then
 * frees the request, and it is NULL without an answer. */
static vine_graph_wait_t vine_graph_executor_ask(struct vine_graph_executor *e, struct vine_graph_call *call, struct vine_graph_request **asked, int timeout_ms)
{
	timestamp_t deadline = vine_graph_deadline(timeout_ms);
	struct vine_graph_request *request = *asked;
	*asked = NULL;
	if (!call || !request || !vine_graph_executor_enter(e)) {
		vine_graph_wait_t result = call && request ? VINE_GRAPH_WAIT_STOPPED : VINE_GRAPH_WAIT_FAILED;
		free(call);
		free(request);
		return result;
	}
	struct vine_graph_pipe *p = vine_graph_executor_take_pipe(e);
	const struct vine_graph_node *node = call->node_id ? vine_graph_get_node(e->graph, call->node_id) : NULL;
	int known = p && (!call->node_id || (node && node->submitted && request->output >= 0 && request->output < node->output_count));
	/* Taking a pipe may have given up the lock. */
	int queued = known && !e->closed;
	vine_graph_wait_t result = known ? VINE_GRAPH_WAIT_STOPPED : VINE_GRAPH_WAIT_FAILED;
	if (queued) {
		request->pipe = p;
		call->request = request;
		vine_graph_executor_append(e, call);
		/* Without a timeout the caller still waits until the run thread looked for what may be there. */
		request->looks = timeout_ms <= 0 && (!node || node->shown != VINE_GRAPH_STATE_RUNNING);
		if (request->looks) {
			deadline = vine_graph_deadline(VINE_GRAPH_LOOK_MS);
		}
		while (!request->answered && !(request->looks && request->looked) && vine_graph_executor_sleep(e, p, deadline)) {
		}
		request->pipe = NULL;
		result = VINE_GRAPH_WAIT_TIMEOUT;
		if (request->answered) {
			result = request->result;
			*asked = request;
		}
	}
	if (p) {
		vine_graph_executor_give_pipe(e, p);
	}
	vine_graph_executor_unlock(e);
	if (!queued) {
		free(call);
		free(request);
	}
	return result;
}

vine_graph_wait_t vine_graph_executor_read(struct vine_graph_executor *e, uint64_t node_id, int output, int flags, int timeout_ms, struct vine_graph_data *d)
{
	memset(d, 0, sizeof(*d));
	struct vine_graph_call *call = calloc(1, sizeof(*call));
	struct vine_graph_request *request = calloc(1, sizeof(*request));
	if (call && request) {
		call->type = VINE_GRAPH_CALL_READ;
		call->node_id = node_id;
		call->value = flags & VINE_GRAPH_READ_KEEP;
		request->output = output;
	}
	vine_graph_wait_t result = vine_graph_executor_ask(e, call, &request, timeout_ms);
	if (request) {
		*d = request->data;
		free(request);
	}
	if (flags & VINE_GRAPH_READ_BYTES) {
		vine_graph_data_load(d);
	}
	return result;
}

void vine_graph_data_free(struct vine_graph_data *d)
{
	free(d->bytes);
	free(d->path);
	memset(d, 0, sizeof(*d));
}

vine_graph_wait_t vine_graph_executor_get_stats(struct vine_graph_executor *e, int timeout_ms, struct vine_graph_stats *s)
{
	memset(s, 0, sizeof(*s));
	struct vine_graph_call *call = calloc(1, sizeof(*call));
	struct vine_graph_request *request = calloc(1, sizeof(*request));
	if (call) {
		call->type = VINE_GRAPH_CALL_STATS;
	}
	vine_graph_wait_t result = vine_graph_executor_ask(e, call, &request, timeout_ms);
	if (request) {
		*s = request->stats;
		free(request);
	}
	return result;
}

vine_graph_wait_t vine_graph_executor_next_step(struct vine_graph_executor *e, int timeout_ms, uint64_t *node_id, int *ended)
{
	*node_id = 0;
	*ended = 0;
	if (!vine_graph_executor_enter(e)) {
		return VINE_GRAPH_WAIT_STOPPED;
	}
	struct timespec until;
	clock_gettime(CLOCK_REALTIME, &until);
	until.tv_sec += MAX(timeout_ms, 0) / 1000;
	until.tv_nsec += (long)(MAX(timeout_ms, 0) % 1000) * 1000000;
	if (until.tv_nsec >= 1000000000) {
		until.tv_sec++;
		until.tv_nsec -= 1000000000;
	}
	/* A step that ended may make one ready that comes first, so the run thread takes it in before. */
	while (!e->closed && !e->error && (priority_queue_size(e->steps) == 0 || e->ending > 0)) {
		if (pthread_cond_timedwait(&e->stepped, &e->lock, &until) != 0) {
			break;
		}
	}
	*node_id = e->closed || e->ending > 0 ? 0 : (uint64_t)(uintptr_t)priority_queue_pop(e->steps);
	vine_graph_wait_t result = *node_id ? VINE_GRAPH_WAIT_DONE : vine_graph_executor_waited(e);
	if (*node_id) {
		struct vine_graph_node *node = vine_graph_get_node(e->graph, *node_id);
		*ended = !node || node->shown != VINE_GRAPH_STATE_RUNNING;
		if (node) {
			node->queued = 0;
			node->told = *ended;
		}
	}
	vine_graph_executor_unlock(e);
	return result;
}

int vine_graph_executor_end_step(struct vine_graph_executor *e, uint64_t node_id, vine_graph_failure_t failure, int exit_code, const char *message)
{
	return vine_graph_executor_call(e, VINE_GRAPH_CALL_END, node_id, failure, exit_code, message);
}

void vine_graph_executor_drop_file(struct vine_graph_executor *e, const char *path)
{
	char *here = path && vine_graph_path_is_relative(path) ? realpath(".", NULL) : NULL;
	if (!vine_graph_given(path) || (!here && vine_graph_path_is_relative(path))) {
		return;
	}
	char *full = here ? string_format("%s/%s", here, path) : xxstrdup(path);
	if (vine_graph_executor_enter(e)) {
		struct vine_graph_source *source = vine_graph_executor_get_source(e, full);
		source->held = 0;
		if (source->readers == 0) {
			hash_table_remove(e->sources, full);
			source->next = e->unneeded;
			e->unneeded = source;
		}
		vine_graph_executor_unlock(e);
	}
	free(full);
	free(here);
}

int vine_graph_executor_set_library(struct vine_graph_executor *e, const char *function, const struct vine_graph_task *library)
{
	if (!library || library->input_count < 0 || library->output_count) {
		return -1;
	}
	struct vine_graph_call *call = vine_graph_pack_task(library, function);
	if (!call || !call->message || !call->task.name || !call->task.command || !vine_graph_executor_enter(e)) {
		free(call);
		return -1;
	}
	int known = e->manager && !e->library_taken;
	for (int i = 0; known && i < library->input_count; i++) {
		const struct vine_graph_input *input = &call->task.inputs[i];
		known = !input->node && input->task_path && (input->data || input->path);
	}
	if (known) {
		e->library_taken = 1;
		vine_graph_executor_hold_sources(e, call, NULL);
		call->type = VINE_GRAPH_CALL_LIBRARY;
		vine_graph_executor_append(e, call);
		call = NULL;
	}
	vine_graph_executor_unlock(e);
	free(call);
	return known ? 0 : -1;
}

const char *vine_graph_executor_tune(struct vine_graph_executor *e, const char *name, const char *value)
{
	const char *problem = vine_graph_check_setting(name, value);
	if (!e || problem) {
		return problem;
	}
	struct vine_graph_call *call = calloc(1, sizeof(*call) + vine_graph_string_size(name) + vine_graph_string_size(value));
	if (!call) {
		return "there is no memory for it";
	}
	char *space = (char *)(call + 1);
	call->type = VINE_GRAPH_CALL_TUNE;
	call->message = vine_graph_pack_string(&space, name);
	call->setting = vine_graph_pack_string(&space, value);
	if (!vine_graph_executor_enter(e)) {
		free(call);
		return "the run is over";
	}
	vine_graph_executor_append(e, call);
	vine_graph_executor_unlock(e);
	return NULL;
}

int vine_graph_executor_get_port(struct vine_graph_executor *e)
{
	if (!vine_graph_executor_lock(e)) {
		return 0;
	}
	int port = e->manager ? e->port : 0;
	vine_graph_executor_unlock(e);
	return port;
}

const char *vine_graph_executor_get_directory(struct vine_graph_executor *e)
{
	return e ? e->work_directory : NULL;
}

void vine_graph_executor_finish(struct vine_graph_executor *e)
{
	if (!vine_graph_executor_enter(e)) {
		return;
	}
	e->ended_well = 1;
	vine_graph_executor_unlock(e);
}

void vine_graph_executor_stop(struct vine_graph_executor *e)
{
	if (!vine_graph_executor_enter(e)) {
		return;
	}
	e->closed = 1;
	vine_graph_executor_wake(e);
	vine_graph_executor_end_waits(e);
	vine_graph_executor_unlock(e);
}

/*************************************************************/
/* What the run thread does for reads and steps */
/*************************************************************/

/* Fill d with the copy of an output that the Manager has, as bytes or its path. */
void vine_graph_executor_copy_output(struct vine_graph_executor *e, struct vine_file *file, struct vine_graph_data *d)
{
	const char *path = itable_lookup(e->copies, (uint64_t)(uintptr_t)file);
	d->lasting = path ? !vine_graph_executor_owns_copy(e, path) : vine_graph_vault_lasts(e->vault, file);
	path = path ? path : vine_graph_vault_path(e->vault, file);
	if (path) {
		d->path = xxstrdup(path);
	} else {
		d->length = vine_file_size(file);
		d->bytes = xxmalloc(d->length + 1);
		memcpy(d->bytes, vine_file_contents(file), d->length);
		d->bytes[d->length] = 0;
		d->executable = (file->mode & 0100) != 0;
	}
}

/* Answer a read, with the copy of the output that the Manager has when result says DONE, or another request without a
 * file. Return non-zero when the caller left, so the answer reached nobody. */
int vine_graph_executor_answer(struct vine_graph_executor *e, struct vine_graph_request *request, int result, struct vine_file *file)
{
	if (request->step) {
		struct vine_graph_node *node = vine_graph_executor_get_node(e, request->step);
		free(request);
		if (result == VINE_GRAPH_WAIT_STOPPED || !node || !node->open || node->stepped || node->missing_inputs == 0) {
			return 0;
		}
		if (result != VINE_GRAPH_WAIT_DONE) {
			vine_graph_executor_fail_node(e, node, node->node_id, VINE_GRAPH_FAILURE_STEP, "a result that it reads was lost, or its Worker cannot send it");
		} else if (--node->missing_inputs == 0) {
			vine_graph_executor_queue_step(e, node);
		}
		return 0;
	}
	struct vine_graph_data d = {0};
	if (result == VINE_GRAPH_WAIT_DONE && file) {
		vine_graph_executor_copy_output(e, file, &d);
	}
	int left = 1;
	if (vine_graph_executor_lock(e)) {
		left = !request->pipe;
		if (!left) {
			request->result = result;
			request->data = d;
			request->answered = 1;
			vine_graph_pipe_signal(request->pipe);
		}
		vine_graph_executor_unlock(e);
	}
	if (left) {
		vine_graph_data_free(&d);
		free(request);
	}
	return left;
}

/* Answer every read that waits for an output of a node, which is no longer fetched for them. */
void vine_graph_executor_answer_output(struct vine_graph_executor *e, struct vine_graph_mount *output, int result)
{
	struct vine_graph_request *answered = NULL;
	struct vine_graph_request **link = &output->node->requests;
	struct vine_graph_request *request;
	/* Collected first, since an answer may run other nodes. */
	while ((request = *link)) {
		if (request->output == output->index) {
			*link = request->next;
			request->next = answered;
			answered = request;
		} else {
			link = &request->next;
		}
	}
	while ((request = answered)) {
		answered = request->next;
		if (vine_graph_executor_answer(e, request, result, output->file) && result == VINE_GRAPH_WAIT_DONE) {
			/* The caller may ask again, and then finds the copy. */
			vine_graph_output_wanted(&e->outputs, output->node);
		}
	}
	if (!output->node->requests) {
		vine_graph_output_changed(&e->outputs, output->node);
	}
}

/* Hand the step of a client node to the frontend. */
void vine_graph_executor_queue_step(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	if (node->stepped) {
		return;
	}
	node->stepped = 1;
	if (vine_graph_executor_lock(e)) {
		vine_graph_executor_offer(e, node);
		vine_graph_executor_unlock(e);
	}
}

/* Return non-zero when a path of copies is one that a task made (vine_graph_executor_start_copy()). The others are entries
 * of the store, which nobody may delete. */
int vine_graph_executor_owns_copy(const struct vine_graph_executor *e, const char *path)
{
	size_t length = strlen(e->directory);
	return !strncmp(path, e->directory, length) && !strncmp(path + length, "/copy-", 6);
}

/* Delete a copy in the thread of the vault that deletes files, which may still write it to the store before. */
static void vine_graph_run_delete_copy(void *path, void *unused)
{
	unlink_recursive(path);
	free(path);
}

void vine_graph_copy_delete(struct vine_graph_executor *e, struct vine_graph_copy *copy)
{
	vine_undeclare_file(e->manager, copy->target);
	vine_file_delete(copy->source);
	free(copy->path);
	free(copy);
}

/* Submit a task that copies an output that the vault cannot take to a local file, after failures earlier ones
 * failed. */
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
	vine_graph_find_output(e->graph, file)->copying = 1;
}

/* Say why the outputs of a completed node cannot be read, unless something else did before. */
static void vine_graph_executor_note_unsendable(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	struct vine_graph_own_failure *own = vine_graph_describe_failure(VINE_GRAPH_FAILURE_OUTPUT, "its Worker cannot send an output, which is or holds a file that the Worker cannot read, a dangling link, or a FIFO, socket, or device");
	if (vine_graph_executor_lock(e)) {
		if (!node->own && !node->failure_source_id) {
			node->own = own;
			node->failure_source_id = node->node_id;
			own = NULL;
		}
		vine_graph_executor_unlock(e);
	}
	vine_graph_own_failure_delete(own);
}

/* Take the copy that a task made, if the frontend still waits for it. A copy that failed is tried again up to
 * max_retries times. */
void vine_graph_executor_handle_copy(struct vine_graph_executor *e, struct vine_graph_copy *copy, struct vine_task *task)
{
	/* The Manager reports success even if it could not write the target, and then the target is not available. */
	int success = vine_task_get_result(task) == VINE_RESULT_SUCCESS && vine_task_get_exit_code(task) == 0 && copy->target->state == VINE_FILE_STATE_AVAILABLE;
	struct vine_graph_mount *output = vine_graph_find_output(e->graph, copy->source);
	if (output) {
		output->copying = 0;
	}
	if (success && set_remove(e->fetch_pending, copy->source)) {
		itable_insert(e->copies, (uint64_t)(uintptr_t)copy->source, xxstrdup(copy->path));
		vine_graph_executor_answer_output(e, output, VINE_GRAPH_WAIT_DONE);
		vine_graph_executor_store_if_ready(e, output->node);
	} else {
		unlink_recursive(copy->path);
		if (!vine_temp_exists_somewhere(e->manager, copy->source)) {
			/* It was lost meanwhile. The next try runs its producer again. */
			vine_graph_executor_fetch_ready(e, copy->source);
		} else if (copy->failures < e->max_retries && set_lookup(e->fetch_pending, copy->source)) {
			vine_graph_executor_start_copy(e, copy->source, copy->failures + 1);
		} else if (set_remove(e->fetch_pending, copy->source)) {
			if (output->node->requests) {
				vine_graph_executor_note_unsendable(e, output->node);
			}
			vine_graph_executor_answer_output(e, output, VINE_GRAPH_WAIT_FAILED);
			vine_graph_executor_give_up_entry(e, output->node);
		}
	}
	vine_graph_copy_delete(e, copy);
	vine_task_delete(task);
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
	vine_graph_output_withdraw(&e->outputs, mount);
	return 0;
}

/* Forget the reads of a node whose callers stopped waiting, so a caller that waits in slices leaves one at most. */
static void vine_graph_executor_forget_left(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	struct vine_graph_request *left = NULL;
	struct vine_graph_request *request;
	if (!node->requests || !vine_graph_executor_lock(e)) {
		return;
	}
	for (struct vine_graph_request **link = &node->requests; (request = *link) && !request->step;) {
		if (!request->pipe) {
			*link = request->next;
			request->next = left;
			left = request;
		} else {
			link = &request->next;
		}
	}
	vine_graph_executor_unlock(e);
	while ((request = left)) {
		left = request->next;
		free(request);
	}
}

/* Answer a read of an output, or let it wait until the output reached the Manager. */
void vine_graph_executor_fetch_output(struct vine_graph_executor *e, struct vine_graph_node *node, struct vine_graph_request *request)
{
	if (request->output >= node->outputs.count) {
		vine_graph_executor_answer(e, request, VINE_GRAPH_WAIT_FAILED, NULL);
		return;
	}
	struct vine_graph_mount *mount = node->outputs.items[request->output];
	vine_graph_executor_forget_left(e, node);
	if (vine_graph_executor_has_copy(e, mount->file)) {
		if (vine_graph_executor_answer(e, request, VINE_GRAPH_WAIT_DONE, mount->file)) {
			vine_graph_output_wanted(&e->outputs, node);
		}
		return;
	}
	if (!request->step && vine_graph_executor_lock(e)) {
		request->looked = 1;
		if (request->looks && request->pipe) {
			vine_graph_pipe_signal(request->pipe);
		}
		vine_graph_executor_unlock(e);
	}
	/* The reads of steps come last, since there may be many and nobody looks for one that was left among them. */
	struct vine_graph_request **link = &node->requests;
	while (request->step && *link && !(*link)->step) {
		link = &(*link)->next;
	}
	request->next = *link;
	*link = request;
	set_insert(e->fetch_pending, mount->file);
	vine_graph_executor_fetch_ready(e, mount->file);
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
		vine_graph_executor_answer_output(e, vine_graph_find_output(e->graph, file), VINE_GRAPH_WAIT_DONE);
		vine_graph_executor_store_if_ready(e, vine_graph_get_producer(e->graph, file));
		return VINE_GRAPH_FETCH_DONE;
	}
	struct vine_graph_node *producer = vine_graph_get_producer(e->graph, file);
	if (vine_graph_node_failed(producer) && vine_graph_executor_output_lost(e, producer, file)) {
		set_remove(e->fetch_pending, file);
		vine_graph_executor_answer_output(e, vine_graph_find_output(e->graph, file), VINE_GRAPH_WAIT_FAILED);
		return VINE_GRAPH_FETCH_DONE;
	}
	if (producer->state == VINE_GRAPH_NODE_WAITING || producer->state == VINE_GRAPH_NODE_RUNNING || producer->state == VINE_GRAPH_NODE_RERUNNING) {
		return VINE_GRAPH_FETCH_DONE;
	}
	struct vine_graph_mount *output = vine_graph_find_output(e->graph, file);
	if (output->state == VINE_GRAPH_OUTPUT_REFUSED && vine_temp_exists_somewhere(e->manager, file)) {
		/* A caller that waits in slices asks again while the copy is made. */
		if (!output->copying) {
			vine_graph_executor_start_copy(e, file, 0);
		}
		return VINE_GRAPH_FETCH_DONE;
	}
	char *name = vine_graph_executor_saved_name(e, file);
	vine_graph_vault_answer_t result = vine_graph_vault_request(e->vault, file, 1, name);
	free(name);
	if (result == VINE_GRAPH_VAULT_BUSY) {
		return VINE_GRAPH_FETCH_BUSY;
	}
	if (result != VINE_GRAPH_VAULT_NO_SOURCE) {
		/* The copy serves the checkpoint too. */
		vine_graph_output_asked(&e->outputs, output);
		return VINE_GRAPH_FETCH_DONE;
	}
	if (vine_temp_exists_somewhere(e->manager, file)) {
		return VINE_GRAPH_FETCH_LATER;
	}
	if (vine_graph_executor_start_restore(e, producer, file, 1)) {
		vine_graph_executor_submit_task(e, producer);
	}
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
			if (ready == e->fetch_small && vine_graph_file_is_large(file)) {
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
void vine_graph_executor_process_fetches(struct vine_graph_executor *e)
{
	vine_graph_executor_fetch_list(e, e->fetch_small);
	vine_graph_executor_fetch_list(e, e->fetch_ready);
}

/* Delete every copy that the Manager has of an output, which is not needed anymore in this run, and refuse the reads
 * that wait for it. With leave set, a later run finds the file of the vault. */
void vine_graph_executor_discard_output(struct vine_graph_executor *e, struct vine_graph_mount *output, int leave)
{
	struct vine_file *file = output->file;
	if (set_remove(e->fetch_pending, file)) {
		vine_graph_executor_answer_output(e, output, VINE_GRAPH_WAIT_FAILED);
	}
	if (leave) {
		vine_graph_vault_leave(e->vault, file);
	}
	vine_graph_vault_remove(e->vault, file);
	vine_graph_output_withdraw(&e->outputs, output);
	char *path = itable_remove(e->copies, (uint64_t)(uintptr_t)file);
	if (path && vine_graph_executor_owns_copy(e, path)) {
		vine_graph_vault_run(e->vault, vine_graph_run_delete_copy, path, NULL);
	} else {
		free(path);
	}
}

/* Answer every read that still waits, queued or not, because nothing will fetch anymore. */
void vine_graph_executor_refuse_reads(struct vine_graph_executor *e)
{
	struct vine_graph_call *calls[] = {e->taken, NULL};
	e->taken = NULL;
	if (vine_graph_executor_lock(e)) {
		calls[1] = e->calls;
		e->calls = NULL;
		e->calls_end = &e->calls;
		vine_graph_executor_unlock(e);
	}
	for (int i = 0; i < 2; i++) {
		for (struct vine_graph_call *call = calls[i]; call; call = call->next) {
			if (call->request) {
				vine_graph_executor_answer(e, call->request, VINE_GRAPH_WAIT_STOPPED, NULL);
			}
		}
		vine_graph_free_calls(calls[i]);
	}
	struct vine_file *file;
	while ((file = set_pop(e->fetch_pending))) {
		vine_graph_executor_answer_output(e, vine_graph_find_output(e->graph, file), VINE_GRAPH_WAIT_STOPPED);
	}
}
