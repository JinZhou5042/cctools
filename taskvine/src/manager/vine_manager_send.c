/*
Copyright (C) 2026 The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

#include "vine_manager_send.h"
#include "vine_manager.h"
#include "vine_manager_data_service.h"
#include "vine_manager_probe.h"
#include "vine_protocol.h"
#include "vine_worker_info.h"

#include "budget.h"
#include "buffer.h"
#include "debug.h"
#include "link.h"
#include "link_writer.h"
#include "list.h"
#include "macros.h"
#include "timestamp.h"
#include "xxmalloc.h"

#include <errno.h>
#include <stdarg.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>

/*
Judge a worker by the progress on its link while the manager waits on it, that is, while its writer holds data. With
the timeout framework on, the worker has failed when neither a byte written to it nor a byte read from it moved for
T. Off, it is the rule of the send queue alone: the writer took no data for min-transfer-timeout. This is the one
judgment of a worker by progress; keepalives judge a worker that the manager does not wait on.
*/
int vine_manager_send_made_no_progress(struct vine_manager *q, struct link_writer *lw, struct link *link, int timeout)
{
	if (link_writer_empty(lw)) {
		return 0;
	}
	timestamp_t progress = link_writer_last_progress(lw);
	int limit = q->minimum_transfer_timeout;
	if (timeout > 0) {
		progress = MAX(progress, link_last_read(link));
		limit = timeout;
	}
	return limit > 0 && timestamp_monotonic() - progress >= (timestamp_t)limit * 1000000;
}

/* The link of a removed worker whose sealed queue still holds a final message, such as exit or release. */
struct departing_link {
	struct link *link;
	struct link_writer *lw;
	time_t draining; /* When the queue was written and the write side shut down, or zero while the queue is written. */
	int timeout;	 /* T of the worker while the timeout framework is on, or zero, see vine_manager_send_made_no_progress(). */
};

static void departing_link_delete(struct departing_link *d)
{
	link_writer_delete(d->lw);
	link_close(d->link);
	free(d);
}

/* Shut down the write side of a departing link whose queue was written, so the worker reads the end of the stream
 * after its final message. The link is closed only once the worker closed its side: closing a socket that holds unread
 * data, such as the cache updates that the worker sent while it read the queue, sends a reset instead of the end of the
 * stream, and the worker's kernel then discards what the worker had not read yet, which may be the final message. */
static void departing_link_drain_start(struct vine_manager *q, struct departing_link *d)
{
	shutdown(link_fd(d->link), SHUT_WR);
	d->draining = time(0);
	link_poll_set_modify(q->poll_set, d->link, LINK_READ);
}

/* Read and discard what a departing worker sent, without waiting, until the step's budget expires. Return one when the
 * worker closed the link or the link failed, so it can be closed. */
static int departing_link_drained(struct vine_manager *q, struct departing_link *d)
{
	char buffer[65536];
	do {
		int64_t length = link_read_avail(d->link, buffer, sizeof(buffer), LINK_NOWAIT);
		if (length == 0) {
			return 1;
		}
		if (length < 0) {
			return !(errno == ETIMEDOUT || errno_is_temporary(errno));
		}
	} while (!budget_expired(&q->round));
	return 0;
}

/*
Visit a worker in vine_manager_send_to_workers() while its queue holds data or until its failure is handled, and watch
its link for room. Workers marked for removal are not visited, as they were not when the poll table held only
worker_table.
*/
void vine_manager_send_watch(struct vine_manager *q, struct vine_worker_info *w)
{
	if (w->sending || w->pending_removal) {
		return;
	}
	if (link_writer_empty(w->lw) && !link_writer_failed(w->lw)) {
		return;
	}
	w->sending = list_cursor_create(q->sending_workers);
	list_insert(w->sending, w);
	list_seek(w->sending, -1);
	link_poll_set_modify(q->poll_set, w->link, LINK_READ | LINK_WRITE);
}

/* Forget that a worker waits for the release of held sends. */
static void drop_held_worker(struct vine_worker_info *w)
{
	if (!w->send_held) {
		return;
	}
	list_drop(w->send_held);
	list_cursor_delete(w->send_held);
	w->send_held = NULL;
}

/* Stop visiting a worker in vine_manager_send_to_workers(), and stop watching its link for room. */
void vine_manager_send_unwatch(struct vine_manager *q, struct vine_worker_info *w)
{
	drop_held_worker(w);
	if (!w->sending) {
		return;
	}
	list_drop(w->sending);
	list_cursor_delete(w->sending);
	w->sending = NULL;
	link_poll_set_modify(q->poll_set, w->link, LINK_READ);
}

/*
Add data to a worker's queue. A queue that held nothing writes at once what the link takes, as a direct write would,
for at most the rest of the current step. Later data waits until the poll finds the link writable.
*/
static int queue_to_worker(struct vine_manager *q, struct vine_worker_info *w, int was_empty, int queued)
{
	int result = 0;
	if (!queued) {
		result = -1;
	} else if (q->send_holds > 0) {
		/* The outermost release writes it, together with the rest of the operation, and watches the link only for
		 * what remains, which saves changing the poll set twice for a queue that one write empties. */
		if (!w->pending_removal && !w->send_held) {
			w->send_held = list_cursor_create(q->send_held_workers);
			list_insert(w->send_held, w);
			list_seek(w->send_held, -1);
		}
		return 0;
	} else if (was_empty && !link_writer_send_async(w->lw, q->round.end)) {
		result = -1;
	}
	vine_manager_send_watch(q, w);
	return result;
}

void vine_manager_send_hold(struct vine_manager *q)
{
	q->send_holds++;
}

void vine_manager_send_release(struct vine_manager *q)
{
	if (q->send_holds <= 0 || --q->send_holds > 0) {
		return;
	}
	/* A failed or stalled queue is handled by vine_manager_send_to_workers() in the next step, so no worker is removed
here. */ 	struct vine_worker_info *w;
	while ((w = list_peek_head(q->send_held_workers))) {
		drop_held_worker(w);
		if (!link_writer_empty(w->lw)) {
			link_writer_send_async(w->lw, q->round.end);
		}
		vine_manager_send_watch(q, w);
	}
}

int vine_manager_send_data(struct vine_manager *q, struct vine_worker_info *w, const char *data, size_t length)
{
	int was_empty = link_writer_empty(w->lw);
	return queue_to_worker(q, w, was_empty, link_writer_push(w->lw, data, length));
}

int vine_manager_send_file(struct vine_manager *q, struct vine_worker_info *w, const char *path, int64_t offset, int64_t length)
{
	int was_empty = link_writer_empty(w->lw);
	return queue_to_worker(q, w, was_empty, link_writer_push_file(w->lw, path, offset, length));
}

int vine_manager_send_shared(struct vine_manager *q, struct vine_worker_info *w, struct link_writer_shared *s)
{
	int was_empty = link_writer_empty(w->lw);
	return queue_to_worker(q, w, was_empty, link_writer_push_shared(w->lw, s));
}

__attribute__((format(printf, 3, 4))) int vine_manager_send(struct vine_manager *q, struct vine_worker_info *w, const
char *fmt, ...) {
	if (!w || w->pending_removal) {
		// sending to workers about to be removed is not allowed
		// as the link may be already down.
		return 0;
	}

	va_list va;
	buffer_t B[1];
	buffer_init(B);
	buffer_abortonfailure(B, 1);
	buffer_max(B, VINE_LINE_MAX);

	va_start(va, fmt);
	buffer_putvfstring(B, fmt, va);
	va_end(va);

	debug(D_VINE, "tx to %s (%s): %s", w->hostname, w->addrport, buffer_tostring(B));

	int length = buffer_pos(B);
	int result = vine_manager_send_data(q, w, buffer_tostring(B), length);

	buffer_free(B);

	return result < 0 ? -1 : length;
}

/* Write everything queued for a status client before the manager writes to its link directly. A worker's requests are
 * written by flush_worker_queue_reading(). */
int vine_manager_send_flush(struct vine_manager *q, struct vine_worker_info *w)
{
	int result = link_writer_send_sync(w->lw, timestamp_monotonic() + q->long_timeout * 1000000LL, 0);
	/* A failed queue is handled by vine_manager_send_to_workers(). */
	vine_manager_send_watch(q, w);
	return result;
}

/*
Write queued data to the workers whose links have room, for at most the rest of the current step, and remove the
workers whose queue failed or made no progress (vine_manager_send_made_no_progress()). A worker that stops reading thus
costs the manager nothing until it is removed. Return the number of workers removed.
*/

/* Write a queue whose link has room, within the step budget. Return -1 if it failed or made no progress, 1 if it is
 * empty, or 0 while data waits. */
static int advance_queue(struct vine_manager *q, struct link_writer *lw, struct link *link, int timeout, int writable)
{
	if (writable) {
		link_writer_send_async(lw, q->round.end);
	}
	if (link_writer_failed(lw) || vine_manager_send_made_no_progress(q, lw, link, timeout)) {
		return -1;
	}
	return link_writer_empty(lw);
}

int vine_manager_send_to_workers(struct vine_manager *q)
{
	int removed = 0;
	struct vine_worker_info *w;
	struct list_cursor *cursor = list_cursor_create(q->sending_workers);
	list_seek(cursor, 0);
	while (list_get(cursor, (void **)&w)) {
		/* Move on first: removing the worker drops its entry. */
		list_next(cursor);

		int state = advance_queue(q, w->lw, w->link, vine_manager_probe_queue_timeout(q, w), link_poll_set_take(q->poll_set, w->link, LINK_WRITE));
		if (state > 0) {
			vine_manager_send_unwatch(q, w);
		} else if (state < 0) {
			if (link_writer_failed(w->lw)) {
				debug(D_VINE, "Removing worker %s (%s): its link failed", w->hostname, w->addrport);
			} else if (vine_manager_probe_judges_worker(q, w) && vine_manager_worker_timeout(q, w, 0)) {
				int stall = vine_manager_probe_queue_timeout(q, w);
				debug(D_VINE, "Removing worker %s (%s): its control queue took and sent no data for %d s, though it answers on its probe link", w->hostname, w->addrport, stall);
			} else {
				int timeout = vine_manager_worker_timeout(q, w, 0);
				debug(D_VINE, "Removing worker %s (%s): took %sno data for %d s", w->hostname, w->addrport, timeout ? "and sent " : "", timeout ? timeout : q->minimum_transfer_timeout);
			}
			q->stats->workers_lost++;
			vine_manager_remove_worker(q, w, VINE_WORKER_DISCONNECT_FAILURE);
			removed++;
		}
	}
	list_cursor_delete(cursor);
	return removed;
}

/*
Write the final messages of removed workers within the step budget. A link is closed once its queue fails or makes no
progress (vine_manager_send_made_no_progress()), or, once the queue is written, when the worker closes its side or the
minimum transfer timeout passes, T with the timeout framework on (see departing_link_drain_start()).
*/
void vine_manager_send_to_departing_links(struct vine_manager *q)
{
	int count = list_size(q->departing_links);
	struct departing_link *d;
	while (count-- > 0 && (d = list_pop_head(q->departing_links))) {
		link_poll_set_take(q->poll_set, d->link, LINK_READ | LINK_WRITE);
		if (!d->draining) {
			int state = advance_queue(q, d->lw, d->link, d->timeout, 1);
			if (state < 0) {
				departing_link_delete(d);
				continue;
			}
			if (state > 0) {
				departing_link_drain_start(q, d);
			}
		}
		if (d->draining && (departing_link_drained(q, d) || time(0) - d->draining >= (d->timeout ? d->timeout : q->minimum_transfer_timeout))) {
			departing_link_delete(d);
		} else {
			list_push_tail(q->departing_links, d);
		}
	}
}

void vine_manager_send_depart(struct vine_manager *q, struct link *link, struct link_writer *lw, int timeout)
{
	struct departing_link *d = xxmalloc(sizeof(*d));
	d->link = link;
	d->lw = lw;
	d->draining = 0;
	d->timeout = timeout;
	list_push_tail(q->departing_links, d);
	/* Polled only for room. */
	link_poll_set_add(q->poll_set, d->link, LINK_WRITE, NULL);
}

void vine_manager_send_close_departing(struct vine_manager *q)
{
	/* A final message of a removed worker goes out if its link takes it within a second. The links whose messages went
	 * out then close once their workers closed their sides, within one more second for all of them, so the workers
	 * read the messages (see departing_link_drain_start()). */
	struct list *written = list_create();
	struct departing_link *d;
	while ((d = list_pop_head(q->departing_links))) {
		if ((!d->draining && !link_writer_send_sync(d->lw, timestamp_monotonic() + 1000000, 0)) || !written) {
			departing_link_delete(d);
		} else {
			shutdown(link_fd(d->link), SHUT_WR);
			list_push_tail(written, d);
		}
	}
	if (written) {
		time_t stoptime = time(0) + 1;
		while ((d = list_pop_head(written))) {
			char buffer[65536];
			while (link_read_avail(d->link, buffer, sizeof(buffer), stoptime) > 0) {
			}
			departing_link_delete(d);
		}
		list_delete(written);
	}
}
