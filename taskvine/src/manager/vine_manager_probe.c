/*
Copyright (C) 2026 The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

#include "vine_manager_probe.h"
#include "vine_manager.h"
#include "vine_manager_send.h"
#include "vine_protocol.h"
#include "vine_schedule.h"
#include "vine_worker_info.h"

#include "debug.h"
#include "hash_table.h"
#include "link.h"
#include "link_writer.h"
#include "stringtools.h"
#include "timestamp.h"
#include "xxmalloc.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/*
Timeouts. The timeout framework is off by default: every wait uses the timeouts above and the tunings short-timeout,
long-timeout, and min-transfer-timeout. It is on for a worker that declares its response time X (info
response-timeout, the worker's --response-timeout), and for every worker while the manager's response-timeout is set,
until a worker declares its own. A healthy worker then makes progress within X, and the manager judges it failed when it
makes no progress for T = 2X (vine_manager_worker_timeout()):
- every blocking read or write on its link fails after T without progress (link_set_idle_timeout()), within the
  stoptimes that callers keep as outer limits;
- while the manager waits on it, with data queued for it or in a synchronous exchange, it fails when neither a byte
  written to it nor a byte read from it moved for T (worker_made_no_progress(), the one judgment by T);
- a worker that sends nothing gets a keepalive check after T/2 and is removed when it has not answered for T, unless
  keepalive-interval and keepalive-timeout are set; a worker that declared X gets its checks on its probe link (see
  "Probe link" below), where nothing waits ahead of them, and its control queue is judged after a stall bound much
  longer than T while the probe link answers (vine_manager_queue_stall_timeout());
- a data service transfer from or to it fails after T without progress, and a connect-back waits at most 2T;
- the TLS handshake and the password check of a new connection share a deadline of T.

Declared limits: the manager's own steps work under VINE_ROUND_BUDGET, except the synchronous exchanges listed above
vine_manager_recv(), so a worker's X must exceed the longest of those as the worker sees them; and, for a worker
without a probe link, the network must drain the buffers on the path within X/2, or a keepalive check that waits
behind them arrives late.
*/

int vine_manager_worker_timeout(struct vine_manager *q, struct vine_worker_info *w, int otherwise)
{
	int x = (w && w->response_timeout > 0) ? w->response_timeout : q->response_timeout;
	return x > 0 ? 2 * x : otherwise;
}

/*
Probe link. With the timeout framework on, a check on the control link waits behind everything queued ahead of it:
the manager's queue, both kernel buffers, task descriptions, and inline files of up to 64 KiB, so its answer may take
as long as the worker takes to read all of that however healthy the worker is: Lemma NF(c) bounds it by about 328 s
(about 813 s on buffers of 10 MB, timeout/theory-appendix.md, Appendix E.3), and T = 2X there is a heuristic. A worker
that declares X (--response-timeout) therefore opens a second connection to the manager's port once it has sent its
greeting, authenticated as the control link is (TLS and password), whose first line is probe <worker-id>. The
manager pairs it with the worker of that id in probe_rendezvous, whichever half arrives first, and from then on sends
its keepalive checks there. The probe link carries only check from the manager and the answers info round-stats and
alive from the worker; any other line is a protocol error that removes the worker. The manager sends a check only
after the last one was answered, so at most one check lies ahead of a check, and the worker reads the link in every
round of its main loop and answers in the round that reads it. Losing the probe link removes the worker, through the
same removal as the control link. The control link keeps its own judgment of a queue that makes no progress
(vine_manager_send_made_no_progress()), after the stall bound below instead of T while the probe link judges the worker.
A worker that declares no X opens no probe link, and its checks stay on the control link. The same link carries the
worker's checks of the manager the other way (see "Workers judge the manager" below): the manager declares its own X_M
there (response-timeout), the worker sends check, and the manager answers alive.

The timeout on the probe link (timeout/theory.md, section 6.1). The X that a worker declares bounds the wall-clock
time of one of its rounds plus one crossing of the path. Nothing lies ahead of a check, since the manager sends the
next one only after the answer, so the worker reads it in the round in progress when it arrives or in the next, and
answers in the round that reads it, on a link that holds nothing else. The answer therefore reaches the manager
within two rounds and two crossings of the check's handover: at most 2X. The check is written when it is handed
over, and the manager reads the probe link before it declares (vine_manager_probe_worker()), so neither its notice delay
nor its service interval enters. T = 2X is the accuracy floor on the probe link (tolerance 1) while the worker keeps its
declared X. The worker reads the bodies of puts and tasks in pieces within its rounds (the whole-message rule above
ROUND_BUDGET in vine_worker.c), so it answers on the probe link in every round, also in the middle of a large put,
and the answer on the probe link is the only evidence of the judgment (vine_manager_probe_worker()). A stopped worker is
removed within about 1.5 T with the interval T/2, whatever the manager keeps sending it. On the control link the same 2X
is a heuristic, since everything queued ahead of a check delays its answer.
*/
#define VINE_PROBE_ROUNDS 2

static int vine_manager_probe_timeout(struct vine_manager *q, struct vine_worker_info *w)
{
	int x = (w && w->response_timeout > 0) ? w->response_timeout : q->response_timeout;
	return x > 0 ? VINE_PROBE_ROUNDS * x : 0;
}

/*
The control queue of a worker judged by its probe link. The answers on the probe link show that the worker's loop
runs, and that loop reads its control link in every round. A queue on the control link that takes no data meanwhile
therefore waits only for room that the worker's reads made and that the worker's kernel has not yet shown the manager's,
which takes up to d_L = o_max + RTO_cap + 4d + d_a after a lost window update (timeout/theory-appendix.md, Lemma W).
A judgment by room is accurate only from the accuracy floor of the room constructions (Theorem A.8(b) and (e)): c_W =
3d + d_a + 3 d_L + epsilon_W + 4 J_W above the time the party takes to make the room, which the probe's T bounds here,
since the worker reads everything that arrived within a round. With the numbers of Appendix E.4 (o_max = 0, RTO_cap =
TCP_RTO_MAX = 120 s, d = 0.2 s, d_a = d + 0.2 s, epsilon_W and J_W of 1.5 s each), d_L is about 121 s and c_W about
372 s. A stalled control queue of such a worker is therefore judged after T + VINE_QUEUE_STALL_SLACK, not after T:
at T = 4 s the judgment after T was a judgment by room about 90 times below its accuracy floor, which a full socket on a
lossy path or a slow proxy could fail. A worker whose probe link is silent is removed by vine_manager_probe_worker()
after T, so a stopped worker is removed as fast as before. The tuning queue-stall-timeout sets the bound instead.
Synchronous exchanges (flush_worker_queue_reading()) keep T, because the manager's own loop waits in them, and a worker
without a probe link keeps T too.
*/
#define VINE_QUEUE_STALL_SLACK 372

static int vine_manager_queue_stall_timeout(struct vine_manager *q, int timeout)
{
	return q->queue_stall_timeout > 0 ? q->queue_stall_timeout : timeout + VINE_QUEUE_STALL_SLACK;
}

/* The interval and the timeout of the checks on a worker's probe link: T/2 and T unless keepalives are set. */
static int probe_check_timeout(struct vine_manager *q, struct vine_worker_info *w)
{
	return q->keepalive_timeout >= 0 ? q->keepalive_timeout : vine_manager_probe_timeout(q, w);
}

static int probe_check_interval(struct vine_manager *q, struct vine_worker_info *w)
{
	return q->keepalive_interval >= 0 ? q->keepalive_interval : probe_check_timeout(q, w) / 2;
}

/* Whether the checks on the probe link judge the worker, so that its control queue gets the stall bound. */
int vine_manager_probe_judges_worker(struct vine_manager *q, struct vine_worker_info *w)
{
	return w->probe_link && probe_check_interval(q, w) > 0 && probe_check_timeout(q, w) > 0;
}

/* The timeout of the control queue of a worker: the stall bound when its probe link judges it, else T or zero. */
int vine_manager_probe_queue_timeout(struct vine_manager *q, struct vine_worker_info *w)
{
	int timeout = vine_manager_worker_timeout(q, w, 0);
	if (timeout && vine_manager_probe_judges_worker(q, w)) {
		return vine_manager_queue_stall_timeout(q, timeout);
	}
	return timeout;
}

/*
Tell a worker on its probe link the manager's own response time X_M and the bound of a stalled control queue, both in
seconds: response-timeout <X_M> <bound>, with zeros while the manager declares no X_M. A worker that knows X_M judges
the manager as the manager judges it (see "Workers judge the manager" below). Returns zero if the probe link failed.
*/
int vine_manager_probe_declare(struct vine_manager *q, struct vine_worker_info *w)
{
	int x = q->manager_response_timeout;
	int bound = x > 0 ? vine_manager_queue_stall_timeout(q, VINE_PROBE_ROUNDS * x) : 0;
	char line[64];
	int length = snprintf(line, sizeof(line), "response-timeout %d %d\n", x, bound);
	debug(D_VINE, "tx probe to %s (%s): %.*s", w->hostname, w->addrport, length - 1, line);
	link_writer_push(w->probe_lw, line, length);
	return link_writer_send_async(w->probe_lw, 0);
}

/*
Workers judge the manager. A worker that knows X_M (manager-response-timeout, sent at the pairing of the probe link
and whenever it changes) sends check on its probe link when it has heard nothing from the manager on either link for
T_M / 2, T_M = VINE_PROBE_ROUNDS X_M, and leaves the manager when that check stays unanswered for T_M with nothing read
on either link since it was sent. The manager reads urgent links first in each step (probe links are urgent in the
poll set, poll_active_workers()) and answers alive at once, so X_M must bound one step of vine_wait() as a worker sees
it, VINE_ROUND_BUDGET and the synchronous exchanges included, plus one crossing. Without X_M a worker keeps the old
judgment of its control queue.
*/

/* The most lines that one read of a probe link handles. An answer is two lines, so more is left for the next step. */
#define VINE_PROBE_LINES 8

/*
Read the whole lines that reached a worker's probe link without waiting. Returns zero when the link failed or carried
something other than an answer, which the caller handles: this never removes the worker, so it is safe inside an
iteration of worker_table.
*/
int vine_manager_probe_read(struct vine_manager *q, struct vine_worker_info *w)
{
	char line[VINE_LINE_MAX];
	int lines = 0;
	while (lines < VINE_PROBE_LINES && link_buffer_has_line(w->probe_link) == 1) {
		if (link_readline(w->probe_link, line, sizeof(line), LINK_NOWAIT) <= 0) {
			debug(D_VINE, "worker %s (%s) lost its probe link", w->hostname, w->addrport);
			return 0;
		}
		lines++;
		debug(D_VINE, "rx probe from %s (%s): %s", w->hostname, w->addrport, line);
		if (!strcmp(line, "alive")) {
			w->probe_sent = 0;
			w->probe_answer = timestamp_monotonic();
		} else if (!strcmp(line, "check")) {
			/* The worker judges the manager: answer within this step, on a link that holds only answers. */
			debug(D_VINE, "tx probe to %s (%s): alive", w->hostname, w->addrport);
			link_writer_push(w->probe_lw, "alive\n", 6);
			if (!link_writer_send_async(w->probe_lw, 0)) {
				return 0;
			}
		} else if (string_prefix_is(line, "info round-stats ")) {
			vine_manager_handle_info(q, w, line);
		} else {
			debug(D_VINE, "worker %s (%s) sent an unexpected message on its probe link: %s", w->hostname, w->addrport, line);
			return 0;
		}
	}
	return 1;
}

/*
Keepalives on the probe link: a check after the interval without one outstanding, and removal when a check stays
unanswered for T. Unless set, the interval and the timeout are T/2 and T of the probe link. Returns zero when the
worker has failed.

The judgment counts only the answers on the probe link, the probe channel of timeout/theory.md (Definition 1.20): the
worker never waits for the manager in its main loop and serves the probe link first in every round, so a healthy
worker answers within 2X however much the manager sends it on the control link, and nothing written there can delay
the removal of a stopped worker. A queue on the control link that stops moving is still judged by
vine_manager_send_made_no_progress(), after the stall bound (vine_manager_queue_stall_timeout()).
*/

int vine_manager_probe_worker(struct vine_manager *q, struct vine_worker_info *w)
{
	int timeout = probe_check_timeout(q, w);
	int interval = probe_check_interval(q, w);
	if (interval <= 0) {
		return 1;
	}
	timestamp_t now = timestamp_monotonic();
	if (!w->probe_sent) {
		if (now - w->probe_answer >= (timestamp_t)interval * 1000000) {
			link_writer_push(w->probe_lw, "check\n", 6);
			if (!link_writer_send_async(w->probe_lw, 0)) {
				debug(D_VINE, "Failed to send a check on the probe link of worker %s (%s).", w->hostname, w->addrport);
				return 0;
			}
			debug(D_VINE, "Sent a check on the probe link of worker %s (%s)", w->hostname, w->addrport);
			w->probe_sent = now;
		}
		return 1;
	}
	/* A check of a few bytes on an otherwise empty link leaves at once; this only finishes a write that a full
	 * socket took in part. */
	if (!link_writer_empty(w->probe_lw) && !link_writer_send_async(w->probe_lw, 0)) {
		return 0;
	}
	if (now - w->probe_sent >= (timestamp_t)timeout * 1000000) {
		/* An answer that reached the link but was not read yet counts, even after a long step of the manager's
		 * own: read it before declaring. */
		if (!vine_manager_probe_read(q, w)) {
			return 0;
		}
		if (w->probe_sent) {
			debug(D_VINE, "Removing worker %s (%s): hasn't answered a check on its probe link for more than %d s", w->hostname, w->addrport, timeout);
			return 0;
		}
	}
	return 1;
}

/* Forget the probe link half that a connection left waiting under its worker id. */
void vine_manager_probe_unregister(struct vine_manager *q, struct vine_worker_info *w)
{
	if (!w->probe_key) {
		return;
	}
	if (hash_table_lookup(q->probe_rendezvous, w->probe_key) == w) {
		hash_table_remove(q->probe_rendezvous, w->probe_key);
	}
	free(w->probe_key);
	w->probe_key = NULL;
}

/*
Make the connection temp the probe link of worker w, and delete temp's own entry. temp has not identified as a worker,
so it holds no tasks, files, or transfers, and nothing but worker_table, the capacity index, the poll set, and the
rendezvous refers to it. Its queue is dropped: nothing may be queued on a probe link but checks.
*/
static void probe_attach(struct vine_manager *q, struct vine_worker_info *w, struct vine_worker_info *temp)
{
	vine_manager_probe_unregister(q, w);
	vine_manager_probe_unregister(q, temp);
	vine_manager_send_unwatch(q, temp);
	hash_table_remove(q->worker_table, temp->hashkey);
	vine_schedule_capacity_index_remove(q, temp);

	w->probe_link = temp->link;
	temp->link = NULL;
	link_poll_set_add(q->poll_set, w->probe_link, LINK_READ, w);
	/* Checks of the worker are read first in every step. */
	link_poll_set_urgent(q->poll_set, w->probe_link, 1);
	link_set_idle_timeout(w->probe_link, vine_manager_probe_timeout(q, w));
	w->probe_sent = 0;
	w->probe_answer = timestamp_monotonic();

	debug(D_VINE, "worker %s (%s) opened its probe link from %s", w->hostname, w->addrport, temp->addrport);
	vine_worker_delete(temp);
	/* A failure shows when the next check is sent or read, which removes the worker outside this handler. */
	vine_manager_probe_declare(q, w);
}

/* A worker that declared X waits for its probe link, or takes the one that arrived first. */
void vine_manager_probe_register(struct vine_manager *q, struct vine_worker_info *w)
{
	if (w->response_timeout <= 0 || !w->workerid || w->probe_link || w->probe_key || w->type != VINE_WORKER_TYPE_WORKER) {
		return;
	}
	struct vine_worker_info *temp = hash_table_lookup(q->probe_rendezvous, w->workerid);
	if (!temp) {
		w->probe_key = xxstrdup(w->workerid);
		hash_table_insert(q->probe_rendezvous, w->probe_key, w);
	} else if (temp->type == VINE_WORKER_TYPE_UNKNOWN) {
		w->probe_lw = link_writer_create(temp->link);
		if (w->probe_lw) {
			probe_attach(q, w, temp);
		}
	}
}

/*
The first line of a connection that is the probe link of a worker: probe <worker-id>. Pair it with its worker, or
leave it waiting until the worker declares X. A connection that waits too long is removed like any connection that
never identified (ask_for_workers_updates()).
*/
vine_msg_code_t vine_manager_probe_hello(struct vine_manager *q, struct vine_worker_info *temp, const char *line)
{
	char id[VINE_LINE_MAX];
	if (temp->type != VINE_WORKER_TYPE_UNKNOWN || temp->probe_key || sscanf(line, "probe %s", id) != 1) {
		return VINE_MSG_FAILURE;
	}
	struct vine_worker_info *w = hash_table_lookup(q->probe_rendezvous, id);
	if (!w) {
		temp->probe_key = xxstrdup(id);
		hash_table_insert(q->probe_rendezvous, temp->probe_key, temp);
		debug(D_VINE, "probe link %s waits for worker %s", temp->addrport, id);
		return VINE_MSG_PROCESSED;
	}
	if (w->type != VINE_WORKER_TYPE_WORKER) {
		return VINE_MSG_FAILURE;
	}
	w->probe_lw = link_writer_create(temp->link);
	if (!w->probe_lw) {
		return VINE_MSG_FAILURE;
	}
	probe_attach(q, w, temp);
	return VINE_MSG_PROCESSED_MOVED;
}
