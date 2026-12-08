/*
Copyright (C) 2026 The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

#ifndef VINE_MANAGER_SEND_H
#define VINE_MANAGER_SEND_H

/*
The send path of the manager: every write to a worker goes through the worker's queue (w->lw), which the manager
writes without waiting when its link has room, within the budget of a step of vine_wait(). Queues that fail or make
no progress remove their workers (vine_manager_send_made_no_progress()). The links of removed workers keep their
sealed queues as departing links until their final messages are written. The functions that queue data
(vine_manager_send() and others) are declared in vine_manager.h. This module is internal to the manager, and only the manager's thread calls it.
*/

#include "vine_manager.h"

struct link;
struct link_writer;

/* Return true if the queue lw on link has data and made no progress: with a timeout, neither a byte written nor a
 * byte read for timeout seconds, else no byte written for min-transfer-timeout. */
int vine_manager_send_made_no_progress(struct vine_manager *q, struct link_writer *lw, struct link *link, int timeout);

/* Visit worker w in vine_manager_send_to_workers() while its queue holds data, and watch its link for room. */
void vine_manager_send_watch(struct vine_manager *q, struct vine_worker_info *w);

/* Stop visiting worker w in vine_manager_send_to_workers(), and stop watching its link for room. */
void vine_manager_send_unwatch(struct vine_manager *q, struct vine_worker_info *w);

/* Write everything queued for worker w, waiting up to long-timeout. Return zero if the queue failed. */
int vine_manager_send_flush(struct vine_manager *q, struct vine_worker_info *w);

/* Write queued data to the workers whose links have room, within the step budget, and remove the workers whose queue
 * failed or made no progress. Return the number of workers removed. */
int vine_manager_send_to_workers(struct vine_manager *q);

/* Keep link and its sealed queue lw, of a removed worker with T = timeout (or zero), until the final message is written
 * and the worker closes its side. */
void vine_manager_send_depart(struct vine_manager *q, struct link *link, struct link_writer *lw, int timeout);

/* Write the final messages of removed workers within the step budget, and close the links that are done. */
void vine_manager_send_to_departing_links(struct vine_manager *q);

/* At the deletion of the manager, write the final messages of removed workers within about a second, and close every
 * departing link. */
void vine_manager_send_close_departing(struct vine_manager *q);

#endif
