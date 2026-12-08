/*
Copyright (C) 2026 The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

#ifndef VINE_MANAGER_PROBE_H
#define VINE_MANAGER_PROBE_H

/*
The timeout framework of the manager and the probe links of workers. A worker that declares its response time X opens
a second connection, its probe link, which carries only keepalive checks and their answers, so the manager judges the
worker by T = 2X whatever waits on the control link. See "Timeouts" and "Probe link" in vine_manager_probe.c. This
module is internal to the manager, and only the manager's thread calls it.
*/

#include "vine_manager.h"

/* Return the timeout of the control queue of worker w: the stall bound when its probe link judges it, else T, or zero
 * while the timeout framework is off for it. */
int vine_manager_probe_queue_timeout(struct vine_manager *q, struct vine_worker_info *w);

/* Return true if the checks on the probe link of worker w judge it, so that its control queue gets the stall bound. */
int vine_manager_probe_judges_worker(struct vine_manager *q, struct vine_worker_info *w);

/* Tell worker w on its probe link the manager's own response time and the bound of a stalled control queue. Return
 * zero if the probe link failed. */
int vine_manager_probe_declare(struct vine_manager *q, struct vine_worker_info *w);

/* Read the whole lines that reached the probe link of worker w without waiting. Return zero when the link failed or
 * carried something other than an answer. Never removes the worker. */
int vine_manager_probe_read(struct vine_manager *q, struct vine_worker_info *w);

/* Send a check on the probe link of worker w when one is due. Return zero when the worker has failed. */
int vine_manager_probe_worker(struct vine_manager *q, struct vine_worker_info *w);

/* Forget the half of a probe link that worker w left waiting under its worker id. */
void vine_manager_probe_unregister(struct vine_manager *q, struct vine_worker_info *w);

/* Pair worker w, which declared X, with its probe link, or wait for the link under its worker id. */
void vine_manager_probe_register(struct vine_manager *q, struct vine_worker_info *w);

/* Handle the first line of a connection that is the probe link of a worker: probe <worker-id>. */
vine_msg_code_t vine_manager_probe_hello(struct vine_manager *q, struct vine_worker_info *temp, const char *line);

#endif
