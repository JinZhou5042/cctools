/*
Copyright (C) 2022- The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

#ifndef VINE_WORKER_INFO_H
#define VINE_WORKER_INFO_H

#include "taskvine.h"
#include "vine_resources.h"

#include "domain_name.h"
#include "hash_table.h"
#include "link.h"
#include "itable.h"

typedef enum {
	VINE_WORKER_TYPE_UNKNOWN = 1,    // connection has not yet identified itself
	VINE_WORKER_TYPE_WORKER  = 2,    // connection is known to be a worker
	VINE_WORKER_TYPE_STATUS  = 4,    // connection is known to be a status client
} vine_worker_type_t;

struct vine_worker_info {
	/* Type of connection: unknown, worker, status client. */
	vine_worker_type_t type;

	/* Connection to the worker or other client. */
	struct link *link;

	/* Everything sent to the worker. */
	struct link_writer *lw;

	/* Entry in the manager's sending_workers, or NULL. */
	struct list_cursor *sending;

	/* Entry in the manager's send_held_workers, or NULL. */
	struct list_cursor *send_held;

	/* Static properties reported by worker when it connects. */
	char *hostname;
	char *os;
	char *arch;
	char *version;
	char *factory_name;
	char *workerid;

	/* Remote address of worker. */
	char *addrport;

	/* Hash key used to locally identify this worker. */
	char *hashkey;

	/* Host (address or hostname) and port where this worker will accept transfers from peers. */
	char transfer_host[DOMAIN_NAME_MAX];
	int  transfer_port;
	int  transfer_port_active;
	char *transfer_url;       /* worker(ip)?://transfer_addr:transfer_port */

	/* Response time X in seconds that the worker declared (info response-timeout), or zero. The manager judges the
	 * worker failed when it makes no progress for T = 2X, see vine_manager_worker_timeout(). */
	int  response_timeout;

	/* The probe link of a worker that declared X (see "Probe link" in vine_manager_probe.c): a second connection that
	 * carries only the manager's checks and the worker's answers, so nothing lies ahead of a check. probe_lw writes
	 * the checks. probe_sent is when the outstanding check was handed to probe_lw, zero when none is outstanding, and
	 * probe_answer when the last answer arrived. All are null or zero while the worker has no probe link. */
	struct link *probe_link;
	struct link_writer *probe_lw;
	timestamp_t probe_sent;
	timestamp_t probe_answer;

	/* The worker id under which this connection waits in the manager's probe_rendezvous for its other half, or null:
	 * a worker that declared X waits for its probe link, and a probe link that arrived first waits for its worker. */
	char *probe_key;

	/* Worker condition that may affect task start or cancellation. */
	int  draining;                          // if 1, worker does not accept anymore tasks. It is shutdown if no task running.
	int  pending_removal;                   // if not 0, the vine_worker_disconnect_reason_t with which the worker will be removed
	                                        // by disconnect_failed_workers. Such a worker is not in worker_table, but may still be
	                                        // reachable from tasks and replica sets, which should skip it.
	int  alarm_slow_worker;                 // if 1, no task has finished since a slow running task triggered a disconnection.
	                                        // 0 otherwise. A 2nd task triggering disconnection will cause the worker to disconnect
	int64_t     end_time;                   // epoch time (in seconds) at which the worker terminates
	                                        // If -1, means the worker has not reported in. If 0, means no limit.

	/* Resources and features that describe this worker. */
	struct vine_resources *resources;
	struct hash_table     *features;

	/* Current files and tasks that have been transfered to this worker */
	struct hash_table   *current_files;
	struct itable       *current_tasks;
	struct itable		*current_libraries;

	/* Dynamic information summed by count_worker_resources. */
	int	    tasks_committed;         /* # tasks at worker in any state. */
	int	    tasks_running;           /* # tasks at worker in RUNNING state */
	int	    tasks_waiting_retrieval; /* # tasks at worker in the WAITING_RETRIEVAL state */
	int         dynamic_tasks_running;   /* # tasks last reported by worker actually executing. */
	
	/* Accumulated stats about tasks about this worker. */
	int         finished_tasks;
	int64_t     total_tasks_complete;
	int64_t     total_bytes_transferred;
	int         forsaken_tasks;
	int64_t     inuse_cache;

	timestamp_t total_task_time;
	timestamp_t total_transfer_time;
	timestamp_t last_transfer_failure;
	timestamp_t start_time;
	timestamp_t last_msg_recv_time;
	timestamp_t last_update_msg_time;
	timestamp_t last_failure_time;

	/* consecutive failed peer transfers with worker serving as source or destination */
	int xfer_streak_bad_source_counter;

	/* consecutive failed peer transfers with worker serving as destination or destination */
	int xfer_streak_bad_destination_counter;

	/* total transfers */
	int xfer_total_good_source_counter;
	int xfer_total_bad_source_counter;
	int xfer_total_good_destination_counter;
	int xfer_total_bad_destination_counter;

	int incoming_xfer_counter;
	int outgoing_xfer_counter;
	int outgoing_checkpoints; /* Checkpoints that the worker sends to the manager's data service, counted apart. */

	/* The host whose network link the worker shares with the other workers of its hostname, from the time it reported
	 * one (vine_current_transfers_attach_host()), else NULL. */
	struct vine_transfer_host *transfer_host_load;
};

struct vine_worker_info * vine_worker_create( struct link * lnk );
void vine_worker_delete( struct vine_worker_info *w );

struct jx * vine_worker_to_jx( struct vine_worker_info *w );
#endif
