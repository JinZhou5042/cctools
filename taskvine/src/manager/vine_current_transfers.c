/*
Copyright (C) 2022- The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

#include "vine_current_transfers.h"
#include "macros.h"
#include "vine_file_replica.h"
#include "vine_file_replica_table.h"
#include "vine_blocklist.h"
#include "vine_manager.h"
#include "xxmalloc.h"

#include <string.h>

#include "debug.h"

struct vine_transfer_pair {
	struct vine_worker_info *dest_worker;
	struct vine_worker_info *source_worker;
	char *source_url;
	int checkpoint;			      /* Set for a checkpoint, counted in the source's outgoing_checkpoints. */
	timestamp_t start_time;		      /* When the transfer was requested, which orders a host's transfers. */
	struct vine_transfer_host *host;      /* The source worker's host, or null. */
	int64_t host_bytes;		      /* The size of the source's replica, counted in the host's bytes. */
	int rated;			      /* Set for a large file sent to another host, counted in the host's rate. */
	struct vine_transfer_pair *host_prev; /* Neighbors in the host's transfers to workers, in the order they started. */
	struct vine_transfer_pair *host_next;
};

/*
The rate at which a host sends files to workers on other hosts is its bytes sent over the time during which it sent
any, so it measures the host's link whatever the number of transfers that share it. Only files of at least
HOST_RATE_MIN_BYTES count, because the fork and connection of each transfer dominate the time of a smaller one. The
evidence halves once it spans HOST_RATE_WINDOW of sending, so the rate follows the last tens of seconds, and the rate is
known once the evidence holds HOST_RATE_MIN_SENDS sends. A host is slow when its rate is below the highest rate that any
host reached (q->transfer_rate_peak) by HOST_RATE_SLOW_FACTOR. On the cluster the peak was 790-880 MB/s, hosts with 1 Gb/s
links sent 32 MB files at 40-80 MB/s as the manager measures them, and the others at 150-450 MB/s under load. A
comparison with the mean rate of the hosts was tried first and failed: once a slow host congested its readers, the
other hosts' rates fell with it, and the slow host no longer counted as slow.
*/
#define HOST_RATE_MIN_BYTES ((int64_t)1 << 20)
#define HOST_RATE_WINDOW ((timestamp_t)30000000)
#define HOST_RATE_MIN_SENDS 4
#define HOST_RATE_SLOW_FACTOR 8

/* The outgoing transfer records of the workers of one host, as their hostname names it, in q->transfer_hosts. */
struct vine_transfer_host {
	char *name;
	int refs;			   /* Workers attached to it plus its records, which keep it after its workers leave. */
	int sends;			   /* Its transfers to workers. */
	int64_t bytes;			   /* The sizes of the source replicas of those transfers. */
	int checkpoints;		   /* Its checkpoints. */
	struct vine_transfer_pair *oldest; /* Its transfers to workers in the order they started. */
	struct vine_transfer_pair *newest;
	int large_sends;       /* Its transfers to workers of files of at least HOST_RATE_MIN_BYTES. */
	timestamp_t rate_mark; /* When its time of sending was last counted. */
	timestamp_t rate_time; /* The time during which it sent such files, the evidence of its rate. */
	double rate_bytes;     /* The bytes of such files that it sent within rate_time. */
	double rate_sends;     /* Their number. */
	double rate;	       /* rate_bytes per second of rate_time once known, else 0. */
};

static void host_set_rate(struct vine_manager *q, struct vine_transfer_host *h, double rate)
{
	h->rate = rate;
	if (rate > q->transfer_rate_peak) {
		q->transfer_rate_peak = rate;
	}
}

/* Count the time during which host h sent large files since it was last counted, and a large file of bytes that it
 * finished sending, if any. Called before the number of its large sends changes. */
static void host_count_rate(struct vine_manager *q, struct vine_transfer_host *h, int64_t bytes)
{
	timestamp_t now = timestamp_get();
	if (h->large_sends > 0 && now > h->rate_mark) {
		h->rate_time += now - h->rate_mark;
	}
	h->rate_mark = now;
	if (bytes > 0) {
		h->rate_bytes += bytes;
		h->rate_sends++;
	}
	if (h->rate_time > HOST_RATE_WINDOW) {
		h->rate_time /= 2;
		h->rate_bytes /= 2;
		h->rate_sends /= 2;
	}
	host_set_rate(q, h, h->rate_sends >= HOST_RATE_MIN_SENDS && h->rate_time > 0 ? h->rate_bytes * 1000000.0 / h->rate_time : 0);
}

static void host_unref(struct vine_manager *q, struct vine_transfer_host *h)
{
	if (--h->refs == 0) {
		hash_table_remove(q->transfer_hosts, h->name);
		free(h->name);
		free(h);
	}
}

void vine_current_transfers_attach_host(struct vine_manager *q, struct vine_worker_info *w)
{
	vine_current_transfers_detach_host(q, w);
	struct vine_transfer_host *h = hash_table_lookup(q->transfer_hosts, w->hostname);
	if (!h) {
		h = xxcalloc(1, sizeof(*h));
		h->name = xxstrdup(w->hostname);
		hash_table_insert(q->transfer_hosts, h->name, h);
	}
	h->refs++;
	w->transfer_host_load = h;
}

void vine_current_transfers_detach_host(struct vine_manager *q, struct vine_worker_info *w)
{
	if (w->transfer_host_load) {
		host_unref(q, w->transfer_host_load);
		w->transfer_host_load = NULL;
	}
}

timestamp_t vine_current_transfers_host_load(struct vine_worker_info *w, int *sends, int64_t *bytes, int *checkpoints)
{
	struct vine_transfer_host *h = w->transfer_host_load;
	*sends = h ? h->sends : 0;
	*bytes = h ? h->bytes : 0;
	*checkpoints = h ? h->checkpoints : 0;
	return h && h->oldest ? h->oldest->start_time : 0;
}

int vine_current_transfers_host_is_slow(struct vine_manager *q, struct vine_worker_info *w)
{
	struct vine_transfer_host *h = w->transfer_host_load;
	return h && h->rate > 0 && h->rate * HOST_RATE_SLOW_FACTOR < q->transfer_rate_peak;
}

static struct vine_transfer_pair *vine_transfer_pair_create(struct vine_manager *q, struct vine_worker_info *dest_worker, struct vine_worker_info *source_worker, const char *source_url, const char *cachename, int checkpoint)
{
	struct vine_transfer_pair *t = xxcalloc(1, sizeof(struct vine_transfer_pair));
	t->checkpoint = checkpoint;
	t->dest_worker = dest_worker;
	t->source_worker = source_worker;
	t->source_url = source_url ? xxstrdup(source_url) : 0;
	t->start_time = timestamp_get();

	if (t->dest_worker) {
		t->dest_worker->incoming_xfer_counter++;
	}
	if (t->source_worker && t->checkpoint) {
		t->source_worker->outgoing_checkpoints++;
	} else if (t->source_worker) {
		t->source_worker->outgoing_xfer_counter++;
	}
	if (t->source_worker && t->source_worker->transfer_host_load) {
		struct vine_transfer_host *h = t->source_worker->transfer_host_load;
		t->host = h;
		h->refs++;
		if (t->checkpoint) {
			h->checkpoints++;
		} else {
			struct vine_file_replica *replica = cachename ? vine_file_replica_table_lookup(source_worker, cachename) : 0;
			t->host_bytes = replica ? MAX(replica->size, 0) : 0;
			t->rated = t->host_bytes >= HOST_RATE_MIN_BYTES && dest_worker && dest_worker->transfer_host_load != h;
			if (t->rated) {
				host_count_rate(q, h, 0);
				h->large_sends++;
			}
			h->sends++;
			h->bytes += t->host_bytes;
			t->host_prev = h->newest;
			if (h->newest) {
				h->newest->host_next = t;
			} else {
				h->oldest = t;
			}
			h->newest = t;
		}
	}

	return t;
}

static void vine_transfer_pair_delete(struct vine_manager *q, struct vine_transfer_pair *p)
{
	if (p) {
		if (p->dest_worker) {
			p->dest_worker->incoming_xfer_counter--;
		}
		if (p->source_worker && p->checkpoint) {
			p->source_worker->outgoing_checkpoints--;
		} else if (p->source_worker) {
			p->source_worker->outgoing_xfer_counter--;
		}
		if (p->host && p->checkpoint) {
			p->host->checkpoints--;
		} else if (p->host) {
			struct vine_transfer_host *h = p->host;
			if (p->rated) {
				host_count_rate(q, h, 0);
				h->large_sends--;
			}
			h->sends--;
			h->bytes -= p->host_bytes;
			if (p->host_prev) {
				p->host_prev->host_next = p->host_next;
			} else {
				h->oldest = p->host_next;
			}
			if (p->host_next) {
				p->host_next->host_prev = p->host_prev;
			} else {
				h->newest = p->host_prev;
			}
		}
		if (p->host) {
			host_unref(q, p->host);
		}
		free(p->source_url);
		free(p);
	}
}

static char *add_record(struct vine_manager *q, struct vine_worker_info *dest_worker, struct vine_worker_info *source_worker, const char *source_url, const char *cachename, int checkpoint)
{
	cctools_uuid_t uuid;
	cctools_uuid_create(&uuid);

	char *transfer_id = strdup(uuid.str);
	struct vine_transfer_pair *t = vine_transfer_pair_create(q, dest_worker, source_worker, source_url, cachename, checkpoint);

	hash_table_insert(q->current_transfer_table, transfer_id, t);
	return transfer_id;
}

// add a current transaction to the transfer table
char *vine_current_transfers_add(struct vine_manager *q, struct vine_worker_info *dest_worker, struct vine_worker_info *source_worker, const char *source_url, const char *cachename)
{
	return add_record(q, dest_worker, source_worker, source_url, cachename, 0);
}

char *vine_current_transfers_add_checkpoint(struct vine_manager *q, struct vine_worker_info *source_worker, const char *source_url, const char *cachename)
{
	return add_record(q, NULL, source_worker, source_url, cachename, 1);
}

// remove a completed transaction from the transfer table - i.e. open the source to an additional transfer
int vine_current_transfers_remove(struct vine_manager *q, const char *id)
{
	struct vine_transfer_pair *p;
	p = hash_table_remove(q->current_transfer_table, id);
	if (p) {
		vine_transfer_pair_delete(q, p);
		return 1;
	} else {
		return 0;
	}
}

void set_throttle(struct vine_manager *m, struct vine_worker_info *w, int is_destination)
{
	if (!w) {
		return;
	}

	int good;
	int bad;
	int streak;

	int grace = 5; // XXX: make tunable parameter: q->consecutieve_max_xfer_errors;
	const char *dir;

	if (is_destination) {
		good = w->xfer_total_good_destination_counter;
		bad = w->xfer_total_bad_destination_counter;
		streak = w->xfer_streak_bad_destination_counter;
		dir = "destination";
		// since worker can talk to manager, probably the issue is with sources. Give more chances to
		// destinations.
		grace *= 2;
	} else {
		good = w->xfer_total_good_source_counter;
		bad = w->xfer_total_bad_source_counter;
		streak = w->xfer_streak_bad_source_counter;
		dir = "source";
	}

	debug(D_VINE, "Setting transfer failure (%d,%d/%d) timestamp on %s worker: %s:%d", streak, bad, good + bad, dir, w->hostname, w->transfer_port);

	w->last_transfer_failure = timestamp_get();

	/* first error treat as a normal error */
	if (streak < grace) {
		return;
	}

	if (good <= bad) {
		/* this worker has failed more often than not, release it. */
		notice(D_VINE, "Releasing worker %s because of repeated %s transfer failures: %d/%d", dir, w->addrport, bad, bad + good);
		vine_manager_mark_worker_for_removal(m, w, VINE_WORKER_DISCONNECT_XFER_ERRORS);
	}
}

int vine_current_transfers_set_failure(struct vine_manager *q, char *id, const char *cachename)
{
	struct vine_transfer_pair *p = hash_table_lookup(q->current_transfer_table, id);

	/* If there is no matching transfer record, then it means a worker failed and the record was removed b/c of wipe_worker. */
	if (!p) {
		return 0;
	}

	struct vine_worker_info *source_worker = p->source_worker;
	struct vine_worker_info *dest_worker = p->dest_worker;
	char *source_url = p->source_url;

	/* If p is valid, the elements of p should always be valid, because a failed worker causes the transfer record to be removed,
	 * not nulled out. This shouldn't happen, but we check and emit an error just in case. */
	if (!source_worker || !dest_worker) {
		if (!source_worker && !source_url) {
			debug(D_ERROR, "%s: transfer record for file %s with id %s is found, but source worker is null", __func__, cachename, id);
		}
		if (!dest_worker) {
			debug(D_ERROR, "%s: transfer record for file %s with id %s is found, but destination worker is null", __func__, cachename, id);
		}
		return 0;
	}

	/* The transfer is considered a worker fault only if the replica exists on the source worker
	 * and its state is VINE_FILE_REPLICA_STATE_READY, meaning the source has the replica but, for
	 * some reason, failed to transfer it to the destination. */
	struct vine_file_replica *source_replica = vine_file_replica_table_lookup(source_worker, cachename);
	if (source_replica && source_replica->state == VINE_FILE_REPLICA_STATE_READY) {
		debug(D_VINE, "Unable to transfer a READY replica from %s (%s) to %s (%s) for file %s \n", source_worker->hostname, source_worker->addrport, dest_worker->hostname, dest_worker->addrport, cachename);

		source_worker->xfer_streak_bad_source_counter++;
		source_worker->xfer_total_bad_source_counter++;
		set_throttle(q, source_worker, 0);

		dest_worker->xfer_streak_bad_destination_counter++;
		dest_worker->xfer_total_bad_destination_counter++;
		set_throttle(q, dest_worker, 1);
		return 1;
	}

	return 0;
}

void vine_current_transfers_set_success(struct vine_manager *q, char *id)
{
	struct vine_transfer_pair *p = hash_table_lookup(q->current_transfer_table, id);

	if (!p) {
		return;
	}

	/* A large file sent to a worker on another host counts in the rate of its source's host. */
	if (p->rated) {
		host_count_rate(q, p->host, p->host_bytes);
	}

	struct vine_worker_info *source = p->source_worker;
	if (source) {
		vine_blocklist_unblock(q, source->addrport);

		source->xfer_streak_bad_source_counter = 0;
		source->xfer_total_good_source_counter++;
	}

	struct vine_worker_info *dest_worker = p->dest_worker;
	if (dest_worker) {
		vine_blocklist_unblock(q, dest_worker->addrport);

		dest_worker->xfer_streak_bad_destination_counter = 0;
		dest_worker->xfer_total_good_destination_counter++;
	}
}

// return true if a transfer fetches its file from its origin rather than from another worker
int vine_current_transfers_from_origin(struct vine_manager *q, const char *id)
{
	struct vine_transfer_pair *p = hash_table_lookup(q->current_transfer_table, id);
	return p && !p->source_worker;
}

// count the number transfers coming from a specific remote url (not a worker)
int vine_current_transfers_url_in_use(struct vine_manager *q, const char *source)
{
	char *id;
	struct vine_transfer_pair *t;

	int c = 0;
	HASH_TABLE_ITERATE(q->current_transfer_table, id, t)
	{
		/* Each transfer owns a copy of its source URL, so compare contents. */
		if (source && t->source_url && !strcmp(source, t->source_url)) {
			c++;
		}
	}
	return c;
}

// remove all transactions involving a worker from the transfer table - if a worker failed or is being deleted
// intentionally
int vine_current_transfers_wipe_worker(struct vine_manager *q, struct vine_worker_info *w)
{
	debug(D_VINE, "Removing instances of worker from transfer table");

	int removed = 0;
	if (!w) {
		return removed;
	}

	struct list *ids_to_remove = list_create();

	char *id;
	struct vine_transfer_pair *t;

	HASH_TABLE_ITERATE(q->current_transfer_table, id, t)
	{
		if (t->dest_worker == w || t->source_worker == w) {
			list_push_tail(ids_to_remove, xxstrdup(id));
		}
	}

	// BUG: Inefficient, implement safe remove in hash table
	char *transfer_id;
	while ((transfer_id = list_pop_head(ids_to_remove))) {
		vine_current_transfers_remove(q, transfer_id);
		free(transfer_id);
		removed++;
	}

	list_delete(ids_to_remove);

	return removed;
}

void vine_current_transfers_print_table(struct vine_manager *q)
{
	char *id;
	struct vine_transfer_pair *t;
	struct vine_worker_info *w;

	debug(D_VINE, "-----------------TRANSFER-TABLE--------------------");
	HASH_TABLE_ITERATE(q->current_transfer_table, id, t)
	{
		w = t->source_worker;
		if (w) {
			debug(D_VINE, "%s : source: %s:%d url: %s", id, w->transfer_host, w->transfer_port, t->source_url);
		} else {
			debug(D_VINE, "%s : source: remote url: %s", id, t->source_url);
		}
	}
	debug(D_VINE, "-----------------END-------------------------------");
}

void vine_current_transfers_clear(struct vine_manager *q)
{
	char *id;
	struct vine_transfer_pair *p;
	/* A record's deletion also releases its host, so it needs the manager. */
	HASH_TABLE_ITERATE(q->current_transfer_table, id, p)
	{
		vine_transfer_pair_delete(q, p);
	}
	hash_table_clear(q->current_transfer_table, 0);
	/* Hosts that workers still attached are freed with the manager. */
	struct vine_transfer_host *h;
	HASH_TABLE_ITERATE(q->transfer_hosts, id, h)
	{
		free(h->name);
		free(h);
	}
	hash_table_clear(q->transfer_hosts, 0);
}

int vine_current_transfers_get_table_size(struct vine_manager *q)
{
	return hash_table_size(q->current_transfer_table);
}
