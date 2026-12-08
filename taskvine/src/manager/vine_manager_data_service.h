/*
Copyright (C) 2026 The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

/* Manage the Manager data port and asynchronous transfers in both directions.
 * The vault is a directory under the Manager staging directory. Each entry is named by a cache name and holds a
 * checkpoint: a copy of a temporary file received from a Worker that holds it. It is the only data a Worker can fetch
 * from the data port. The vault table indexes these entries by cache name for queries on the Manager thread. A
 * checkpoint that came inline is held in memory, within a memory limit, and is written to its vault path only when
 * that limit is exceeded or a caller asks for its path.
 * The vault is a chain of tiers. The top tier is memory and the vault directory, which share the vault limit. Lower
 * tiers (vine_manager_data_service_vault_add_tier()) are directories, such as one on a local disk and then one on a
 * shared file system, each with a limit of its own. A checkpoint that a tier has no room for goes to the next tier:
 * either the new file itself, or the tier's largest regular checkpoint, which is copied there to make room. No limit
 * is exceeded while a lower tier takes checkpoints. The files of lower tiers are written and read only by the Manager's
 * executors, and each has a link at its vault path, so Workers, the protocol, and every reader of a vault path are the
 * same for all tiers.
 * Each direction has slots of its own: 128 for Worker requests served from the vault, and 128 for checkpoint receives
 * into it over connections, so neither direction waits for the other. Receives that come inline hold no connection and
 * no executor, and are bounded by their bytes in flight instead.
 * The Manager thread owns file lookup and completion callbacks. Executors only perform network and file I/O.
 * All entry points except executor functions run on the Manager thread. */
#ifndef VINE_MANAGER_DATA_SERVICE_H
#define VINE_MANAGER_DATA_SERVICE_H

#include <stdint.h>
#include <time.h>

struct vine_manager;
struct vine_file;
struct vine_worker_info;
struct vine_manager_data_service;
struct link_poll_set;
struct link_writer_shared;

/* Result of a checkpoint request. Every refusal leaves nothing behind and can be retried later. */
typedef enum {
	VINE_CHECKPOINT_ADMITTED = 1,	/* Started, already in progress, or already in the vault. */
	VINE_CHECKPOINT_BUSY = 0,	/* Every receive slot is in use, or, for a file that comes inline, the bound of inline
					 * bytes in flight, or an entry is being copied to a lower tier to make room for the file, or no Worker
					 * that holds the file may store it in the shared tier now. */
	VINE_CHECKPOINT_NO_SOURCE = -1, /* The file is not a temporary file with a ready Worker replica. */
	VINE_CHECKPOINT_FULL = -2,	/* The vault limit leaves no room for the file, and no lower tier takes it or makes room for it. */
} vine_manager_checkpoint_result_t;

/* A checkpoint up to this many bytes comes back over the control link of its Worker, and goes to the Workers that read
 * it with their tasks over theirs, instead of over a connection of its own. A connection costs more than such a file,
 * and every connection occupies an entry of the host's connection tracking table for minutes after it closes. */
#define VINE_DATA_INLINE_BYTES 65536

/* Create a data listener and a bounded executor pool. */
struct vine_manager_data_service *vine_manager_data_service_create(const char *runtime_directory);
/* Cancel outstanding transfers and release their resources without invoking callbacks. */
void vine_manager_data_service_delete(struct vine_manager_data_service *ds);
/* Return the data port advertised to Workers. */
int vine_manager_data_service_port(struct vine_manager_data_service *ds);
/* Watch the listener and the completion notification in the Manager's poll set before it waits. */
void vine_manager_data_service_poll(struct vine_manager_data_service *ds, struct link_poll_set *set);
/* Accept connections and process a bounded batch of executor results. */
void vine_manager_data_service_handle(struct vine_manager *manager);

/* Request a checkpoint of a temporary file into the vault through a receive slot. A file of at most
 * VINE_DATA_INLINE_BYTES comes over the control connection of its Worker, which answers "inline-get" with
 * "inline-data" and the bytes, instead of over a connection of its own. Larger files, and files that the Worker does
 * not send inline, come with the native get over a connection.
 * When admitted, the Manager thread later calls complete with one when the complete file is published, with zero
 * when the receive fails, or with -1 when it fails because the source answered that it cannot send the file or an
 * entry inside it, such as one it cannot read, which a retry from that source cannot change. An existing vault entry
 * completes immediately.
 * An in-progress request keeps its original callback. Removing the vault entry cancels the receive and drops
 * its callback. */
vine_manager_checkpoint_result_t vine_manager_data_service_checkpoint(struct vine_manager *manager, struct vine_file *file, void (*complete)(void *, struct vine_file *, int), void *argument);
/* Request a checkpoint of a temporary file that a submitted task reads. It behaves as a checkpoint, except that a file
 * that comes inline is admitted beyond the bound of inline receives in flight, because the task waits for it: a ready
 * task does not fetch a small input from a peer while the input comes inline into the vault, and the input goes with
 * the task at dispatch once it is published (see vine_manager_data_service_receiving_inline()). A larger file is
 * refused with VINE_CHECKPOINT_BUSY and keeps its place in the caller's checkpoint order. */
vine_manager_checkpoint_result_t vine_manager_data_service_checkpoint_input(struct vine_manager *manager, struct vine_file *file, void (*complete)(void *, struct vine_file *, int), void *argument);
/* Request a temporary file that the application needs now. It behaves as a checkpoint, except that it is admitted
 * beyond the vault limit and the bound of inline receives in flight, so only slots and a ready Worker replica can
 * refuse it. While a lower tier takes checkpoints, a file that the limit leaves no room for is received over a
 * connection into the first lower tier with room instead, whatever its size, and it never waits for a displacement. */
vine_manager_checkpoint_result_t vine_manager_data_service_fetch(struct vine_manager *manager, struct vine_file *file, void (*complete)(void *, struct vine_file *, int), void *argument);
/* Return the admission order of a receive of the file that comes inline and is in progress, which starts at one, or
 * zero when there is none. While a small file comes inline, a task that reads it waits for its publication instead of a
 * transfer of its own from a peer, which costs a process on the source Worker and a connection: the vault holds it in
 * a moment and sends it with the task over the control connection. The receive started last tends to end last, so a
 * task that waits for several waits for that one. Publication, failure, and cancellation of the receive wake the
 * tasks that wait for it (vine_schedule_wake_file()). Does not touch the filesystem. */
uint64_t vine_manager_data_service_receiving_inline(struct vine_manager *manager, struct vine_file *file);

/* Handle the header line of a Worker's reply to an inline request, "inline-data <name> <length> <mode>" or
 * "inline-error <name> <errno>", and read whatever of the data already arrived. Return zero for a reply that does not
 * match the Worker's oldest request, which breaks the protocol. */
int vine_manager_data_service_inline_reply(struct vine_manager *manager, struct vine_worker_info *w, const char *line);
/* Return non-zero while the data of an inline reply from this Worker is still arriving. Its next bytes are that data,
 * not a message. */
int vine_manager_data_service_inline_pending(struct vine_manager *manager, struct vine_worker_info *w);
/* Read the rest of the data of a Worker's inline reply until stoptime. LINK_NOWAIT reads only what arrived. Return 1
 * when no data remains, 0 when more is to come, and -1 when the link failed. */
int vine_manager_data_service_inline_read(struct vine_manager *manager, struct vine_worker_info *w, time_t stoptime);

/* Declare a regular local file as a workflow-cached VINE_FILE served through the vault. Return NULL on failure.
 * The caller keeps the local source unchanged until undeclaration. */
struct vine_file *vine_manager_data_service_declare_file(struct vine_manager *manager, const char *source_path);
/* Install a stored file or directory at path as the vault checkpoint of the temporary file temp, under temp's cache
 * name, as if a checkpoint had received it: tasks that read temp get it from the vault, a small one with the task over
 * the control link, and it survives the loss of every Worker. temp becomes created, with the size of path, so its
 * readers need no producer to run. The entry is a link to path, which the caller keeps unchanged until the entry is
 * removed, as when temp is pruned or undeclared. Removing the entry never deletes path. A regular file of at most
 * VINE_DATA_INLINE_BYTES counts against the vault limit as a checkpoint that came inline does, and a larger entry does
 * not, since the vault only links to it. Return 1 on success, or 0 with errno set when temp is not a VINE_TEMP, already
 * has a vault entry or a receive in progress (EEXIST), or path is neither a regular file nor a directory. */
int vine_manager_data_service_adopt(struct vine_manager *manager, struct vine_file *temp, const char *path);
/* A declared file up to this many bytes travels with its task over the control link, like any local input, instead of
 * through the data port, and a checkpoint up to this many bytes comes back over the control link. A connection of its own costs more than such a file, and every connection occupies an entry
 * of the host's connection tracking table for minutes after it closes. */
#define VINE_DATA_INLINE_BYTES 65536
/* Cancel checkpoint retrieval and remove the file's vault entry without waiting for queued work.
 * Only a connected receive is joined. Open sends retain their descriptors. */
void vine_manager_data_service_vault_remove(struct vine_manager_data_service *ds, struct vine_file *file);

/* Cancel every receive from a Worker that loses its state but stays connected (vine_lose_worker()). Each reports
 * failure at once. Its inline and copy requests stay, because the Worker answers them before it answers the loss. */
void vine_manager_data_service_lose_worker(struct vine_manager_data_service *ds, struct vine_worker_info *w);

/* Cancel every receive from a Worker that is being removed. Each reports failure at once, so its file is tried again
 * from another source or recreated, instead of waiting on a connection that may never answer. */
void vine_manager_data_service_remove_worker(struct vine_manager_data_service *ds, struct vine_worker_info *w);

/* Free the removed entries of the vault index and the job indexes, which grow with files, and return how many were
 * freed. Call it on the Manager thread outside any walk of these tables, see compact_tables() in vine_manager.c. */
int vine_manager_data_service_compact(struct vine_manager_data_service *ds);
/* Return non-zero when the vault holds a complete entry for this file. Does not touch the filesystem. */
int vine_manager_data_service_vault_contains(struct vine_manager *manager, struct vine_file *file);
/* Return non-zero when the vault holds a checkpoint of the file that came inline from its Worker: a regular file of at
 * most VINE_DATA_INLINE_BYTES. The Manager sends such a file at dispatch over the control connection, like a small
 * local file, instead of a transfer from a peer or the data port, so such an entry is never served from the data port,
 * which serves only entries on disk. Does not touch the filesystem. */
int vine_manager_data_service_vault_small_file(struct vine_manager *manager, struct vine_file *file);
/* Return the bytes of a checkpoint that the vault holds in memory, and set length and, unless NULL, mode to its size and
 * permission bits. Return NULL when the vault holds no entry of the file in memory. The bytes stay valid until the
 * Manager thread next changes the vault, so a caller copies or sends them at once. Does not touch the filesystem. */
const char *vine_manager_data_service_vault_data(struct vine_manager *manager, struct vine_file *file, int64_t *length, int *mode);
/* Return the data of a small checkpoint (vine_manager_data_service_vault_small_file()) as Worker queues send it, and set
 * length and mode to its size and permission bits, or return NULL. The data is the entry's bytes held in memory, or its
 * vault path, which a queue reads when the data reaches its head. A queue holds its own reference, so the data stays
 * valid after its entry is written to disk or removed: removal reads data on disk into memory while queues hold it.
 * Does not touch the filesystem. */
struct link_writer_shared *vine_manager_data_service_vault_shared(struct vine_manager *manager, struct vine_file *file, int64_t *length, int *mode);
/* Return a newly allocated path of the file's vault entry, or NULL when the vault holds none. The entry stays until
 * the file is pruned or undeclared. An entry held in memory is first written to that path on the calling thread, a
 * single file of at most VINE_DATA_INLINE_BYTES, because the caller reads the path next. */
char *vine_manager_data_service_vault_path(struct vine_manager *manager, struct vine_file *file);
/* Limit the bytes of checkpoint entries, in memory or in the vault directory, including receives in progress. Entries
 * in lower tiers do not count. Zero means unlimited. Bytes held in memory count because they may be written to disk at any time. */
void vine_manager_data_service_vault_set_limit(struct vine_manager_data_service *ds, int64_t bytes);
/* Limit the bytes of checkpoints held in memory. Beyond it, executors write the oldest to disk. Zero writes every
 * checkpoint to disk before it is published. */
void vine_manager_data_service_vault_set_memory_limit(struct vine_manager_data_service *ds, int64_t bytes);
/* Return the bytes of published checkpoint entries plus reservations of receives in progress, in memory and in the
 * vault directory, which the vault limit bounds. */
int64_t vine_manager_data_service_vault_get_usage(struct vine_manager_data_service *ds);

/* Add a tier below the vault's tiers, for the checkpoints that the tiers above leave no room for. The first call adds
 * the tier below memory and the vault directory, and each further call the tier below the previous one. The path is an
 * existing directory, such as one on a local disk or on a shared file system, and the limit bounds the bytes of the
 * tier's checkpoints and of the receives and copies in progress into it, with zero for unlimited. The vault makes a
 * private run directory vine-vault-XXXXXX inside, with 256 subdirectories over which its files spread, and removes it
 * when the service is deleted. Run directories that other Managers left are never touched.
 * Placement of a large checkpoint goes from the top tier downwards by one rule. A tier with room takes the file. A
 * tier without room passes a file at least as large as its largest regular checkpoint on to the next tier, and for a
 * smaller one that entry, the newest among equals, is placed in the tiers below by the same rule and copied there by
 * an executor, while the request returns VINE_CHECKPOINT_BUSY, to be made again. A chain of such copies completes from
 * the bottom up over successive requests. Every limit is hard: room in a lower tier is reserved before a receive or a
 * copy into it starts. Only regular checkpoint files larger than VINE_DATA_INLINE_BYTES are displaced: never
 * directories or small entries, and never an entry that came to rest in the last tier before another was added, so add
 * the tiers before the first checkpoint. A directory that does not fit is received into a lower tier like a file,
 * because only its size is known beforehand. A file that comes inline never goes to a lower tier: the top tier's
 * largest entry is displaced for it, and it is refused with VINE_CHECKPOINT_FULL when there is none. After eight
 * failures of a tier's directory in a row the vault stops using that tier, with one notice, and placement skips it.
 * Without lower tiers nothing changes.
 * Return 1 on success, or 0 with errno set: EINVAL for a negative limit or when the last tier is unlimited, so that
 * the new one could never be reached or for a second shared tier, and ENOSPC beyond seven lower tiers. Call it on the Manager thread. This call
 * and the deletion of the service are the only ones in which the Manager thread touches the directory. */
int vine_manager_data_service_vault_add_tier(struct vine_manager_data_service *ds, const char *path, int64_t limit, int shared);
/* A shared tier (shared non-zero, at most one) is a directory that every Worker and the Manager reach, such as one on a
 * shared file system. Workers write its files themselves. A checkpoint of at least VINE_DATA_SHARED_MIN_BYTES (1 MiB)
 * goes only there: while the tier has no room it is refused with VINE_CHECKPOINT_FULL, and while no Worker that holds
 * a ready replica is free to store it (one store per Worker at a time, 256 in the Manager) with VINE_CHECKPOINT_BUSY,
 * so it stays in Worker caches until asked again. A smaller checkpoint goes there only when the tiers of the Manager
 * have no room for it. The Manager sends a holder "vault-store <name> <path>", and the Worker copies its cache file to
 * a temporary name beside the path, renames it, and answers "vault-stored <name> <errno> <size>". The entry then has a
 * link at its vault path as in a lower tier. Readers get it from the path on their own Worker (file://), and removal
 * deletes it with the tier's removal queue. A shared tier is never displaced into or out of, and a directory is
 * received by the Manager instead. */

/* Handle a Worker's answer "vault-stored <name> <errno> <size>" to a store. Return zero for a malformed line. */
int vine_manager_data_service_store_reply(struct vine_manager *manager, struct vine_worker_info *w, const char *line);

/* Give the path of a file's data when its vault entry is in the shared tier, which Workers read directly. Return 1 and
 * set path, borrowed from the entry until it is removed, or return 0. */
int vine_manager_data_service_vault_shared_path(struct vine_manager *manager, struct vine_file *file, char **path);

/* Return the number of tiers of the vault: one, plus the lower tiers that were added. */
int vine_manager_data_service_vault_tiers(struct vine_manager_data_service *ds);

/* What one tier of the vault holds, and the work that moves entries out of it. Tier zero is memory and the vault
 * directory. Entries count published vault entries by the tier that holds their data, and bytes those of checkpoints. */
struct vine_manager_data_service_tier_stats {
	int64_t limit;		      /* The limit on bytes + reserved, or zero for none. */
	int64_t bytes;		      /* Checkpoints in the tier. For tier zero, in memory and in the vault directory. */
	int64_t entries;	      /* Entries whose data is in the tier. */
	int64_t reserved;	      /* Bytes reserved by receives and displacements in progress into the tier. */
	int64_t memory_bytes;	      /* Tier zero only: the part of bytes held in memory. */
	int64_t memory_entries;	      /* Tier zero only: the entries held in memory. */
	int state;		      /* 1 while the tier takes checkpoints, -1 once its directory failed too often. */
	int64_t evicting;	      /* Bytes of the tier being copied to a lower tier. */
	int64_t displacing;	      /* Displacements out of the tier in progress, including cancelled ones that have not ended. */
	int64_t displaced_entries;    /* Entries that displacements moved out of the tier to a lower one so far. */
	int64_t displaced_bytes;      /* Their bytes. */
	int64_t displacements_failed; /* Displacements out of the tier that failed so far. */
	int64_t removal_entries;      /* Removed files of the tier not deleted yet. */
	int64_t removal_bytes;	      /* Their bytes. */
	int shared;		      /* 1 for the shared tier, which Workers write. */
	int64_t stored_bytes;	      /* Shared tier: bytes of the stores completed so far. */
	double store_seconds;	      /* Shared tier: seconds of those stores, each from its message to its answer, summed. */
	double store_rate;	      /* Shared tier: stored_bytes / store_seconds in bytes per second, a rough write rate, or zero. */
};
/* Fill stats for a tier, at O(tiers). Return 0 and zeros for a NULL service or a tier that does not exist. Does not
 * touch the filesystem. */
int vine_manager_data_service_vault_get_tier_stats(struct vine_manager_data_service *ds, int tier, struct vine_manager_data_service_tier_stats *stats);

#endif
