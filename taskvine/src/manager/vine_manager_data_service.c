/* Serve vault entries to Workers and fetch Worker files into the vault through the native get protocol. */
#include "vine_manager_data_service.h"
#include "vine_manager.h"
#include "vine_file.h"
#include "vine_file_replica_table.h"
#include "vine_worker_info.h"
#include "debug.h"
#include "full_io.h"
#include "hash_table.h"
#include "itable.h"
#include "link.h"
#include "link_auth.h"
#include "link_writer.h"
#include "list.h"
#include "priority_queue.h"
#include "set.h"
#include "macros.h"
#include "path.h"
#include "random.h"
#include "stringtools.h"
#include "thread_pool.h"
#include "url_encode.h"
#include "vine_cached_name.h"
#include "vine_current_transfers.h"
#include "vine_schedule.h"
#include "vine_transfer_receive.h"
#include "vine_transfer_send.h"
#include "unlink_recursive.h"
#include "path_disk_size_info.h"

#include <dirent.h>
#include <errno.h>
#include <limits.h>
#include <fcntl.h>
#include <inttypes.h>
#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

/* Maximum size of a native data request or response header, including the terminator. */
#define VINE_DATA_LINE_MAX 4096

/* Transfer slots of each direction: Worker requests served from the vault, and checkpoint receives into it over
 * connections. Neither direction uses or waits for the slots of the other. */
#define VINE_DATA_REQUEST_SLOTS 128U
#define VINE_DATA_RECEIVE_SLOTS 128U

/* Bytes of inline receives in flight. An inline receive holds no connection and no executor while it waits, only its
 * request in the Worker's control connection, and its reply waits in the Worker's memory until the Manager reads it,
 * so these receives are bounded by their bytes instead of by receive slots. Each counts at least
 * VINE_DATA_INLINE_MINIMUM bytes, which bounds the number of requests at once. */
#define VINE_DATA_INLINE_FLIGHT ((int64_t)16 << 20)
#define VINE_DATA_INLINE_MINIMUM ((int64_t)1024)

/* Writes of checkpoints held in memory to disk that run at once, when the memory limit is exceeded. */
#define VINE_DATA_SPILLS 8U

/* Tiers of the vault: the top tier, which is memory and the vault directory, and the lower tiers below it. */
#define VINE_DATA_TIERS_MAX 8

/* Copies of entries from one tier into a lower one that run at once, when a tier's limit leaves no room for a smaller
 * file. */
#define VINE_DATA_DISPLACEMENTS 8U

/* Failures of a lower tier's directory in a row, with no success between them, after which the vault stops using it. */
#define VINE_DATA_TIER_FAILURES 8

/* The smallest checkpoint that a Worker writes into the shared tier. A smaller one is received by the Manager, inline
 * or over a connection, where it costs less than a store of its own on the shared file system. */
#define VINE_DATA_SHARED_MIN_BYTES (1024 * 1024)

/* Stores into the shared tier in flight at once in the whole Manager, from "vault-store" sent to "vault-stored"
 * received. A checkpoint beyond them is refused with BUSY and stays on its Worker. Their bytes in flight are not
 * bounded, only the tier's own limit, so no file waits for its size. A store has no timeout on either side: it ends
 * only with the Worker's answer or the Worker's removal, however long the shared file system takes. */
#define VINE_DATA_SHARED_STORES 256

/* Stores into the shared tier that one Worker writes at once, so its network and disk stay free for the transfers to
 * the readers of its files. */
#define VINE_DATA_SHARED_STORES_PER_WORKER 1

/* The rank of an entry that may leave its tier for a lower one: its size in units of 64 KiB, and among equal sizes
 * the entry that became displaceable last. A double holds both exactly, 27 bits of size and 26 of order. */
#define VINE_DATA_RANK_UNIT ((int64_t)65536)
#define VINE_DATA_RANK_SIZES ((int64_t)1 << 27)
#define VINE_DATA_RANK_ORDERS ((uint64_t)1 << 26)

/* Stale items that the queue of displaceable entries may hold before it is rebuilt without them, once they outnumber
 * the live ones. */
#define VINE_DATA_RANK_STALE 64

/* Bytes that a copy into a lower tier moves between two looks at its cancellation. */
#define VINE_DATA_COPY_PIECE ((size_t)1 << 20)

/* Executors for both directions. A cancelled receive releases its slot before its executor returns, so each receive
 * slot has a spare executor. Each tier has one more that deletes its removed entries, and the rest write checkpoints
 * held in memory to disk and copy entries into lower tiers. */
#define VINE_DATA_THREADS (VINE_DATA_REQUEST_SLOTS + 2 * VINE_DATA_RECEIVE_SLOTS + VINE_DATA_TIERS_MAX + VINE_DATA_SPILLS + VINE_DATA_DISPLACEMENTS)

/* Bytes of checkpoints that the vault holds in memory by default. */
#define VINE_DATA_MEMORY_LIMIT ((int64_t)1000000000)

/* How long a large checkpoint whose holders are all on slow hosts waits for a moment in which one of them sends nothing
 * to other Workers (see find_checkpoint_source()). */
#define VINE_DATA_SLOW_HOST_WAIT ((timestamp_t)10000000)

/* Paths that one executor deletes one after another, off the Manager thread. Every tier has a queue of its own, so a
 * slow file system of one tier never delays the deletions of another. The lock of the service protects every member. */
struct removal_queue {
	struct vine_manager_data_service *owner; /* Borrow the service whose lock protects the queue. */
	struct list *items;			 /* The removal items to delete, oldest first. */
	int running;				 /* Set while an executor deletes the items. */
	int stops;				 /* Set for a queue whose executor leaves its items when the service stops. */
	int64_t count;				 /* Items not deleted yet, including the one being deleted. */
	int64_t bytes;				 /* Bytes of vault entries among them. */
};

/* One path to delete, with the bytes it frees. */
struct removal {
	char *path;    /* Own the path. */
	int64_t bytes; /* Bytes of the vault entry at the path, or zero for a link or a partial item. */
};

/* One tier of the vault. The top tier, tiers[0], is memory and the vault directory, bounded by the vault limit. Each
 * lower tier is a run directory inside a directory that vine_manager_data_service_vault_add_tier() was given, such as
 * one on a local disk and one on a shared file system. A checkpoint that a tier has no room for goes to the next tier,
 * itself or in exchange for the tier's largest entry (see tier_place()). Only executors touch a lower tier's files. */
struct vault_tier {
	char *directory;		     /* Own the run directory of a lower tier. NULL for the top tier. */
	int64_t limit;			     /* Maximum of used + reserved, never exceeded in a lower tier. Zero means unlimited. */
	int64_t used;			     /* Bytes of published checkpoint entries whose data is in the tier. */
	int64_t reserved;		     /* Bytes reserved by receives and displacements in progress into the tier. */
	int64_t evicting;		     /* Bytes of used that displacements in progress are copying to a lower tier. */
	int64_t entries;		     /* Entries whose data is in a lower tier. Not counted for the top tier. */
	int disabled;			     /* Set once the directory of a lower tier failed too often. Its entries stay, and no new one enters. */
	int shared;			     /* Set for a tier that Workers write themselves, outside the chain of tiers that the Manager writes. */
	int64_t stored_bytes;		     /* Shared tier: bytes of stores completed so far. */
	timestamp_t store_time;		     /* Shared tier: microseconds of those stores, each from its message to its answer. */
	int failures;			     /* Failures of the directory since its last success. */
	struct priority_queue *displaceable; /* Entries that may leave the tier, largest first, each with a reference. */
	int stale;			     /* Items of that queue whose entry was removed, dropped when they reach the top. */
	unsigned displacing;		     /* Displacements in progress out of the tier, including cancelled ones that have not ended. */
	int64_t displaced_entries;	     /* Entries that displacements moved out of the tier to a lower one. */
	int64_t displaced_bytes;	     /* Their bytes. */
	int64_t displacements_failed;	     /* Displacements out of the tier that failed. */
	struct removal_queue removals;	     /* Paths to delete in the tier: removed entries and the old copies of displaced ones. */
};

/* Own the data listener, bounded jobs, the index of vault entries, and the vault disk budget. */
struct vine_manager_data_service {
	char *vault_directory;		/* Own the fixed directory of published cache names. */
	struct hash_table *vault_table; /* Maps cache name -> vault_entry of a complete vault entry. */
	struct vault_tier tiers[VINE_DATA_TIERS_MAX]; /* The tiers in order: the top tier, then the lower tiers as they were added. */
	int tier_count;			/* Tiers in use, at least one: the top tier. */
	int shared_tier;		/* Index of the shared tier, whose files Workers write, or zero for none. */
	int stores;			/* Stores into the shared tier in flight, at most VINE_DATA_SHARED_STORES. */
	uint64_t next_lower;		/* Number that names the next file in a lower tier. */
	int64_t memory_entries;		/* Entries held in memory. */
	unsigned displacements;		/* Executors copying entries into lower tiers, at most VINE_DATA_DISPLACEMENTS. */
	uint64_t next_rank;		/* Order of the next entry that becomes displaceable. */
	int64_t memory_limit;		/* Maximum bytes of checkpoints held in memory. Zero writes every checkpoint to disk. */
	int64_t memory_used;		/* Bytes of checkpoints held in memory, including those being written to disk. */
	int64_t memory_spilling;	/* Bytes of memory_used that executors are writing to disk. */
	unsigned spills;		/* Executors writing checkpoints held in memory to disk, at most VINE_DATA_SPILLS. */
	struct vault_entry *memory_oldest; /* The list of entries held in memory and not being written, oldest first. */
	struct vault_entry *memory_newest; /* The newest entry of that list. */
	struct link *listener;		/* Accept incoming Worker data connections. */
	struct link *notification;	/* Wake the Manager when an executor finishes a step. */
	int notify_fd;			/* Write completion notifications to this pipe. */
	struct thread_pool *threads;	/* Execute both transfer directions. */
	struct set *jobs;		/* Own all admitted jobs until the Manager releases them. */
	struct hash_table *file_jobs;	/* Maps cache name -> newest job of that file, chained through next_file_job. */
	struct itable *source_jobs;	/* Maps source Worker -> newest receive from it, chained through next_source_job. */
	unsigned requests_active;	/* Worker requests, each holding a request slot. */
	unsigned receives_active;	/* Receives over connections that are not cancelled, each holding a receive slot. */
	int64_t inline_flight;		/* Counted bytes of inline receives that are not cancelled. */
	uint64_t next_order;		/* Admission order of the next receive. */
	struct list *ready;		/* Queue jobs returned by executors. */
	pthread_mutex_t lock;		/* Protect the ready queue, cancellation, completion, active links, and removals. */
	int stopping;			/* Prevent new connections while executors are being stopped. */
	struct itable *waiting;		/* Maps token -> receive waiting for its Worker to connect back. */
	uint64_t next_token;		/* Token of the next receive from a Worker that connects back. Never zero. */
	time_t next_expiry;		/* Earliest time to look for receives whose Worker did not connect back. */
	struct itable *inline_requests; /* Maps source Worker -> list of inline_request, in the order they were sent. */
	uint64_t next_removal;		/* Number that makes the name of the next renamed entry unique. */
};

/* Index one complete vault entry: a link to a declared local file, or a published checkpoint. A checkpoint that came
 * inline is held in memory, and is written to its vault path only when the memory limit is exceeded or a caller asks
 * for its path. Workers' queues send such a small checkpoint by reference, in memory or from its vault path, so a file
 * that many tasks read is held once however many sends wait in queues. A checkpoint whose data is in a lower tier
 * has a link to it at its vault path, so every reader of the vault path reads it as any other entry. */
struct vault_entry {
	struct vine_file *file;		    /* Hold a reference to the file whose data the entry holds. NULL once removed. */
	int64_t size;			    /* Bytes counted in the use of its tier: the received bytes of a checkpoint, zero for a declared file. */
	int tier;			    /* The tier that holds the data: zero for memory and the vault directory. */
	char *lower_path;		    /* Own the path of the data in a lower tier, or NULL for data in the top tier. */
	int regular;			    /* Set for a checkpoint that is one regular file, which may be displaced. */
	struct transfer_job *displace;	    /* The job copying the data to a lower tier, or NULL. */
	int refs;			    /* References: one of the vault table, and one of the queue of displaceable entries. */
	int queued;			    /* Set while the queue of displaceable entries of its tier holds an item of the entry. */
	int removed;			    /* Set once the entry left the vault table. Only the queue's item still refers to it. */
	int small;			    /* Set for a checkpoint that came inline: a regular file of at most VINE_DATA_INLINE_BYTES. */
	struct link_writer_shared *data;	    /* Hold the bytes of a checkpoint held in memory, which queues share, or NULL. */
	struct link_writer_shared *on_disk;  /* Hold a small checkpoint on disk as queues send it, from its first send, or NULL. */
	int mode;			    /* Permission bits of a small checkpoint. */
	struct transfer_job *spill;	    /* The job writing the bytes to disk, or NULL. */
	struct vault_entry *older;	    /* Neighbors in the list of entries held in memory and not being written. */
	struct vault_entry *newer;
};

/* Hold one transfer until its completion is consumed by the Manager. A job with a file is a checkpoint receive
 * that fetches the file from a Worker into the vault. A job without one serves a Worker request from the vault. */
struct transfer_job {
	struct vine_manager_data_service *owner;	   /* Borrow the service that owns this job. */
	struct link *link;				   /* Own the active peer connection. */
	struct vine_file *file;				   /* Hold the checkpointed file. NULL for a Worker request. */
	char *password;					   /* Copy the Manager password for peer authentication. */
	char *name;					   /* Own the cache name of the requested or received object. */
	char *ip;					   /* Own the source Worker address for a receive. */
	struct vine_worker_info *source;		   /* Key of source_jobs, never dereferenced. Cleared on removal. */
	int port;					   /* Identify the source Worker data port. */
	char *path;					   /* Own the vault path of a receive. */
	int cancelled;					   /* Prevent a cancelled receive from renaming its file. */
	int removed;					   /* Mark a receive whose vault entry was removed. Never published. */
	int success;					   /* Report whether the transfer completed. */
	int source_error;				   /* Set when the source answered that it cannot send the file. */
	int64_t reserved;				   /* Own vault bytes reserved for a receive. */
	int64_t received;				   /* Record the bytes published by a successful receive. */
	void (*complete)(void *, struct vine_file *, int); /* Report a checkpoint result on the Manager thread. */
	void *argument;					   /* Borrow the caller's completion context. */
	char *transfer_id;				   /* Own the record that counts a receive against its source. */
	uint64_t token;					   /* Nonzero while the receive waits for its Worker to connect back. */
	time_t deadline;				   /* Fail a waiting receive after this time. */
	int timeout;					   /* Seconds the transfer may go without progress, from the Manager at admission. */
	struct inline_request *request;			   /* The request whose reply this receive waits for, while it waits. */
	char *data;					   /* Own the data of an inline reply to write, or borrow those of spilled. */
	struct link_writer_shared *spilled;		   /* Hold the bytes of an entry that a spill writes to disk. */
	int64_t data_length;				   /* Bytes of data. */
	int data_mode;					   /* Permission bits of the received file. */
	int spill;					   /* Set for a job that writes an entry held in memory to disk. No slot. */
	int displace;					   /* Set for a job that copies an entry to a lower tier. No slot. */
	int tier;					   /* The tier that a receive or a displacement writes to, whose reservation it holds. */
	int from;					   /* The tier that a displacement copies an entry out of. */
	char *lower_path;				   /* Own the path in a lower tier that a receive or a displacement writes. */
	char *source_path;				   /* Own the path that a displacement copies. */
	int tier_error;					   /* Set when the directory of the tier being written failed the job. */
	int source_failed;				   /* Set when a displacement could not read its source. */
	int regular;					   /* Set by a receive over a connection that received a regular file. */
	int held;					   /* Set for an inline receive whose data the vault holds in memory. */
	int store;					   /* Set for a store: the source Worker writes the file into the shared tier itself. No slot or executor. */
	int answered;					   /* Set once a store finished, by the Worker's answer or the Worker's removal. */
	timestamp_t store_started;			   /* When the message of a store was sent. */
	int64_t inline_counted;				   /* Bytes counted in inline_flight while the receive comes inline, else 0. */
	uint64_t order;					   /* Admission order of a receive, which starts at one. */
	struct transfer_job *next_file_job;		   /* The next older job of the same file in file_jobs. */
	struct transfer_job *next_source_job;		   /* Neighbors among the receives of the same source in source_jobs. */
	struct transfer_job *prev_source_job;
};

/* A request sent to a Worker over its control connection for the data of a small file. The Worker answers each request
 * in order with "inline-data <name> <length> <mode>" and the bytes, or "inline-error <name> <errno>". The Manager reads
 * the bytes as they arrive, without waiting, so a partial reply never stalls other Workers. A request outlives a
 * receive that ends first by cancellation, so its reply is still read and then discarded. */
struct inline_request {
	struct transfer_job *job; /* The receive waiting for this reply, or NULL once it ended. */
	char *name;		  /* Own the requested cache name, which the reply repeats. */
	char *data;		  /* Own the reply's bytes as they arrive. */
	int64_t length;		  /* Bytes of the reply's data, or -1 until its header arrives. */
	int64_t received;	  /* Bytes of the data read so far. */
	int mode;		  /* Permission bits that the reply reports. */
};

/* Drop one reference to an entry, and free it with its last one. */
static void vault_entry_unref(struct vault_entry *entry)
{
	if (--entry->refs <= 0) {
		free(entry->lower_path);
		free(entry);
	}
}

/* Release what an entry that left the vault table holds. The entry itself stays while the queue of displaceable
 * entries has an item of it, marked as removed, so that item never refers to freed memory. */
static void vault_entry_delete(struct vault_entry *entry)
{
	if (entry->file->vault_entry == entry) {
		entry->file->vault_entry = NULL;
	}
	vine_file_delete(entry->file);
	entry->file = NULL;
	link_writer_shared_release(entry->data);
	link_writer_shared_release(entry->on_disk);
	entry->data = entry->on_disk = NULL;
	entry->removed = 1;
	vault_entry_unref(entry);
}

static void job_delete(struct transfer_job *job)
{
	if (job->link) {
		link_close(job->link);
	}
	if (job->file) {
		vine_file_delete(job->file);
	}
	free(job->password);
	free(job->name);
	free(job->ip);
	free(job->path);
	free(job->lower_path);
	free(job->source_path);
	free(job->transfer_id);
	if (job->spilled) {
		link_writer_shared_release(job->spilled);
	} else {
		free(job->data);
	}
	free(job);
}

/* Give a receive the vault path that its item is written to, unless it has one. Return zero if no memory was left. */
static int job_set_path(struct vine_manager_data_service *ds, struct transfer_job *job)
{
	if (!job->path) {
		job->path = string_format("%s/%s", ds->vault_directory, job->name);
	}
	return job->path != NULL;
}

/* Give a receive over a connection the address of its source Worker and its vault path, unless it has them. Return
 * zero if no memory was left. */
static int job_set_connection(struct vine_manager_data_service *ds, struct transfer_job *job, struct vine_worker_info *worker)
{
	if (!job->ip) {
		job->ip = strdup(worker->transfer_host);
	}
	return job->ip && job_set_path(ds, job);
}

/* The tier of a checkpoint, and the use of a lower tier, appended to the log lines of a receive only while the vault
 * has lower tiers, so those lines are unchanged without one. */
#define VINE_DATA_TIER_MAX 128
static const char *tier_text(struct vine_manager_data_service *ds, int tier, char *text)
{
	text[0] = 0;
	if (ds->tier_count > 1 && tier > 0) {
		snprintf(text, VINE_DATA_TIER_MAX, " tier=%d tier_used=%" PRId64 " tier_reserved=%" PRId64, tier, ds->tiers[tier].used, ds->tiers[tier].reserved);
	} else if (ds->tier_count > 1) {
		snprintf(text, VINE_DATA_TIER_MAX, " tier=0");
	}
	return text;
}

/* Return the reservation of a receive that ended, and log its outcome. Every admitted receive logs exactly one such
 * line after its "checkpoint started" line: when the Manager releases it, or when the service is deleted first. */
static void log_receive_end(struct vine_manager_data_service *ds, struct transfer_job *job, const char *outcome, int in_memory)
{
	ds->tiers[job->tier].reserved -= job->reserved;
	char tier[VINE_DATA_TIER_MAX];
	debug(D_VINE, "checkpoint %s: %s vault_used=%" PRId64 " vault_reserved=%" PRId64 " memory=%d memory_used=%" PRId64 "%s", outcome, job->name, ds->tiers[0].used, ds->tiers[0].reserved, in_memory, ds->memory_used, tier_text(ds, job->tier, tier));
}

/* Return the next tier below a tier that takes new checkpoints, or -1 when there is none. A tier whose directory
 * failed too often is skipped. */
static int tier_below(struct vine_manager_data_service *ds, int tier)
{
	for (int k = tier + 1; k < ds->tier_count; k++) {
		if (!ds->tiers[k].disabled && !ds->tiers[k].shared) {
			return k;
		}
	}
	return -1;
}

/* Return non-zero when a tier has room for a file of the size beside what it holds and reserves. */
static int tier_has_room(struct vault_tier *tier, int64_t size)
{
	return tier->limit <= 0 || tier->used + tier->reserved + size <= tier->limit;
}

/* Return a newly allocated path for the next file in a lower tier. Consecutive files go to different subdirectories,
 * because a shared file system may bound the writes into one directory. */
static char *tier_next_path(struct vine_manager_data_service *ds, int tier)
{
	uint64_t number = ds->next_lower++;
	return string_format("%s/%02x/%" PRIu64, ds->tiers[tier].directory, (unsigned)(number % 256), number);
}

/* Count a success or a failure of the directory of a lower tier. After VINE_DATA_TIER_FAILURES failures in a row the
 * vault stops using the tier, so placement skips it, and the tiers above it are bounded by what the others take. */
static void tier_count_result(struct vine_manager_data_service *ds, int tier, int success)
{
	struct vault_tier *t = &ds->tiers[tier];
	if (tier <= 0) {
		return;
	}
	if (success) {
		t->failures = 0;
	} else if (++t->failures >= VINE_DATA_TIER_FAILURES && !t->disabled) {
		t->disabled = 1;
		debug(D_NOTICE, "the vault's tier %d in %s failed %d times in a row, so the vault stops using it and places new checkpoints in its other tiers", tier, t->directory, t->failures);
	}
}

static void inline_request_delete(struct inline_request *request)
{
	free(request->name);
	free(request->data);
	free(request);
}

/* Return non-zero for a checkpoint receive that has not been cancelled. Only the Manager thread writes the
 * cancellation flag, and the file is fixed at admission, so this needs no lock on the Manager thread. */
static int job_is_active_receive(struct transfer_job *job)
{
	return job->file && !job->spill && !job->displace && !job->cancelled;
}

/* Count the jobs of one direction that hold a slot: Worker requests, or receives over connections. A cancelled receive
 * releases its slot immediately. */
static unsigned slots_in_use(struct vine_manager_data_service *ds, int receives)
{
	return receives ? ds->receives_active : ds->requests_active;
}

/* Take or return what an active receive holds: a receive slot or its bytes of inline receives in flight. */
static void receive_hold(struct vine_manager_data_service *ds, struct transfer_job *job, int delta)
{
	if (job->store) {
		return;
	} else if (job->inline_counted) {
		ds->inline_flight += delta * job->inline_counted;
	} else {
		ds->receives_active += delta;
	}
}


/* Index a receive by its source Worker, so the receives of a removed Worker are found without a pass over all jobs. */
static void source_link(struct vine_manager_data_service *ds, struct transfer_job *job)
{
	job->prev_source_job = NULL;
	job->next_source_job = itable_remove(ds->source_jobs, (uintptr_t)job->source);
	if (job->next_source_job) {
		job->next_source_job->prev_source_job = job;
	}
	itable_insert(ds->source_jobs, (uintptr_t)job->source, job);
}

/* Take a receive out of the index of its source Worker. */
static void source_unlink(struct vine_manager_data_service *ds, struct transfer_job *job)
{
	if (job->next_source_job) {
		job->next_source_job->prev_source_job = job->prev_source_job;
	}
	if (job->prev_source_job) {
		job->prev_source_job->next_source_job = job->next_source_job;
	} else if (job->next_source_job) {
		itable_remove(ds->source_jobs, (uintptr_t)job->source);
		itable_insert(ds->source_jobs, (uintptr_t)job->source, job->next_source_job);
	} else {
		itable_remove(ds->source_jobs, (uintptr_t)job->source);
	}
	job->next_source_job = job->prev_source_job = NULL;
}

/* Admit a job into the set of jobs, and index a job of a file by its cache name and a receive by its source Worker, so
 * the jobs of one file or one Worker are found without a pass over all jobs. A file has at most one active receive, and
 * also a cancelled one or a write to disk. */
static void job_track(struct vine_manager_data_service *ds, struct transfer_job *job)
{
	set_insert(ds->jobs, job);
	if (!job->file) {
		ds->requests_active++;
		return;
	}
	job->file->vault_jobs++;
	job->next_file_job = hash_table_remove(ds->file_jobs, job->name);
	hash_table_insert(ds->file_jobs, job->name, job);
	if (job->source) {
		source_link(ds, job);
	}
	if (job_is_active_receive(job)) {
		receive_hold(ds, job, 1);
	}
}

/* Release a job from the set of jobs and from the indexes of its file and its source, and its slot if it still holds
 * one. */
static void job_untrack(struct vine_manager_data_service *ds, struct transfer_job *job)
{
	set_remove(ds->jobs, job);
	if (!job->file) {
		ds->requests_active--;
		return;
	}
	if (job_is_active_receive(job)) {
		receive_hold(ds, job, -1);
	}
	if (job->source) {
		source_unlink(ds, job);
	}
	job->file->vault_jobs--;
	struct transfer_job *head = hash_table_lookup(ds->file_jobs, job->name);
	if (head == job) {
		hash_table_remove(ds->file_jobs, job->name);
		if (job->next_file_job) {
			hash_table_insert(ds->file_jobs, job->name, job->next_file_job);
		}
	} else {
		while (head && head->next_file_job != job) {
			head = head->next_file_job;
		}
		if (head) {
			head->next_file_job = job->next_file_job;
		}
	}
	job->next_file_job = NULL;
}

/* Return non-zero for an error of a file system that cannot take or keep data, as opposed to a failed connection. */
static int shared_errno(int error)
{
	return error == ENOSPC || error == EIO || error == EDQUOT || error == EROFS || error == EACCES || error == ESTALE;
}

/* Publish the data that a job wrote to its path in a lower tier: make a link to it under a temporary name in
 * the vault directory and rename the link to the vault path, which replaces an entry there atomically, so a reader
 * finds the old data or the new at every moment, and one that holds the old file open keeps reading it. Called with
 * the lock held, and touches only the vault directory. Return non-zero on success. */
static int link_shared_entry(struct transfer_job *job)
{
	char *link = string_format("%s.link.%s", job->path, path_basename(job->lower_path));
	if (!link) {
		return 0;
	}
	int linked = symlink(job->lower_path, link) == 0;
	if (linked && rename(link, job->path) != 0) {
		unlink(link);
		linked = 0;
	}
	free(link);
	return linked;
}

/* Copy the vault entry of a job from its tier into a lower one, and point the entry's link at the copy unless the job
 * was cancelled meanwhile, as when the entry is removed. The copy looks at the cancellation after every piece, so a
 * removed entry costs at most one more piece. Buffered writes: the copy is not synced. The Manager thread queues the
 * old copy in a lower tier for deletion afterwards. */
static int displace_entry(struct transfer_job *job)
{
	struct vine_manager_data_service *ds = job->owner;
	char *temporary = string_format("%s.tmp", job->lower_path);
	char *kept = string_format("%s.displaced.%s", job->path, path_basename(job->lower_path));
	char *buffer = malloc(VINE_DATA_COPY_PIECE);
	if (!temporary || !kept || !buffer) {
		free(temporary);
		free(kept);
		free(buffer);
		return 0;
	}
	struct stat info;
	int source = open(job->source_path, O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
	int valid = source >= 0 && fstat(source, &info) == 0 && S_ISREG(info.st_mode);
	job->source_failed = !valid;
	int target = -1;
	if (valid) {
		target = open(temporary, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
		if (target < 0) {
			valid = 0;
			job->tier_error = 1;
		}
	}
	int64_t copied = 0;
	while (valid) {
		pthread_mutex_lock(&ds->lock);
		int stop = job->cancelled || ds->stopping;
		pthread_mutex_unlock(&ds->lock);
		if (stop) {
			valid = 0;
			break;
		}
		ssize_t piece = full_read(source, buffer, VINE_DATA_COPY_PIECE);
		if (piece < 0) {
			valid = 0;
			job->source_failed = 1;
		} else if (piece == 0) {
			break;
		} else if (full_write(target, buffer, piece) != piece) {
			valid = 0;
			job->tier_error = 1;
		} else {
			copied += piece;
		}
	}
	if (target >= 0) {
		if (valid && fchmod(target, info.st_mode & 0777) != 0) {
			valid = 0;
			job->tier_error = 1;
		}
		if (close(target) != 0 && valid) {
			valid = 0;
			job->tier_error = 1;
		}
	}
	if (source >= 0) {
		close(source);
	}
	if (valid && rename(temporary, job->lower_path) != 0) {
		valid = 0;
		job->tier_error = 1;
	}
	if (valid) {
		/* Data in the vault directory keeps a second name until the lock is released, so the rename that replaces the
		 * entry frees no blocks while it holds the lock. Data in a lower tier is not at the vault path. */
		int has_kept = job->from == 0 && link(job->path, kept) == 0;
		pthread_mutex_lock(&ds->lock);
		valid = !job->cancelled && link_shared_entry(job);
		pthread_mutex_unlock(&ds->lock);
		if (has_kept) {
			unlink(kept);
		}
	}
	if (!valid) {
		unlink(temporary);
		unlink(job->lower_path);
	}
	free(temporary);
	free(kept);
	free(buffer);
	job->received = copied;
	return valid;
}

/* Receive a file or a directory with the Worker transfer protocol into a temporary directory beside the destination,
 * and rename only a complete item of the requested name into the vault, so a failed transfer never publishes. A
 * receive into a lower tier does the same there, and then links the item from its vault path. */
static int receive_file(struct transfer_job *job)
{
	char encoded[VINE_DATA_LINE_MAX];
	url_encode(job->name, encoded, sizeof(encoded));
	struct link_writer *lw = link_writer_create(job->link);
	if (!lw) {
		return 0;
	}
	char *request = string_format("get %s\n", encoded);
	int sent = link_writer_push(lw, request, strlen(request)) && link_writer_send_sync(lw, 0, job->timeout);
	free(request);
	link_writer_delete(lw);
	if (!sent) {
		return 0;
	}
	/* A receive into a lower tier writes there from the start, so its bytes never enter the tiers above it. */
	char *temporary = job->lower_path ? string_format("%s.tmp", job->lower_path) : string_format("%s.XXXXXX", job->path);
	if (job->lower_path ? mkdir(temporary, 0700) != 0 : !mkdtemp(temporary)) {
		job->tier_error = job->lower_path != NULL;
		free(temporary);
		return 0;
	}
	int64_t size = 0;
	int mode, mtime;
	char *error = NULL;
	errno = 0;
	int got = vine_transfer_get_any(job->link, temporary, &size, &mode, &mtime, job->timeout, &error);
	int get_errno = errno;
	/* The source cannot send an item of the file, such as one it cannot read, which a retry cannot change. */
	job->source_error = got < 0;
	int valid = got == 1;
	if (error) {
		debug(D_VINE, "checkpoint %s: %s", job->name, error);
		free(error);
	}
	char *received = string_format("%s/%s", temporary, job->name);
	/* Only a regular file may later leave its tier for a lower one. */
	struct stat info;
	job->regular = valid && lstat(received, &info) == 0 && S_ISREG(info.st_mode);
	if (job->lower_path) {
		/* The item takes its name in the lower tier outside the lock, because a shared file system may answer slowly,
		 * and only its link in the vault directory is made under it. */
		if (valid && rename(received, job->lower_path) != 0) {
			valid = 0;
			job->tier_error = 1;
		} else if (!got && shared_errno(get_errno)) {
			job->tier_error = 1;
		}
		pthread_mutex_lock(&job->owner->lock);
		valid = valid && !job->cancelled && link_shared_entry(job);
		pthread_mutex_unlock(&job->owner->lock);
		if (!valid) {
			unlink_recursive(job->lower_path);
		}
	} else {
		pthread_mutex_lock(&job->owner->lock);
		valid = valid && !job->cancelled && rename(received, job->path) == 0;
		pthread_mutex_unlock(&job->owner->lock);
	}
	unlink_recursive(temporary);
	free(received);
	free(temporary);
	if (valid) {
		job->received = size;
	}
	return valid;
}

/* Write data into a temporary file beside a vault path, and rename it to that path unless cancelled is set. The rename
 * happens under the lock, which the Manager thread holds when it sets the flag of a job. */
static int write_vault_file(struct vine_manager_data_service *ds, const char *path, const char *data, int64_t length, int mode, const int *cancelled)
{
	char *temporary = string_format("%s.XXXXXX", path);
	int fd = mkstemp(temporary);
	int valid = fd >= 0 && full_write(fd, data, length) == length;
	if (fd >= 0) {
		valid = fchmod(fd, mode) == 0 && valid;
		valid = close(fd) == 0 && valid;
	}
	pthread_mutex_lock(&ds->lock);
	valid = valid && !*cancelled && rename(temporary, path) == 0;
	pthread_mutex_unlock(&ds->lock);
	if (!valid && fd >= 0) {
		unlink(temporary);
	}
	free(temporary);
	return valid;
}

/* Write the data of an inline reply, or of an entry held in memory, into the vault unless the job was cancelled
 * meanwhile. An executor writes it, so a slow disk never stalls the Manager thread. */
static int write_data(struct transfer_job *job)
{
	int valid = write_vault_file(job->owner, job->path, job->data, job->data_length, job->data_mode, &job->cancelled);
	if (valid) {
		job->received = job->data_length;
	}
	return valid;
}

/* Send a vault entry with the Worker transfer protocol (vine_transfer_send.c), as a Worker sends a cached file, so a
 * declared file is sent as the file it links to. An entry that cannot be sent is reported as an error, which fails the
 * receiver. The writer fails when no data moves for the transfer timeout, however large the entry. */
static int send_entry(struct transfer_job *job, const char *path)
{
	struct link_writer *lw = link_writer_create(job->link);
	if (!lw) {
		return 0;
	}
	int result = vine_transfer_queue_item(lw, path, job->name, VINE_TRANSFER_MODE_ANY);
	if (result > 0) {
		vine_transfer_queue_error(lw, job->name, result);
	}
	int valid = link_writer_send_sync(lw, 0, job->timeout) && result == 0;
	link_writer_delete(lw);
	return valid;
}

/* Return a finished job to the Manager thread. Called with the lock held. */
static void job_finish_locked(struct vine_manager_data_service *ds, struct transfer_job *job)
{
	if (job->link) {
		link_close(job->link);
		job->link = NULL;
	}
	list_push_tail(ds->ready, job);
	/* At most one notification per admitted job is outstanding. */
	ssize_t result;
	do {
		result = write(ds->notify_fd, "x", 1);
	} while (result < 0 && errno == EINTR);
}

/* End a store in flight: release its part of the Manager's bound, and add a completed one to the tier's rate. Called
 * with the lock held, once per store. */
static void store_answered_locked(struct vine_manager_data_service *ds, struct transfer_job *job, int success)
{
	job->answered = 1;
	ds->stores--;
	/* A removed Worker is gone, and its count with it. */
	if (job->source) {
		job->source->shared_stores--;
	}
	if (success) {
		ds->tiers[job->tier].stored_bytes += job->received;
		ds->tiers[job->tier].store_time += timestamp_get() - job->store_started;
	}
}

/* Fail a receive that still waits for its Worker to connect back. Called with the lock held. */
static void stop_waiting_locked(struct vine_manager_data_service *ds, struct transfer_job *job)
{
	itable_remove(ds->waiting, job->token);
	job->token = 0;
	job->success = 0;
	job_finish_locked(ds, job);
}

static void transfer_run(void *argument);

/* Hand the connection of a Worker that connected back to the receive waiting for it. The receive then runs on an
 * executor of its own, so the connection holds a request slot only until it is identified. */
static int attach_connect_back(struct transfer_job *job, uint64_t token)
{
	struct vine_manager_data_service *ds = job->owner;
	pthread_mutex_lock(&ds->lock);
	struct transfer_job *receive = token ? itable_lookup(ds->waiting, token) : NULL;
	if (receive && !ds->stopping) {
		itable_remove(ds->waiting, token);
		receive->token = 0;
		receive->link = job->link;
		job->link = NULL;
	} else {
		receive = NULL;
	}
	pthread_mutex_unlock(&ds->lock);
	if (!receive) {
		debug(D_VINE, "data service: no receive waits for connect-back token %" PRIu64, token);
		return 0;
	}
	debug(D_VINE, "checkpoint connected back: %s", receive->name);
	if (!thread_pool_submit(ds->threads, transfer_run, receive)) {
		pthread_mutex_lock(&ds->lock);
		receive->success = 0;
		job_finish_locked(ds, receive);
		pthread_mutex_unlock(&ds->lock);
	}
	return 1;
}

/* Serve one Worker request from the vault without any Manager table lookup, or pass a connection that a Worker opened
 * to send a file to the receive waiting for it. */
static int serve_request(struct transfer_job *job)
{
	struct vine_manager_data_service *ds = job->owner;
	char line[VINE_DATA_LINE_MAX], encoded[VINE_DATA_LINE_MAX];
	int used = 0;
	uint64_t token = 0;
	int valid = (!job->password || link_auth_password(job->link, job->password, time(NULL) + job->timeout)) && link_readline(job->link, line, sizeof(line), time(NULL) + job->timeout);
	if (valid && sscanf(line, "connect-back %" SCNu64 "%n", &token, &used) == 1 && !line[used]) {
		return attach_connect_back(job, token);
	}
	valid = valid && sscanf(line, "get %4095s%n", encoded, &used) == 1 && !line[used];
	if (!valid) {
		return 0;
	}
	char name[VINE_DATA_LINE_MAX];
	url_decode(encoded, name, sizeof(name));
	job->name = strdup(name);
	if (!job->name) {
		return 0;
	}
	int valid_name = job->name[0] && !strchr(job->name, '/') && strcmp(job->name, ".") && strcmp(job->name, "..");
	char *path = valid_name ? string_format("%s/%s", ds->vault_directory, job->name) : NULL;
	valid = send_entry(job, path ? path : "");
	free(path);
	return valid;
}

static void transfer_run(void *argument)
{
	struct transfer_job *job = argument;
	struct vine_manager_data_service *ds = job->owner;
	pthread_mutex_lock(&ds->lock);
	int stopping = ds->stopping || job->cancelled;
	/* A Worker that connected back has already opened and authenticated the connection. */
	struct link *link = job->link;
	pthread_mutex_unlock(&ds->lock);
	if (stopping) {
		job->success = 0;
	} else if (job->displace) {
		job->success = displace_entry(job);
	} else if (job->data) {
		job->success = write_data(job);
	} else if (job->file && link) {
		job->success = receive_file(job);
	} else if (job->file) {
		link = link_connect(job->ip, job->port, time(NULL) + job->timeout);
		pthread_mutex_lock(&ds->lock);
		job->link = link;
		stopping = ds->stopping || job->cancelled;
		pthread_mutex_unlock(&ds->lock);
		job->success = link && !stopping && (!job->password || link_auth_password(link, job->password, time(NULL) + job->timeout)) && receive_file(job);
	} else {
		job->success = serve_request(job);
	}
	pthread_mutex_lock(&ds->lock);
	job_finish_locked(ds, job);
	pthread_mutex_unlock(&ds->lock);
}

/* Hand an admitted job to an executor. A receive from a Worker that connects back waits without an executor until its
 * connection arrives. Return zero if no executor took the job. */
static int job_start(struct vine_manager_data_service *ds, struct transfer_job *job)
{
	if (job->token) {
		pthread_mutex_lock(&ds->lock);
		itable_insert(ds->waiting, job->token, job);
		pthread_mutex_unlock(&ds->lock);
		return 1;
	}
	return thread_pool_submit(ds->threads, transfer_run, job);
}

/* Admit a job and start it, except a receive over the control connection or a store, which wait for a reply without an
 * executor. On failure the job is released and zero is returned. */
static int job_submit(struct vine_manager *manager, struct transfer_job *job)
{
	struct vine_manager_data_service *ds = manager->ds;
	job->owner = ds;
	/* A transfer fails after min-transfer-timeout without progress, or T of its worker with the timeout framework on.
	 * The source is still a valid worker here. */
	job->timeout = vine_manager_worker_timeout(manager, job->source, manager->minimum_transfer_timeout);
	job->password = manager->password ? strdup(manager->password) : NULL;
	job_track(ds, job);
	if (!job->request && !job->store && !job_start(ds, job)) {
		job_untrack(ds, job);
		job_delete(job);
		return 0;
	}
	return 1;
}

/* Fail a receive that has no executor, on the Manager thread. */
static void fail_receive(struct vine_manager_data_service *ds, struct transfer_job *job)
{
	pthread_mutex_lock(&ds->lock);
	job->success = 0;
	job_finish_locked(ds, job);
	pthread_mutex_unlock(&ds->lock);
}

/* Cancel a receive without waiting for it. Its socket is shut down so a connected executor returns promptly, and a
 * receive that waits for its Worker to connect back or for an inline reply finishes at once. The reply of an inline
 * request is then read and discarded. */
static void cancel_receive(struct vine_manager_data_service *ds, struct transfer_job *job)
{
	pthread_mutex_lock(&ds->lock);
	if (job_is_active_receive(job)) {
		receive_hold(ds, job, -1);
	}
	job->cancelled = 1;
	if (job->token) {
		stop_waiting_locked(ds, job);
	} else if (job->request) {
		job->request->job = NULL;
		job->request = NULL;
		job->success = 0;
		job_finish_locked(ds, job);
	} else if (job->store) {
		/* A store ends with the Worker's answer, which may still bring a file to delete. Only a store whose Worker was
		 * removed, which never answers, ends now. Its file, if the Worker still writes one, goes with the run directory. */
		if (!job->source && !job->answered) {
			store_answered_locked(ds, job, 0);
			job->success = 0;
			job_finish_locked(ds, job);
		}
	} else if (job->link) {
		shutdown(link_fd(job->link), SHUT_RDWR);
	}
	pthread_mutex_unlock(&ds->lock);
}

/* Fail receives whose Worker did not connect back in time. They are few, at most one per receive slot, and they are
 * checked at most once a second. */
static void expire_connect_backs(struct vine_manager_data_service *ds)
{
	time_t now = time(NULL);
	if (now < ds->next_expiry) {
		return;
	}
	ds->next_expiry = now + 1;
	struct list *expired = list_create();
	pthread_mutex_lock(&ds->lock);
	uint64_t token;
	struct transfer_job *job;
	ITABLE_ITERATE(ds->waiting, token, job)
	{
		if (job->deadline <= now) {
			list_push_tail(expired, job);
		}
	}
	while ((job = list_pop_head(expired))) {
		debug(D_VINE, "checkpoint %s: its Worker did not connect back", job->name);
		stop_waiting_locked(ds, job);
	}
	pthread_mutex_unlock(&ds->lock);
	list_delete(expired);
}

struct vine_manager_data_service *vine_manager_data_service_create(const char *runtime_directory)
{
	struct vine_manager_data_service *ds = calloc(1, sizeof(*ds));
	if (!ds) {
		return NULL;
	}
	ds->notify_fd = -1;
	pthread_mutex_init(&ds->lock, NULL);
	ds->jobs = set_create(0);
	ds->file_jobs = hash_table_create(0, 0);
	ds->source_jobs = itable_create(0);
	ds->tier_count = 1;
	ds->tiers[0].removals.owner = ds;
	ds->tiers[0].removals.items = list_create();
	ds->tiers[0].displaceable = priority_queue_create(0);
	ds->ready = list_create();
	ds->vault_table = hash_table_create(0, 0);
	ds->waiting = itable_create(0);
	ds->inline_requests = itable_create(0);
	ds->next_token = (uint64_t)random_int64() | 1;
	ds->memory_limit = VINE_DATA_MEMORY_LIMIT;
	ds->vault_directory = string_format("%s/staging/vault-XXXXXX", runtime_directory);
	if (!mkdtemp(ds->vault_directory)) {
		free(ds->vault_directory);
		ds->vault_directory = NULL;
		vine_manager_data_service_delete(ds);
		return NULL;
	}
	int descriptors[2];
	if (pipe(descriptors) < 0) {
		vine_manager_data_service_delete(ds);
		return NULL;
	}
	ds->notification = link_attach_to_fd(descriptors[0]);
	ds->notify_fd = descriptors[1];
	fcntl(descriptors[0], F_SETFD, FD_CLOEXEC);
	fcntl(descriptors[1], F_SETFD, FD_CLOEXEC);
	fcntl(descriptors[1], F_SETFL, O_NONBLOCK);
	ds->listener = link_serve(0);
	if (!ds->listener) {
		const char *low = getenv("TCP_LOW_PORT");
		const char *high = getenv("TCP_HIGH_PORT");
		debug(D_NOTICE, "no free port for the manager's data listener in the port range %s-%s; give the manager a range with a free port besides its own", low ? low : "default", high ? high : "default");
	}
	/* Let many Workers wait for a slot in the kernel instead of retrying dropped connections. SOMAXCONN is only 128,
	 * so ask for more, and the kernel lowers it to net.core.somaxconn. */
	if (ds->listener) {
		listen(link_fd(ds->listener), 4096);
	}
	/* Cancelled receives release their slots before their executors return, so allow one spare executor per slot. */
	ds->threads = thread_pool_create(VINE_DATA_THREADS);
	if (!ds->listener || !ds->notification || !ds->threads || !ds->vault_table || !ds->waiting || !ds->inline_requests || !ds->source_jobs || !ds->tiers[0].displaceable) {
		vine_manager_data_service_delete(ds);
		return NULL;
	}
	return ds;
}

/* Free the items of a removal queue that no executor took. */
static void removal_queue_clear(struct removal_queue *queue)
{
	if (!queue->items) {
		return;
	}
	struct removal *item;
	while ((item = list_pop_head(queue->items))) {
		free(item->path);
		free(item);
	}
	list_delete(queue->items);
	queue->items = NULL;
}

void vine_manager_data_service_delete(struct vine_manager_data_service *ds)
{
	if (!ds) {
		return;
	}
	pthread_mutex_lock(&ds->lock);
	ds->stopping = 1;
	struct transfer_job *job;
	int iteration;
	SET_ITERATE(ds->jobs, iteration, job)
	{
		if (job->link) {
			shutdown(link_fd(job->link), SHUT_RDWR);
		}
	}
	pthread_mutex_unlock(&ds->lock);
	if (ds->threads) {
		thread_pool_delete(ds->threads);
	}
	/* Every executor has returned. A receive that the Manager has not released, because it was still running, waiting
	 * for its Worker to connect back or for an inline reply, or ready but not yet taken by a Manager step, ends here as
	 * cancelled. Nothing is published or reported, because the Manager and the callers' contexts are going away. */
	while ((job = set_pop(ds->jobs))) {
		if (job->file && !job->spill && !job->displace) {
			log_receive_end(ds, job, "cancelled", 0);
		}
		job_delete(job);
	}
	set_delete(ds->jobs);
	if (ds->file_jobs) {
		hash_table_delete(ds->file_jobs);
	}
	if (ds->source_jobs) {
		itable_delete(ds->source_jobs);
	}
	/* Paths that no executor took are inside the vault or the run directory of a lower tier, which are deleted below. */
	for (int k = 0; k < ds->tier_count; k++) {
		removal_queue_clear(&ds->tiers[k].removals);
	}
	list_delete(ds->ready);
	if (ds->waiting) {
		itable_delete(ds->waiting);
	}
	if (ds->inline_requests) {
		uint64_t worker;
		struct list *requests;
		ITABLE_ITERATE(ds->inline_requests, worker, requests)
		{
			list_clear(requests, (void *)inline_request_delete);
			list_delete(requests);
		}
		itable_delete(ds->inline_requests);
	}
	if (ds->listener) {
		link_close(ds->listener);
	}
	if (ds->notification) {
		link_close(ds->notification);
	}
	if (ds->notify_fd >= 0) {
		close(ds->notify_fd);
	}
	for (int k = 0; k < ds->tier_count; k++) {
		struct vault_entry *entry;
		while ((entry = priority_queue_pop(ds->tiers[k].displaceable))) {
			vault_entry_unref(entry);
		}
		priority_queue_delete(ds->tiers[k].displaceable);
	}
	if (ds->vault_table) {
		hash_table_clear(ds->vault_table, (void *)vault_entry_delete);
		hash_table_delete(ds->vault_table);
	}
	if (ds->vault_directory) {
		unlink_recursive(ds->vault_directory);
		free(ds->vault_directory);
	}
	for (int k = 1; k < ds->tier_count; k++) {
		/* A run directory holds only this vault's files, so it goes with the vault. This is the one place where the
		 * Manager thread waits for the file system of a lower tier, when the Manager ends. */
		char *directory = ds->tiers[k].directory;
		unlink_recursive(directory);
		if (access(directory, F_OK) == 0) {
			debug(D_NOTICE, "could not remove the run directory %s of the vault's tier %d: %s", directory, k, strerror(errno));
		}
		free(directory);
	}
	pthread_mutex_destroy(&ds->lock);
	free(ds);
}

int vine_manager_data_service_port(struct vine_manager_data_service *ds)
{
	char address[LINK_ADDRESS_MAX];
	int port = 0;
	link_address_local(ds->listener, address, &port);
	return port;
}

void vine_manager_data_service_poll(struct vine_manager_data_service *ds, struct link_poll_set *set)
{
	/* Watch the listener while a request slot is free. Otherwise connections wait in the kernel backlog without
	 * waking the Manager repeatedly. */
	int accepting = slots_in_use(ds, 0) < VINE_DATA_REQUEST_SLOTS;
	link_poll_set_add(set, ds->listener, accepting ? LINK_READ : 0, NULL);
	link_poll_set_add(set, ds->notification, LINK_READ, NULL);
}

/* Index a complete vault entry so the Manager thread can query it without touching the filesystem, and count its size
 * in vault_used. A small entry came inline and goes to Workers inline (vine_manager_data_service_vault_small_file()).
 * Return the new entry, or NULL when the name already had one. */
static struct vault_entry *vault_insert(struct vine_manager_data_service *ds, struct vine_file *file, int64_t size, int small)
{
	if (hash_table_lookup(ds->vault_table, file->cached_name)) {
		return NULL;
	}
	struct vault_entry *entry = calloc(1, sizeof(*entry));
	if (!entry) {
		return NULL;
	}
	entry->file = vine_file_addref(file);
	entry->size = size;
	entry->small = small;
	entry->refs = 1;
	hash_table_insert(ds->vault_table, file->cached_name, entry);
	file->vault_entry = entry;
	ds->tiers[0].used += size;
	return entry;
}

/* Append an entry held in memory to the list of entries that may be written to disk. */
static void memory_list_push(struct vine_manager_data_service *ds, struct vault_entry *entry)
{
	entry->older = ds->memory_newest;
	entry->newer = NULL;
	if (ds->memory_newest) {
		ds->memory_newest->newer = entry;
	} else {
		ds->memory_oldest = entry;
	}
	ds->memory_newest = entry;
}

/* Take an entry out of the list of entries that may be written to disk. */
static void memory_list_remove(struct vine_manager_data_service *ds, struct vault_entry *entry)
{
	if (entry->older) {
		entry->older->newer = entry->newer;
	} else if (ds->memory_oldest == entry) {
		ds->memory_oldest = entry->newer;
	}
	if (entry->newer) {
		entry->newer->older = entry->older;
	} else if (ds->memory_newest == entry) {
		ds->memory_newest = entry->older;
	}
	entry->older = entry->newer = NULL;
}

/* Return the bytes of an entry held in memory, or NULL. */
static const char *memory_bytes(struct vault_entry *entry)
{
	return entry->data ? link_writer_shared_bytes(entry->data) : NULL;
}

/* Forget the bytes of an entry held in memory, whose data is now on disk at the given path, or no longer needed when
 * path is NULL. A job writing them to disk is cancelled, and its completion is ignored because the entry no longer
 * refers to it. Worker queues that still hold the data of an entry on disk read it from there when it reaches their
 * head, so the vault's memory accounts for every byte of checkpoints in memory but those of removed entries. */
static void memory_release(struct vine_manager_data_service *ds, struct vault_entry *entry, const char *path)
{
	if (!entry->data) {
		return;
	}
	if (entry->spill) {
		pthread_mutex_lock(&ds->lock);
		entry->spill->cancelled = 1;
		pthread_mutex_unlock(&ds->lock);
		entry->spill = NULL;
		ds->memory_spilling -= entry->size;
		/* The job may still be reading the bytes, so queues that hold them keep them. */
		path = NULL;
	} else {
		memory_list_remove(ds, entry);
	}
	if (path && link_writer_shared_unload(entry->data, path)) {
		entry->on_disk = entry->data;
	} else {
		link_writer_shared_release(entry->data);
	}
	entry->data = NULL;
	ds->memory_used -= entry->size;
	ds->memory_entries--;
}

/* While checkpoints held in memory exceed the memory limit, write the oldest ones to disk on executors, at most
 * VINE_DATA_SPILLS at once. An entry stays readable from memory until its write completes. */
static void memory_spill(struct vine_manager_data_service *ds)
{
	while (ds->memory_used - ds->memory_spilling > ds->memory_limit && ds->spills < VINE_DATA_SPILLS && ds->memory_oldest) {
		struct vault_entry *entry = ds->memory_oldest;
		struct transfer_job *job = calloc(1, sizeof(*job));
		if (!job) {
			return;
		}
		job->owner = ds;
		job->spill = 1;
		job->file = vine_file_addref(entry->file);
		job->path = string_format("%s/%s", ds->vault_directory, entry->file->cached_name);
		job->name = strdup(entry->file->cached_name);
		if (!job->name) {
			job_delete(job);
			return;
		}
		/* The job holds the bytes with its own reference, so they outlive a removal of the entry during the write. */
		job->spilled = link_writer_shared_hold(entry->data);
		job->data = (char *)link_writer_shared_bytes(entry->data);
		job->data_length = entry->size;
		job->data_mode = entry->mode;
		job_track(ds, job);
		if (!thread_pool_submit(ds->threads, transfer_run, job)) {
			job_untrack(ds, job);
			job_delete(job);
			return;
		}
		memory_list_remove(ds, entry);
		entry->spill = job;
		ds->spills++;
		ds->memory_spilling += entry->size;
	}
}

/* Release a finished write of an entry held in memory. An entry that still refers to the job is on disk now, or keeps
 * its bytes in memory when the write failed, and is not written again. */
static void finish_spill(struct vine_manager_data_service *ds, struct transfer_job *job)
{
	ds->spills--;
	struct vault_entry *entry = job->removed ? NULL : hash_table_lookup(ds->vault_table, job->name);
	if (!entry || entry->spill != job) {
		return;
	}
	entry->spill = NULL;
	ds->memory_spilling -= entry->size;
	if (job->success) {
		/* The job no longer reads the bytes, so they leave memory unless queues are writing them. The entry is in no
		 * list, so the release takes it out of none. */
		memory_release(ds, entry, job->path);
		debug(D_VINE, "vault entry %s: written to disk memory_used=%" PRId64, job->name, ds->memory_used);
	} else {
		debug(D_VINE, "vault entry %s: could not be written to disk, so it stays in memory", job->name);
	}
}

static void queue_removal(struct removal_queue *queue, char *path, int64_t bytes);

/* Add a regular checkpoint file to the queue of entries that may leave its tier for a lower one. The queue holds a
 * reference, so its item stays valid after the entry is removed. Costs O(log entries). */
static void displaceable_push(struct vine_manager_data_service *ds, struct vault_entry *entry)
{
	int64_t sizes = MIN(entry->size / VINE_DATA_RANK_UNIT, VINE_DATA_RANK_SIZES - 1);
	double rank = (double)((uint64_t)sizes * VINE_DATA_RANK_ORDERS + ds->next_rank++ % VINE_DATA_RANK_ORDERS);
	if (priority_queue_push(ds->tiers[entry->tier].displaceable, entry, rank) >= 0) {
		entry->queued = 1;
		entry->refs++;
	}
}

/* Return the largest entry that may leave a tier, the newest among those of one size, or NULL. Items of removed
 * entries are dropped as they reach the top, so the cost is O(log entries) for each. */
static struct vault_entry *displaceable_top(struct vine_manager_data_service *ds, int tier)
{
	struct vault_tier *t = &ds->tiers[tier];
	struct vault_entry *entry;
	while ((entry = priority_queue_peek_top(t->displaceable))) {
		if (!entry->removed) {
			return entry;
		}
		priority_queue_pop(t->displaceable);
		t->stale--;
		vault_entry_unref(entry);
	}
	return NULL;
}

/* Rebuild a tier's queue of displaceable entries without the items of removed entries once those outnumber the live
 * ones, so the queue is never more than twice the entries it serves. A rebuild visits every item, and at least half of
 * them are items that removals left since the last one, so a removal costs O(log entries) amortized. */
static void displaceable_compact(struct vine_manager_data_service *ds, int tier)
{
	struct vault_tier *t = &ds->tiers[tier];
	int size = priority_queue_size(t->displaceable);
	if (t->stale < VINE_DATA_RANK_STALE || 2 * t->stale <= size) {
		return;
	}
	struct priority_queue *live = priority_queue_create(0);
	if (!live) {
		return;
	}
	for (int i = 0; i < size; i++) {
		struct vault_entry *entry = priority_queue_peek_at(t->displaceable, i);
		if (entry->removed) {
			vault_entry_unref(entry);
		} else if (priority_queue_push(live, entry, priority_queue_get_priority_at(t->displaceable, i)) < 0) {
			entry->queued = 0;
			vault_entry_unref(entry);
		}
	}
	priority_queue_delete(t->displaceable);
	t->displaceable = live;
	t->stale = 0;
}

/* Record that the data of an entry is now in a lower tier at the path, which the entry takes, and count its bytes
 * there instead of in the tier it leaves. The caller owns the path that the entry had. */
static void entry_enter_tier(struct vine_manager_data_service *ds, struct vault_entry *entry, int tier, char *path)
{
	struct vault_tier *old = &ds->tiers[entry->tier];
	old->used -= MIN(old->used, entry->size);
	if (entry->tier > 0) {
		old->entries--;
	}
	entry->tier = tier;
	entry->lower_path = path;
	ds->tiers[tier].used += entry->size;
	ds->tiers[tier].entries++;
}

/* Queue an entry that came to rest in a tier as displaceable, when it is one regular file larger than an inline
 * transfer and a tier lies below its own. */
static void displaceable_offer(struct vine_manager_data_service *ds, struct vault_entry *entry)
{
	if (entry->regular && entry->size > VINE_DATA_INLINE_BYTES && !ds->tiers[entry->tier].shared && tier_below(ds, entry->tier) > 0) {
		displaceable_push(ds, entry);
	}
}

static vine_manager_checkpoint_result_t displace_start(struct vine_manager_data_service *ds, struct vault_entry *entry);

/* Plan where a file of the size goes, from the tier first downwards, by one rule at every tier. A tier with room takes
 * it. A tier without room whose displacements in progress free enough refuses with BUSY and chooses no further victim.
 * Otherwise, when the file is smaller than the tier's largest displaceable entry, that entry is displaced to the tiers
 * below by this same rule and the file is refused with BUSY, to be requested again, which the end of a copy wakes. The
 * freed room is reserved for no file. A file at least as large as that entry, or with none to displace, is tried in
 * the next tier. A chain of displacements so completes from the bottom up over successive requests. With single set
 * only the first tier is tried, as for a file that comes inline, which never enters a lower tier. Return the tier that
 * takes the file, or -1 and the refusal: BUSY, or FULL when no tier takes it or makes room. Costs O(tiers * log entries). */
static int tier_place(struct vine_manager_data_service *ds, int first, int64_t size, int single, vine_manager_checkpoint_result_t *refused)
{
	*refused = VINE_CHECKPOINT_FULL;
	for (int k = first; k >= 0; k = single ? -1 : tier_below(ds, k)) {
		struct vault_tier *t = &ds->tiers[k];
		if (tier_has_room(t, size)) {
			return k;
		}
		if (t->used + t->reserved - t->evicting + size <= t->limit) {
			*refused = VINE_CHECKPOINT_BUSY;
			return -1;
		}
		struct vault_entry *victim = displaceable_top(ds, k);
		if (victim && size < victim->size && displace_start(ds, victim) == VINE_CHECKPOINT_BUSY) {
			*refused = VINE_CHECKPOINT_BUSY;
			return -1;
		}
		if (single && t->evicting > 0) {
			/* Displacements in progress may still make room for it. */
			*refused = VINE_CHECKPOINT_BUSY;
		}
	}
	return -1;
}

/* Displace the largest displaceable entry of a tier: place it in the tiers below by the rule of tier_place(), and copy
 * it there on an executor when one of them has room, which is reserved until the copy ends. The entry stays readable
 * at its vault path throughout, and its bytes count in its tier's evicting until then. Return BUSY when the copy
 * started, or when it waits for room that tiers below are making, and FULL when no tier below can take the entry. */
static vine_manager_checkpoint_result_t displace_start(struct vine_manager_data_service *ds, struct vault_entry *entry)
{
	int from = entry->tier;
	int below = tier_below(ds, from);
	if (below < 0) {
		return VINE_CHECKPOINT_FULL;
	}
	vine_manager_checkpoint_result_t refused;
	int to = tier_place(ds, below, entry->size, 0, &refused);
	if (to < 0) {
		return refused;
	}
	if (ds->displacements >= VINE_DATA_DISPLACEMENTS) {
		return VINE_CHECKPOINT_BUSY;
	}
	struct transfer_job *job = calloc(1, sizeof(*job));
	if (!job) {
		return VINE_CHECKPOINT_BUSY;
	}
	job->owner = ds;
	job->displace = 1;
	job->from = from;
	job->tier = to;
	job->file = vine_file_addref(entry->file);
	job->name = strdup(entry->file->cached_name);
	job->path = string_format("%s/%s", ds->vault_directory, entry->file->cached_name);
	job->source_path = from > 0 ? strdup(entry->lower_path) : string_format("%s/%s", ds->vault_directory, entry->file->cached_name);
	job->lower_path = tier_next_path(ds, to);
	if (!job->name || !job->path || !job->source_path || !job->lower_path) {
		job_delete(job);
		return VINE_CHECKPOINT_BUSY;
	}
	job_track(ds, job);
	if (!thread_pool_submit(ds->threads, transfer_run, job)) {
		job_untrack(ds, job);
		job_delete(job);
		return VINE_CHECKPOINT_BUSY;
	}
	/* The entry is the top of its tier's queue, and leaves it while it is being copied. */
	priority_queue_pop(ds->tiers[from].displaceable);
	entry->queued = 0;
	entry->refs--;
	entry->displace = job;
	ds->displacements++;
	ds->tiers[from].displacing++;
	ds->tiers[from].evicting += entry->size;
	job->reserved = entry->size;
	ds->tiers[to].reserved += job->reserved;
	debug(D_VINE, "vault entry %s: displacing %" PRId64 " bytes from tier %d to tier %d used=%" PRId64 " reserved=%" PRId64 " evicting=%" PRId64, job->name, entry->size, from, to, ds->tiers[from].used, ds->tiers[from].reserved, ds->tiers[from].evicting);
	return VINE_CHECKPOINT_BUSY;
}

/* Release a finished displacement and return its reservation. An entry that still refers to the job has its data in
 * the lower tier now, and its old copy in a lower tier is queued for deletion there, or it stays in its tier when the
 * copy failed, and may be chosen again. An entry removed during the copy is gone with its link, and a copy that was
 * completed for it is deleted. */
static void finish_displace(struct vine_manager_data_service *ds, struct transfer_job *job)
{
	struct vault_tier *from = &ds->tiers[job->from];
	struct vault_tier *to = &ds->tiers[job->tier];
	ds->displacements--;
	from->displacing--;
	to->reserved -= job->reserved;
	struct vault_entry *entry = job->removed ? NULL : hash_table_lookup(ds->vault_table, job->name);
	int live = entry && entry->displace == job;
	/* A copy that failed while its entry stayed is tried again with the next file that needs room, so each such
	 * failure counts against a tier, whatever failed, and a copy that can never succeed ends them: against the tier
	 * it could not read, or else the tier it wrote. */
	if (job->success) {
		tier_count_result(ds, job->tier, 1);
		tier_count_result(ds, job->from, 1);
	} else if (job->source_failed && job->from > 0) {
		tier_count_result(ds, job->from, 0);
	} else if (job->tier_error || live) {
		tier_count_result(ds, job->tier, 0);
	}
	if (!live) {
		if (job->success) {
			queue_removal(&to->removals, job->lower_path, job->received);
			job->lower_path = NULL;
		}
		debug(D_VINE, "vault entry %s: displacement cancelled", job->name);
		return;
	}
	entry->displace = NULL;
	from->evicting -= entry->size;
	if (job->success) {
		char *old = entry->lower_path;
		entry_enter_tier(ds, entry, job->tier, job->lower_path);
		job->lower_path = NULL;
		if (old) {
			queue_removal(&from->removals, old, entry->size);
		}
		from->displaced_entries++;
		from->displaced_bytes += entry->size;
		displaceable_offer(ds, entry);
		debug(D_VINE, "vault entry %s: displaced from tier %d to tier %d used=%" PRId64 " reserved=%" PRId64 " evicting=%" PRId64 " tier_used=%" PRId64, job->name, job->from, job->tier, from->used, from->reserved, from->evicting, to->used);
	} else {
		from->displacements_failed++;
		displaceable_push(ds, entry);
		debug(D_VINE, "vault entry %s: could not be displaced from tier %d to tier %d, so it stays", job->name, job->from, job->tier);
	}
}

/* Release a finished receive: return its reservation, publish its file, and report the result.
 * Success means the file was renamed into the vault before any cancellation, or that the data of an inline reply is
 * held in memory. A removed receive, whose name vault removal already freed, never publishes. */
static void finish_receive(struct vine_manager *manager, struct transfer_job *job)
{
	struct vine_manager_data_service *ds = manager->ds;
	int published = job->success && !job->removed;
	int in_memory = 0;
	struct link_writer_shared *held = NULL;
	if (published && job->held) {
		/* The data of an inline reply was not written: the entry holds it. A receive that cannot keep it fails. */
		held = link_writer_shared_create(job->data, job->data_length);
		if (held) {
			job->data = NULL;
		} else {
			published = 0;
		}
	}
	if (job->tier > 0 && (job->success || job->tier_error)) {
		tier_count_result(ds, job->tier, job->success);
	}
	if (published) {
		manager->stats->bytes_checkpointed += job->received;
		struct vault_entry *entry = vault_insert(ds, job->file, job->received, job->data != NULL || held);
		if (entry && entry->small) {
			entry->mode = job->data_mode;
		}
		if (entry && held) {
			entry->data = held;
			held = NULL;
			memory_list_push(ds, entry);
			ds->memory_used += entry->size;
			ds->memory_entries++;
			in_memory = 1;
		}
		if (entry && job->lower_path) {
			entry_enter_tier(ds, entry, job->tier, job->lower_path);
			job->lower_path = NULL;
		}
		if (entry) {
			/* A large regular file may leave its tier for a lower one later. Without lower tiers no entry is queued,
			 * so the vault does no work for them. */
			entry->regular = job->regular;
			displaceable_offer(ds, entry);
		}
	}
	if (job->success && job->lower_path) {
		/* The data reached the lower tier, and its entry was removed before it was indexed. */
		queue_removal(&ds->tiers[job->tier].removals, job->lower_path, job->received);
		job->lower_path = NULL;
	}
	link_writer_shared_release(held);
	/* The vault is a source of a published file, so ready tasks that wait for one may run, and tasks that waited for
	 * the file to come inline use another source when it did not. */
	vine_schedule_wake_declared_file(manager, job->file);
	/* A receive withdrawn by vault removal, such as the pruning of its file, is cancelled, not failed. */
	log_receive_end(ds, job, published ? "complete" : (job->removed ? "cancelled" : "failed"), in_memory);
	if (job->transfer_id) {
		/* A record already removed because its source Worker disconnected is ignored. */
		vine_current_transfers_remove(manager, job->transfer_id);
	}
	if (job->complete) {
		job->complete(job->argument, job->file, published ? 1 : (job->source_error && !job->removed ? -1 : 0));
	}
	if (in_memory) {
		memory_spill(ds);
	}
}

void vine_manager_data_service_handle(struct vine_manager *manager)
{
	struct vine_manager_data_service *ds = manager->ds;
	expire_connect_backs(ds);
	for (unsigned i = 0; i < VINE_DATA_THREADS; i++) {
		pthread_mutex_lock(&ds->lock);
		struct transfer_job *job = list_pop_head(ds->ready);
		pthread_mutex_unlock(&ds->lock);
		if (!job) {
			break;
		}
		char notification;
		read(link_fd(ds->notification), &notification, 1);
		job_untrack(ds, job);
		if (job->spill) {
			finish_spill(ds, job);
		} else if (job->displace) {
			finish_displace(ds, job);
		} else if (job->file) {
			finish_receive(manager, job);
		}
		job_delete(job);
	}
	memory_spill(ds);
	/* Connections are accepted only when the last poll found the listener readable, which saves a failed accept in
	 * every step. The listener does not block, so accepting stops at the first connection that is not pending. */
	int pending = manager->poll_set && link_poll_set_take(manager->poll_set, ds->listener, LINK_READ);
	while (pending && slots_in_use(ds, 0) < VINE_DATA_REQUEST_SLOTS) {
		struct link *link = link_accept(ds->listener, LINK_NOWAIT);
		if (!link) {
			break;
		}
		struct transfer_job *job = calloc(1, sizeof(*job));
		if (!job) {
			link_close(link);
			break;
		}
		job->link = link;
		job_submit(manager, job);
	}
}

/* Prepare a receive over a connection of its own: a Worker that connects back gets a token to present. */
static void prepare_connection(struct vine_manager *manager, struct transfer_job *job, struct vine_worker_info *worker)
{
	struct vine_manager_data_service *ds = manager->ds;
	if (!worker->transfer_connect_back) {
		return;
	}
	job->token = ds->next_token++;
	if (!ds->next_token) {
		ds->next_token = 1;
	}
	/* The Worker answers the request and connects within the minimum transfer timeout, or T with the timeout framework
	 * on. Its connection may then wait in the listener backlog while every request slot is busy, so it is allowed
	 * another one. */
	job->deadline = time(NULL) + 2 * vine_manager_worker_timeout(manager, worker, manager->minimum_transfer_timeout);
}

/* Count a started receive over a connection among the checkpoints its Worker sends, and ask a Worker that connects back
 * to connect. */
static void start_connection(struct vine_manager *manager, struct transfer_job *job, struct vine_worker_info *worker)
{
	struct vine_manager_data_service *ds = manager->ds;
	/* The record has no destination Worker and never penalizes the source on failure. */
	char *source = string_format("%s/%s", worker->transfer_url, job->name);
	job->transfer_id = vine_current_transfers_add_checkpoint(manager, worker, source, job->name);
	free(source);
	/* The Worker connects to the data port and sends the token before it answers the native get. */
	if (job->token && vine_manager_send(manager, worker, "connect-back %" PRIu64 "\n", job->token) < 0) {
		pthread_mutex_lock(&ds->lock);
		if (job->token) {
			stop_waiting_locked(ds, job);
		}
		pthread_mutex_unlock(&ds->lock);
	}
}

/* Ask the source Worker for the data of a small file over its control connection. The request joins the Worker's list
 * of requests, whose replies arrive in order. A request that cannot be sent fails its receive at once. */
static void send_inline_request(struct vine_manager *manager, struct transfer_job *job, struct vine_worker_info *worker)
{
	struct vine_manager_data_service *ds = manager->ds;
	struct inline_request *request = job->request;
	char encoded[VINE_DATA_LINE_MAX];
	url_encode(job->name, encoded, sizeof(encoded));
	if (vine_manager_send(manager, worker, "inline-get %s %d\n", encoded, VINE_DATA_INLINE_BYTES) < 0) {
		job->request = NULL;
		inline_request_delete(request);
		fail_receive(ds, job);
		return;
	}
	struct list *requests = itable_lookup(ds->inline_requests, (uintptr_t)worker);
	if (!requests) {
		requests = list_create();
		itable_insert(ds->inline_requests, (uintptr_t)worker, requests);
	}
	list_push_tail(requests, request);
}

/* Receive a file that its Worker would not send inline, too large or not a regular file, over a connection. */
static void fall_back_to_connection(struct vine_manager *manager, struct transfer_job *job, struct vine_worker_info *worker)
{
	debug(D_VINE, "checkpoint %s: not sent inline, receiving it over a connection", job->name);
	/* The receive takes a receive slot now, even beyond their number, because it was admitted already. Tasks that wait
	 * for it to come inline are woken, because it does not anymore. */
	receive_hold(manager->ds, job, -1);
	job->inline_counted = 0;
	receive_hold(manager->ds, job, 1);
	vine_schedule_wake_file(manager, job->name);
	if (!job_set_connection(manager->ds, job, worker)) {
		fail_receive(manager->ds, job);
		return;
	}
	prepare_connection(manager, job, worker);
	if (!job_start(manager->ds, job)) {
		fail_receive(manager->ds, job);
		return;
	}
	start_connection(manager, job, worker);
}

/* Parse "inline-data <name> <length> <mode>" with the name of fewer than size bytes, the length in decimal, the mode in
 * octal, and nothing after it, as sscanf did with "inline-data %4095s %lld %o%n". Return one if the line matches. It
 * is parsed without sscanf because a worker sends one for every small checkpoint. */
static int inline_data_header(const char *line, char *encoded, size_t size, long long *length, int *mode)
{
	if (!string_prefix_is(line, "inline-data ")) {
		return 0;
	}
	const char *s = line + strlen("inline-data ");
	while (*s == ' ') {
		s++;
	}
	size_t n = strcspn(s, " ");
	if (n == 0 || n >= size) {
		return 0;
	}
	memcpy(encoded, s, n);
	encoded[n] = 0;
	s += n;

	char *end;
	errno = 0;
	*length = strtoll(s, &end, 10);
	if (end == s || errno || *end != ' ') {
		return 0;
	}
	s = end;
	long value = strtol(s, &end, 8);
	if (end == s || errno || *end || value < INT_MIN || value > INT_MAX) {
		return 0;
	}
	*mode = value;
	return 1;
}

int vine_manager_data_service_inline_reply(struct vine_manager *manager, struct vine_worker_info *w, const char *line)
{
	struct vine_manager_data_service *ds = manager->ds;
	struct list *requests = ds ? itable_lookup(ds->inline_requests, (uintptr_t)w) : NULL;
	struct inline_request *request = requests ? list_peek_head(requests) : NULL;
	char encoded[VINE_DATA_LINE_MAX], name[VINE_DATA_LINE_MAX];
	long long length;
	int mode, error, used = 0;
	if (!request || request->length >= 0) {
		debug(D_VINE, "inline reply from %s without a request: %s", w->addrport, line);
		return 0;
	}
	if (inline_data_header(line, encoded, sizeof(encoded), &length, &mode)) {
		url_decode(encoded, name, sizeof(name));
		if (strcmp(name, request->name) || length < 0 || length > VINE_DATA_INLINE_BYTES) {
			debug(D_VINE, "inline reply from %s does not match its request for %s: %s", w->addrport, request->name, line);
			return 0;
		}
		request->data = malloc(length + 1);
		if (!request->data) {
			return 0;
		}
		request->length = length;
		request->mode = mode & 0777;
		/* The data usually arrived with the header. Whatever remains is read when it arrives. */
		return vine_manager_data_service_inline_read(manager, w, LINK_NOWAIT) >= 0;
	}
	if (sscanf(line, "inline-error %4095s %d%n", encoded, &error, &used) == 2 && !line[used]) {
		url_decode(encoded, name, sizeof(name));
		if (strcmp(name, request->name)) {
			debug(D_VINE, "inline reply from %s does not match its request for %s: %s", w->addrport, request->name, line);
			return 0;
		}
		list_pop_head(requests);
		struct transfer_job *job = request->job;
		inline_request_delete(request);
		if (!job) {
			return 1;
		}
		job->request = NULL;
		if (error == EFBIG || error == EISDIR) {
			fall_back_to_connection(manager, job, w);
		} else {
			/* Like a failed transfer: the file may have left the Worker's cache. A file that the Worker cannot read
			 * cannot be sent by it however often it is asked. */
			debug(D_VINE, "checkpoint %s: %s", job->name, strerror(error));
			job->source_error = error == EACCES;
			fail_receive(ds, job);
		}
		return 1;
	}
	return 0;
}

int vine_manager_data_service_inline_pending(struct vine_manager *manager, struct vine_worker_info *w)
{
	struct vine_manager_data_service *ds = manager->ds;
	struct list *requests = ds ? itable_lookup(ds->inline_requests, (uintptr_t)w) : NULL;
	struct inline_request *request = requests ? list_peek_head(requests) : NULL;
	return request && request->length >= 0;
}

int vine_manager_data_service_inline_read(struct vine_manager *manager, struct vine_worker_info *w, time_t stoptime)
{
	if (!vine_manager_data_service_inline_pending(manager, w)) {
		return 1;
	}
	struct vine_manager_data_service *ds = manager->ds;
	struct list *requests = itable_lookup(ds->inline_requests, (uintptr_t)w);
	struct inline_request *request = list_peek_head(requests);
	while (request->received < request->length) {
		ssize_t actual = link_read_avail(w->link, request->data + request->received, request->length - request->received, stoptime);
		if (actual > 0) {
			request->received += actual;
		} else if (actual < 0 && errno == ETIMEDOUT && stoptime == LINK_NOWAIT) {
			return 0;
		} else {
			debug(D_VINE, "failed to read the inline data of %s from %s", request->name, w->addrport);
			return -1;
		}
	}
	list_pop_head(requests);
	struct transfer_job *job = request->job;
	if (job) {
		job->request = NULL;
		job->data = request->data;
		job->data_length = request->length;
		job->data_mode = request->mode;
		request->data = NULL;
	}
	inline_request_delete(request);
	if (job && ds->memory_limit > 0) {
		/* The vault holds the data in memory, so the receive is published now, without an executor or the disk. */
		job->held = 1;
		job->success = 1;
		job->received = job->data_length;
		job_untrack(ds, job);
		finish_receive(manager, job);
		job_delete(job);
	} else if (job && (!job_set_path(ds, job) || !job_start(ds, job))) {
		/* An executor writes the data into the vault. */
		fail_receive(ds, job);
	}
	return 1;
}

/* How a receive is admitted. A required receive is admitted beyond the vault limit and the bound of inline receives
 * in flight. An urgent one only beyond that bound. */
typedef enum {
	RECEIVE_CHECKPOINT = 0,
	RECEIVE_URGENT = 1,
	RECEIVE_REQUIRED = 2,
} receive_kind_t;

/* Return a Worker that holds a READY replica of the file and can send it to the vault, or NULL. Neither kind of
 * checkpoint counts against the limits on the transfers that a source serves to other Workers, so a Worker that anchors
 * its outputs still serves the tasks that read them, and the reverse. A Worker answers an inline request in its main
 * loop over its control connection, without limit, and the first eligible holder from a random start sends it: under
 * the transfer limits, a small result whose Worker was sending a 64 MB checkpoint waited for that checkpoint, up to a
 * minute into a busy vault disk. A large file, received over a connection, needs a Worker that sends fewer than worker-source-max-checkpoints checkpoints and had no transfer failure within the
 * transient error interval. While checkpoints counted among a source's transfers, one 128 MiB checkpoint held every reader of
 * the source back for its 16 s, and readers held back anchoring.
 *
 * A large file also leaves through its source's network link, which the Workers of one host share with the readers they
 * serve, so it is sent from a holder whose host sends nothing to other Workers, the fewest bytes, files, and then
 * checkpoints first. Checkpoints of a host only rank it, because they slow each other but no reader. When the host of
 * every holder sends files to other Workers, a checkpoint waits (busy is set and NULL returned) for the transfers in
 * progress at its first such refusal (file->checkpoint_deferred), not for ones that start later, so it waits at most
 * for those transfers to end, which they do within the peer transfer timeout or with their Worker's removal. A fetch,
 * which the application needs now, takes the least loaded holder at once. Decided on 2026-10-23: on the cluster, hosts
 * with 1 Gb/s links ran up to 5 Workers, and readers of a file whose host was sending a checkpoint moved 24 MB/s
 * instead of 78.
 *
 * A host whose link is far slower than the others' (vine_current_transfers_host_is_slow()) takes several times as long for
 * a checkpoint, during which the sends to the readers of its other files share its link, so a holder on such a host comes
 * after every holder on another host, it sends one checkpoint at a time, and it sends only while its host sends
 * nothing to other Workers, for up to VINE_DATA_SLOW_HOST_WAIT after the first refusal, and then as any host. Decided
 * on 2026-10-24: on the cluster, two hosts with 1 Gb/s links sent 32 MB checkpoints in 0.65 s (0.16 s elsewhere),
 * 40% of them begun while their hosts sent files to readers, and a send that overlapped a checkpoint took 0.96 s instead of
 * 0.45 s. Without the limit of one, the checkpoints that waited the full time left together, up to 10 at once, and
 * each took 1.7 s. Costs O(holders). */
static struct vine_worker_info *find_checkpoint_source(struct vine_manager *manager, struct vine_file *file, int inline_receive, receive_kind_t kind, int *busy)
{
	*busy = 0;
	struct set *workers = hash_table_lookup(manager->file_worker_table, file->cached_name);
	if (!workers || set_size(workers) < 1) {
		return NULL;
	}
	timestamp_t now = timestamp_get();
	struct vine_worker_info *best = NULL;
	int best_idle = 0;
	int best_slow = 0;
	int best_sends = 0;
	int64_t best_bytes = 0;
	int best_checkpoints = 0;
	struct vine_worker_info *worker;
	int offset_bookkeep;
	int iteration;
	SET_ITERATE_RANDOM_START(workers, offset_bookkeep, iteration, worker)
	{
		if (worker->pending_removal || vine_worker_source_is_suspect(worker)) {
			continue;
		}
		if (!inline_receive && (!worker->transfer_port_active || worker->outgoing_checkpoints >= manager->worker_source_max_checkpoints || now - worker->last_transfer_failure < manager->transient_error_interval)) {
			continue;
		}
		struct vine_file_replica *replica = vine_file_replica_table_lookup(worker, file->cached_name);
		if (!replica || replica->state != VINE_FILE_REPLICA_STATE_READY) {
			continue;
		}
		if (inline_receive) {
			return worker;
		}
		int sends;
		int64_t bytes;
		int checkpoints;
		timestamp_t oldest = vine_current_transfers_host_load(worker, &sends, &bytes, &checkpoints);
		int slow = vine_current_transfers_host_is_slow(manager, worker);
		if (!oldest && !checkpoints && !slow) {
			/* Its host sends nothing. */
			return worker;
		}
		/* A host idle for this file serves no reader, or only readers that came after the file's first refusal. A slow
		 * host is idle only when it sends no checkpoint, and serves no reader until the file waited
		 * VINE_DATA_SLOW_HOST_WAIT. */
		int patient = slow && (!file->checkpoint_deferred || now - file->checkpoint_deferred < VINE_DATA_SLOW_HOST_WAIT);
		int idle = (!oldest || (!patient && file->checkpoint_deferred && oldest >= file->checkpoint_deferred)) && !(slow && checkpoints);
		if (!best || slow < best_slow || (slow == best_slow && (idle > best_idle || (idle == best_idle && (bytes < best_bytes || (bytes == best_bytes && (sends < best_sends || (sends == best_sends && checkpoints < best_checkpoints)))))))) {
			best = worker;
			best_idle = idle;
			best_slow = slow;
			best_sends = sends;
			best_bytes = bytes;
			best_checkpoints = checkpoints;
		}
	}
	if (best && !best_idle && kind == RECEIVE_CHECKPOINT) {
		if (!file->checkpoint_deferred) {
			file->checkpoint_deferred = now;
			debug(D_VINE, "checkpoint of %s waits for the transfers to workers of the hosts that hold it%s", file->cached_name, best_slow ? ", whose links are slow" : "");
		}
		*busy = 1;
		return NULL;
	}
	return best;
}


/* Return a Worker that holds a ready replica of a file and may write it into the shared tier: connected, not suspect,
 * writing fewer than VINE_DATA_SHARED_STORES_PER_WORKER stores, and sending fewer checkpoints than
 * worker-source-max-checkpoints. Costs O(holders). */
static struct vine_worker_info *find_store_source(struct vine_manager *manager, struct vine_file *file)
{
	struct set *workers = hash_table_lookup(manager->file_worker_table, file->cached_name);
	if (!workers || set_size(workers) < 1) {
		return NULL;
	}
	timestamp_t now = timestamp_get();
	struct vine_worker_info *worker;
	int offset_bookkeep;
	int iteration;
	SET_ITERATE_RANDOM_START(workers, offset_bookkeep, iteration, worker)
	{
		if (worker->pending_removal || vine_worker_source_is_suspect(worker) || worker->shared_stores >= VINE_DATA_SHARED_STORES_PER_WORKER || worker->outgoing_checkpoints >= manager->worker_source_max_checkpoints || now - worker->last_transfer_failure < manager->transient_error_interval) {
			continue;
		}
		struct vine_file_replica *replica = vine_file_replica_table_lookup(worker, file->cached_name);
		if (replica && replica->state == VINE_FILE_REPLICA_STATE_READY) {
			return worker;
		}
	}
	return NULL;
}

/* Return non-zero when a shared tier exists that may take the file: one that is not disabled, and a file that no
 * Worker refused to store, as a directory. */
static int shared_tier_takes(struct vine_manager_data_service *ds, struct vine_file *file)
{
	return ds->shared_tier && !ds->tiers[ds->shared_tier].disabled && !file->vault_store_refused && strlen(file->cached_name) < VINE_DATA_LINE_MAX / 3;
}

/* Start a store of a checkpoint into the shared tier, which shared_tier_takes(): a Worker that holds the file copies
 * it to a path in the tier's run directory and answers "vault-stored <name> <errno> <size>", so the data never passes
 * through the Manager. Return ADMITTED when the store started, FULL when the tier has no room, and BUSY when no holder
 * may write it now. A refused file stays only in Worker caches, and the caller asks again later. */
static vine_manager_checkpoint_result_t start_store(struct vine_manager *manager, struct vine_file *file, int64_t size, void (*complete)(void *, struct vine_file *, int), void *argument)
{
	struct vine_manager_data_service *ds = manager->ds;
	int k = ds->shared_tier;
	if (!tier_has_room(&ds->tiers[k], size)) {
		return VINE_CHECKPOINT_FULL;
	}
	if (ds->stores >= VINE_DATA_SHARED_STORES) {
		return VINE_CHECKPOINT_BUSY;
	}
	struct vine_worker_info *worker = find_store_source(manager, file);
	if (!worker) {
		return VINE_CHECKPOINT_BUSY;
	}
	struct transfer_job *job = calloc(1, sizeof(*job));
	if (!job) {
		return VINE_CHECKPOINT_BUSY;
	}
	job->store = 1;
	job->source = worker;
	job->name = strdup(file->cached_name);
	job->file = vine_file_addref(file);
	job->tier = k;
	job->lower_path = tier_next_path(ds, k);
	if (!job->name || !job->lower_path || !job_set_path(ds, job)) {
		job_delete(job);
		return VINE_CHECKPOINT_BUSY;
	}
	job->reserved = size;
	job->complete = complete;
	job->argument = argument;
	job->order = ++ds->next_order;
	job->regular = 1;
	job_submit(manager, job);
	/* No executor runs a store, so the transfer timeout that job_submit() copies never applies to it. */
	job->timeout = 0;
	ds->tiers[k].reserved += size;
	/* The record counts the store among the checkpoints of its Worker and never penalizes it on failure. */
	char *source = string_format("%s/%s", worker->transfer_url, job->name);
	job->transfer_id = vine_current_transfers_add_checkpoint(manager, worker, source, job->name);
	free(source);
	char tier_line[VINE_DATA_TIER_MAX];
	debug(D_VINE, "checkpoint started: %s stored by %s size=%" PRId64 " store=1%s", file->cached_name, worker->addrport, size, tier_text(ds, k, tier_line));
	char name_encoded[VINE_DATA_LINE_MAX];
	char path_encoded[VINE_DATA_LINE_MAX];
	url_encode(job->name, name_encoded, sizeof(name_encoded));
	url_encode(job->lower_path, path_encoded, sizeof(path_encoded));
	job->store_started = timestamp_get();
	ds->stores++;
	worker->shared_stores++;
	if (vine_manager_send(manager, worker, "vault-store %s %s\n", name_encoded, path_encoded) < 0) {
		pthread_mutex_lock(&ds->lock);
		store_answered_locked(ds, job, 0);
		job->success = 0;
		job_finish_locked(ds, job);
		pthread_mutex_unlock(&ds->lock);
	}
	return VINE_CHECKPOINT_ADMITTED;
}

int vine_manager_data_service_store_reply(struct vine_manager *manager, struct vine_worker_info *w, const char *line)
{
	struct vine_manager_data_service *ds = manager->ds;
	char encoded[VINE_DATA_LINE_MAX];
	char name[VINE_DATA_LINE_MAX];
	int error;
	long long size;
	if (!ds || sscanf(line, "vault-stored %4095s %d %lld", encoded, &error, &size) != 3) {
		return 0;
	}
	url_decode(encoded, name, sizeof(name));
	struct transfer_job *job;
	for (job = hash_table_lookup(ds->file_jobs, name); job; job = job->next_file_job) {
		if (job->store && !job->answered && job->source == w) {
			break;
		}
	}
	if (!job) {
		/* The store was failed when its message could not be sent, so no file is expected. */
		debug(D_VINE, "checkpoint %s: unexpected store answer from %s", name, w->addrport);
		return 1;
	}
	if (error == EISDIR) {
		/* A directory is received by the Manager instead, as before the shared tier. */
		job->file->vault_store_refused = 1;
	}
	pthread_mutex_lock(&ds->lock);
	job->received = error ? 0 : size;
	store_answered_locked(ds, job, !error);
	job->success = !error;
	job->tier_error = error && shared_errno(error);
	if (!error) {
		job->received = size;
		/* The link at the vault path is made only for a store that is still wanted. */
		job->success = job->removed || link_shared_entry(job);
	}
	job_finish_locked(ds, job);
	pthread_mutex_unlock(&ds->lock);
	if (error) {
		debug(D_VINE, "checkpoint %s: %s could not store it in the shared tier: %s", name, w->addrport, strerror(error));
	}
	return 1;
}

int vine_manager_data_service_vault_shared_path(struct vine_manager *manager, struct vine_file *file, char **path)
{
	struct vault_entry *entry = manager && manager->ds && file ? file->vault_entry : NULL;
	if (!entry || !entry->lower_path || !manager->ds->tiers[entry->tier].shared) {
		return 0;
	}
	*path = entry->lower_path;
	return 1;
}

/* Admit a receive of a temporary file into the vault. */
static vine_manager_checkpoint_result_t admit_receive(struct vine_manager *manager, struct vine_file *file, receive_kind_t kind, void (*complete)(void *, struct vine_file *, int), void *argument)
{
	struct vine_manager_data_service *ds = manager->ds;
	if (!file || file->type != VINE_TEMP) {
		return VINE_CHECKPOINT_NO_SOURCE;
	}
	if (vine_manager_data_service_vault_contains(manager, file)) {
		if (complete) {
			complete(argument, file, 1);
		}
		return VINE_CHECKPOINT_ADMITTED;
	}
	/* A cancelled receive will never publish, so a new request starts another one. A receive that the Manager started
	 * without a callback reports to the first caller that gives one. */
	struct transfer_job *job;
	for (job = hash_table_lookup(ds->file_jobs, file->cached_name); job; job = job->next_file_job) {
		if (job->file == file && job_is_active_receive(job)) {
			if (!job->complete) {
				job->complete = complete;
				job->argument = argument;
			}
			return VINE_CHECKPOINT_ADMITTED;
		}
	}
	int64_t size = (int64_t)file->size;
	/* A small file comes over the control connection of its Worker, as a small input goes the other way. */
	int inline_receive = size <= VINE_DATA_INLINE_BYTES;
	/* The vault limit bounds what memory and the vault directory hold and reserve. A file beyond it is refused, or,
	 * while a lower tier takes checkpoints, placed in one or given room by a displacement. */
	int over = !tier_has_room(&ds->tiers[0], size);
	int beyond = over && tier_below(ds, 0) > 0;
	if (beyond && inline_receive && kind == RECEIVE_REQUIRED) {
		/* A small file that the application needs now, and that the limit leaves no room for, comes over a connection
		 * into a lower tier, because a file that comes inline never goes there. */
		inline_receive = 0;
	}
	int64_t counted = MAX(size, VINE_DATA_INLINE_MINIMUM);
	/* A checkpoint of at least VINE_DATA_SHARED_MIN_BYTES goes only to the shared tier. While the tier is full or no
	 * holder may write it, it stays in Worker caches, and the caller asks again later. A smaller one takes the tiers
	 * that the Manager writes, by the rule below, and the shared tier only when they have no room for it. */
	int shared = kind == RECEIVE_CHECKPOINT && shared_tier_takes(ds, file);
	if (shared && size >= VINE_DATA_SHARED_MIN_BYTES) {
		return start_store(manager, file, size, complete, argument);
	}
	/* Only a ready task's wait for a file that comes inline makes it urgent. Other files keep the checkpoint order. */
	if (kind == RECEIVE_URGENT && !inline_receive) {
		return VINE_CHECKPOINT_BUSY;
	}
	if (inline_receive ? kind == RECEIVE_CHECKPOINT && ds->inline_flight + counted > VINE_DATA_INLINE_FLIGHT : slots_in_use(ds, 1) >= VINE_DATA_RECEIVE_SLOTS) {
		return VINE_CHECKPOINT_BUSY;
	}
	if (kind != RECEIVE_REQUIRED && over && !beyond) {
		/* A checkpoint that the tiers of the Manager have no room for goes to the shared tier, whatever its size. */
		return shared ? start_store(manager, file, size, complete, argument) : VINE_CHECKPOINT_FULL;
	}
	int busy;
	struct vine_worker_info *worker = find_checkpoint_source(manager, file, inline_receive, kind, &busy);
	if (busy) {
		return VINE_CHECKPOINT_BUSY;
	}
	if (!worker || strlen(file->cached_name) >= VINE_DATA_LINE_MAX / 3) {
		return VINE_CHECKPOINT_NO_SOURCE;
	}
	/* The tier is planned here, where the size is known and a source exists, before the get is sent. A file that the
	 * application needs now never waits for a displacement: it takes the first tier with room, and the top tier
	 * beyond its limit when none has, which only happens when every lower tier is bounded and full. */
	int tier = 0;
	if (beyond && kind == RECEIVE_REQUIRED) {
		for (int k = tier_below(ds, 0); k > 0 && tier == 0; k = tier_below(ds, k)) {
			if (tier_has_room(&ds->tiers[k], size)) {
				tier = k;
			}
		}
	} else if (beyond) {
		vine_manager_checkpoint_result_t refused;
		tier = tier_place(ds, 0, size, inline_receive, &refused);
		if (tier < 0 && refused == VINE_CHECKPOINT_FULL && shared) {
			return start_store(manager, file, size, complete, argument);
		} else if (tier < 0) {
			return refused;
		}
	}
	job = calloc(1, sizeof(*job));
	if (!job) {
		return VINE_CHECKPOINT_BUSY;
	}
	job->source = worker;
	job->port = worker->transfer_port;
	job->name = strdup(file->cached_name);
	job->file = vine_file_addref(file);
	/* A receive that comes inline and stays in memory needs neither the source's address nor a vault path, so they are
	 * made only for a receive over a connection or a write to disk (job_set_connection(), job_set_path()). */
	if (!job->name || (!inline_receive && !job_set_connection(ds, job, worker))) {
		job_delete(job);
		return VINE_CHECKPOINT_BUSY;
	}
	job->tier = tier;
	if (tier > 0) {
		job->lower_path = tier_next_path(ds, tier);
		if (!job->lower_path) {
			job_delete(job);
			return VINE_CHECKPOINT_BUSY;
		}
	}
	job->reserved = size;
	job->complete = complete;
	job->argument = argument;
	job->order = ++ds->next_order;
	struct inline_request *request = NULL;
	if (inline_receive) {
		request = calloc(1, sizeof(*request));
		if (!request) {
			job_delete(job);
			return VINE_CHECKPOINT_BUSY;
		}
		request->name = strdup(file->cached_name);
		request->length = -1;
		request->job = job;
		job->request = request;
		job->inline_counted = counted;
	} else {
		prepare_connection(manager, job, worker);
	}
	if (!job_submit(manager, job)) {
		return VINE_CHECKPOINT_BUSY;
	}
	ds->tiers[tier].reserved += size;
	if (file->checkpoint_deferred) {
		debug(D_VINE, "checkpoint of %s waited %.3f s for the transfers to workers of the hosts that hold it", file->cached_name, (timestamp_get() - file->checkpoint_deferred) / 1000000.0);
		file->checkpoint_deferred = 0;
	}
	char tier_line[VINE_DATA_TIER_MAX];
	debug(D_VINE, "checkpoint started: %s from %s:%d size=%" PRId64 " required=%d urgent=%d connect_back=%d inline=%d vault_used=%" PRId64 " vault_reserved=%" PRId64 " vault_limit=%" PRId64 "%s", file->cached_name, worker->transfer_host, worker->transfer_port, size, kind == RECEIVE_REQUIRED, kind == RECEIVE_URGENT, worker->transfer_connect_back, inline_receive, ds->tiers[0].used, ds->tiers[0].reserved, ds->tiers[0].limit, tier_text(ds, tier, tier_line));
	if (inline_receive) {
		send_inline_request(manager, job, worker);
	} else {
		start_connection(manager, job, worker);
	}
	return VINE_CHECKPOINT_ADMITTED;
}

vine_manager_checkpoint_result_t vine_manager_data_service_checkpoint(struct vine_manager *manager, struct vine_file *file, void (*complete)(void *, struct vine_file *, int), void *argument)
{
	return admit_receive(manager, file, RECEIVE_CHECKPOINT, complete, argument);
}

vine_manager_checkpoint_result_t vine_manager_data_service_checkpoint_input(struct vine_manager *manager, struct vine_file *file, void (*complete)(void *, struct vine_file *, int), void *argument)
{
	return admit_receive(manager, file, RECEIVE_URGENT, complete, argument);
}

vine_manager_checkpoint_result_t vine_manager_data_service_fetch(struct vine_manager *manager, struct vine_file *file, void (*complete)(void *, struct vine_file *, int), void *argument)
{
	return admit_receive(manager, file, RECEIVE_REQUIRED, complete, argument);
}

uint64_t vine_manager_data_service_receiving_inline(struct vine_manager *manager, struct vine_file *file)
{
	if (!manager || !manager->ds || !file || file->type != VINE_TEMP || file->vault_entry || file->size > VINE_DATA_INLINE_BYTES) {
		return 0;
	}
	struct transfer_job *job;
	for (job = hash_table_lookup(manager->ds->file_jobs, file->cached_name); job; job = job->next_file_job) {
		if (job->file == file && job_is_active_receive(job)) {
			return job->inline_counted ? job->order : 0;
		}
	}
	return 0;
}

/* Declare Manager-local data served through the vault, such as application inputs.
 * It is a VINE_FILE because its bytes already exist at the Manager and never need to be recomputed. Task outputs
 * remain VINE_TEMP even after a checkpoint places a copy in the vault.
 * The cache name is random so declaration never reads the file to compute a checksum. */
struct vine_file *vine_manager_data_service_declare_file(struct vine_manager *manager, const char *source_path)
{
	char *source = realpath(source_path, NULL);
	if (!source) {
		return NULL;
	}
	struct stat info;
	if (stat(source, &info) != 0 || !S_ISREG(info.st_mode)) {
		free(source);
		return NULL;
	}

	struct vine_file probe = {.type = VINE_FILE};
	char *cached_name = vine_random_name(&probe);
	struct vine_file *file = vine_file_create(source, cached_name, 0, info.st_size, VINE_FILE, 0, VINE_CACHE_LEVEL_WORKFLOW, 0);
	free(cached_name);
	if (!file) {
		free(source);
		return NULL;
	}
	file->mtime = info.st_mtime;
	file->mode = info.st_mode & 0777;
	char *path = string_format("%s/%s", manager->ds->vault_directory, file->cached_name);
	int result = symlink(source, path);
	free(path);
	free(source);
	if (result != 0) {
		vine_file_delete(file);
		return NULL;
	}
	file = vine_manager_declare_file(manager, file);
	vault_insert(manager->ds, file, 0, 0);
	return file;
}

static void remove_entry_path(struct vine_manager_data_service *ds, const char *path, int64_t bytes);

/* Install a stored file or directory as the vault entry of a temporary file, as a checkpoint received from a Worker
 * would be, but as a link to the stored path, like a declared file. */
int vine_manager_data_service_adopt(struct vine_manager *manager, struct vine_file *temp, const char *path)
{
	if (!manager || !manager->ds || !temp || !temp->cached_name || !path) {
		errno = EINVAL;
		return 0;
	}
	if (temp->type != VINE_TEMP) {
		errno = EINVAL;
		return 0;
	}
	/* A file with an entry, or with a receive that may publish one, keeps it. */
	if (temp->vault_entry || temp->vault_jobs) {
		errno = EEXIST;
		return 0;
	}
	char *source = realpath(path, NULL);
	if (!source) {
		return 0;
	}
	struct stat info;
	int64_t size = 0;
	int small = 0;
	if (stat(source, &info) != 0) {
		free(source);
		return 0;
	}
	if (S_ISREG(info.st_mode)) {
		size = info.st_size;
		small = size <= VINE_DATA_INLINE_BYTES;
	} else if (S_ISDIR(info.st_mode)) {
		int64_t count = 0;
		if (path_disk_size_info_get(source, &size, &count, NULL) != 0) {
			free(source);
			return 0;
		}
	} else {
		free(source);
		errno = EINVAL;
		return 0;
	}
	char *vault_path = string_format("%s/%s", manager->ds->vault_directory, temp->cached_name);
	int result = symlink(source, vault_path);
	int saved_errno = errno;
	free(source);
	if (result != 0) {
		free(vault_path);
		errno = saved_errno;
		return 0;
	}
	/* A small regular file goes to Workers inline and counts in the vault, as a checkpoint that came inline does. A
	 * larger entry is only a link, so it does not count, as a declared file does not. */
	struct vault_entry *entry = vault_insert(manager->ds, temp, small ? size : 0, small);
	if (!entry) {
		remove_entry_path(manager->ds, vault_path, 0);
		free(vault_path);
		errno = ENOMEM;
		return 0;
	}
	free(vault_path);
	if (small) {
		entry->mode = info.st_mode & 0777;
	}
	/* The file now exists, as if its producer had run, so its readers may run and it needs no recovery. */
	temp->state = VINE_FILE_STATE_CREATED;
	temp->size = size;
	temp->mode = info.st_mode & 0777;
	debug(D_VINE, "vault entry %s: adopted from %s, %" PRId64 " bytes", temp->cached_name, path, size);
	/* Tasks that waited for this file may now read it from the vault. */
	vine_schedule_wake_file(manager, temp->cached_name);
	return 1;
}

/* Delete the items of one removal queue, one after another, on one executor. */
static void delete_removed_entries(void *argument)
{
	struct removal_queue *queue = argument;
	struct vine_manager_data_service *ds = queue->owner;
	pthread_mutex_lock(&ds->lock);
	struct removal *item;
	while (!(queue->stops && ds->stopping) && (item = list_pop_head(queue->items))) {
		pthread_mutex_unlock(&ds->lock);
		unlink_recursive(item->path);
		pthread_mutex_lock(&ds->lock);
		queue->count--;
		queue->bytes -= item->bytes;
		free(item->path);
		free(item);
	}
	queue->running = 0;
	pthread_mutex_unlock(&ds->lock);
}

/* Delete a path, which the queue takes, on one executor after the paths queued before it, off the Manager thread. A path
 * that no executor takes is inside the vault or the run directory of a lower tier, which are deleted when the
 * service ends. The Manager thread only queues the path, and never touches the file system for it. */
static void queue_removal(struct removal_queue *queue, char *path, int64_t bytes)
{
	struct vine_manager_data_service *ds = queue->owner;
	struct removal *item = path ? malloc(sizeof(*item)) : NULL;
	if (!item) {
		free(path);
		return;
	}
	item->path = path;
	item->bytes = bytes;
	pthread_mutex_lock(&ds->lock);
	list_push_tail(queue->items, item);
	queue->count++;
	queue->bytes += bytes;
	int start = !queue->running;
	queue->running = 1;
	pthread_mutex_unlock(&ds->lock);
	if (start && !thread_pool_submit(ds->threads, delete_removed_entries, queue)) {
		pthread_mutex_lock(&ds->lock);
		queue->running = 0;
		pthread_mutex_unlock(&ds->lock);
	}
}

/* Remove the item at a vault path without waiting for its deletion. The item is renamed to a name that no cache name
 * takes, so the name is free for a new entry at once, and an executor deletes it. The Manager thread never unlinks an
 * item itself: unlink() of a file waits for the pages of the file that the kernel is writing to disk, which a file
 * received moments ago often has, and a directory may hold many entries. The rename changes only the directory. */
static void remove_entry_path(struct vine_manager_data_service *ds, const char *path, int64_t bytes)
{
	char *removed = string_format("%s.removed.%" PRIu64, path, ds->next_removal++);
	if (!removed) {
		return;
	}
	if (rename(path, removed) != 0) {
		if (errno != ENOENT) {
			debug(D_VINE, "could not remove vault entry %s: %s", path, strerror(errno));
		}
		free(removed);
		return;
	}
	queue_removal(&ds->tiers[0].removals, removed, bytes);
}

void vine_manager_data_service_vault_remove(struct vine_manager_data_service *ds, struct vine_file *file)
{
	if (!ds || !file || !file->cached_name) {
		return;
	}
	/* Every entry of the vault table is the vault_entry of its file, and the file counts its jobs, so a file with
	 * neither has nothing to remove and needs no lookup by name. Most removals are such: an output pruned again when
	 * it is undeclared after its release, and a task's buffer when it is undeclared. */
	if (!file->vault_entry && !file->vault_jobs) {
		return;
	}
	/* A cancelled receive can never publish: the executor checks the flag under the lock before connecting, before
	 * receiving, and before renaming its item into the vault. So no receive is joined: its executor deletes its
	 * partial item on its own, and an item renamed into the vault before the cancellation is removed below. The
	 * callback is dropped because the caller may release its context next. */
	int retrieving = 0;
	struct transfer_job *job;
	for (job = file->vault_jobs ? hash_table_lookup(ds->file_jobs, file->cached_name) : NULL; job; job = job->next_file_job) {
		if (job->file != file) {
			continue;
		}
		retrieving = 1;
		job->complete = NULL;
		job->removed = 1;
		cancel_receive(ds, job);
	}
	/* A receive may have published its file before the Manager thread indexed it, so remove the name either way. An
	 * entry held only in memory was never written, so it has no name to remove. A write of it to disk was found as a
	 * job above. Worker queues that still hold the data of a small entry on disk get it in memory first, one file of
	 * at most VINE_DATA_INLINE_BYTES, because they read the vault path only when the data reaches their head. */
	struct vault_entry *held = file->vault_entry ? hash_table_remove(ds->vault_table, file->cached_name) : NULL;
	if (held && held->on_disk && !link_writer_shared_load(held->on_disk)) {
		debug(D_NOTICE, "could not read vault entry %s for the sends that wait for it", file->cached_name);
	}
	if ((held && (!held->data || held->spill)) || retrieving) {
		/* The name in the vault directory is the data itself, or a link to it in a lower tier or to a declared file,
		 * which frees no bytes. */
		char *path = string_format("%s/%s", ds->vault_directory, file->cached_name);
		remove_entry_path(ds, path, held && !held->data && held->tier == 0 ? held->size : 0);
		free(path);
	}
	if (held) {
		struct vault_tier *tier = &ds->tiers[held->tier];
		memory_release(ds, held, NULL);
		if (held->displace) {
			/* The copy was cancelled above, and its job deletes whatever it wrote. */
			held->displace = NULL;
			tier->evicting -= held->size;
		}
		if (held->lower_path) {
			/* The data in a lower tier is deleted by the executor of that tier, after the entries queued before it, so
			 * the Manager thread and the deletions in other tiers never wait for the file system of this one. */
			queue_removal(&tier->removals, held->lower_path, held->size);
			held->lower_path = NULL;
			tier->entries--;
		}
		tier->used -= MIN(tier->used, held->size);
		int queued = held->queued;
		int index = held->tier;
		vault_entry_delete(held);
		if (queued) {
			tier->stale++;
			displaceable_compact(ds, index);
		}
	}
}

int vine_manager_data_service_compact(struct vine_manager_data_service *ds)
{
	if (!ds) {
		return 0;
	}
	/* Only the Manager thread uses this set. The itables and hash tables need no compaction: they free a removed
	 * entry at once and shrink themselves. */
	return set_compact(ds->jobs);
}

void vine_manager_data_service_lose_worker(struct vine_manager_data_service *ds, struct vine_worker_info *w)
{
	if (!ds || !w) {
		return;
	}
	/* Only the receives from this Worker are visited. Each leaves the index and forgets its source, and an active one
	 * is cancelled, which reports it failed in the next step. */
	struct transfer_job *job = itable_remove(ds->source_jobs, (uintptr_t)w);
	while (job) {
		struct transfer_job *next = job->next_source_job;
		job->next_source_job = job->prev_source_job = NULL;
		job->source = NULL;
		if (job_is_active_receive(job) || (job->store && !job->answered)) {
			debug(D_VINE, "checkpoint %s: cancelled because its source %s was removed", job->name, w->addrport);
			cancel_receive(ds, job);
		}
		job = next;
	}
}

void vine_manager_data_service_remove_worker(struct vine_manager_data_service *ds, struct vine_worker_info *w)
{
	if (!ds || !w) {
		return;
	}
	vine_manager_data_service_lose_worker(ds, w);
	/* Receives that waited for replies of this Worker were cancelled, so its requests hold only data. */
	struct list *requests = itable_remove(ds->inline_requests, (uintptr_t)w);
	if (requests) {
		list_clear(requests, (void *)inline_request_delete);
		list_delete(requests);
	}
}

/* Every declared file is one object per cache name, which the entry of its name refers to and points back from
 * vault_entry, so the queries below read the pointer instead of looking up the name. */
int vine_manager_data_service_vault_contains(struct vine_manager *manager, struct vine_file *file)
{
	return manager && manager->ds && file && file->vault_entry;
}

int vine_manager_data_service_vault_small_file(struct vine_manager *manager, struct vine_file *file)
{
	if (!manager || !manager->ds || !file) {
		return 0;
	}
	struct vault_entry *entry = file->vault_entry;
	return entry && entry->small;
}

struct link_writer_shared *vine_manager_data_service_vault_shared(struct vine_manager *manager, struct vine_file *file, int64_t *length, int *mode)
{
	if (!vine_manager_data_service_vault_small_file(manager, file)) {
		return NULL;
	}
	struct vault_entry *entry = file->vault_entry;
	if (!entry->data && !entry->on_disk) {
		char *path = string_format("%s/%s", manager->ds->vault_directory, file->cached_name);
		entry->on_disk = link_writer_shared_create_file(path, entry->size);
		free(path);
		if (!entry->on_disk) {
			return NULL;
		}
	}
	*length = entry->size;
	*mode = entry->mode;
	return entry->data ? entry->data : entry->on_disk;
}

const char *vine_manager_data_service_vault_data(struct vine_manager *manager, struct vine_file *file, int64_t *length, int *mode)
{
	if (!manager || !manager->ds || !file) {
		return NULL;
	}
	struct vault_entry *entry = file->vault_entry;
	const char *data = entry ? memory_bytes(entry) : NULL;
	if (data) {
		*length = entry->size;
		if (mode) {
			*mode = entry->mode;
		}
	}
	return data;
}

char *vine_manager_data_service_vault_path(struct vine_manager *manager, struct vine_file *file)
{
	if (!vine_manager_data_service_vault_contains(manager, file)) {
		return NULL;
	}
	struct vine_manager_data_service *ds = manager->ds;
	struct vault_entry *entry = file->vault_entry;
	char *path = string_format("%s/%s", ds->vault_directory, file->cached_name);
	const char *data = memory_bytes(entry);
	if (data) {
		/* The caller reads the path now, so the Manager thread writes this one small file itself, instead of waiting
		 * for an executor. A job writing the same bytes is cancelled, and renames them first or not at all. */
		int cancelled = 0;
		if (!write_vault_file(ds, path, data, entry->size, entry->mode, &cancelled)) {
			debug(D_NOTICE, "could not write vault entry %s: %s", path, strerror(errno));
			free(path);
			return NULL;
		}
		memory_release(ds, entry, path);
		debug(D_VINE, "vault entry %s: written to disk for a local path memory_used=%" PRId64, file->cached_name, ds->memory_used);
	}
	return path;
}

void vine_manager_data_service_vault_set_limit(struct vine_manager_data_service *ds, int64_t bytes)
{
	if (ds) {
		ds->tiers[0].limit = MAX(0, bytes);
	}
}

void vine_manager_data_service_vault_set_memory_limit(struct vine_manager_data_service *ds, int64_t bytes)
{
	if (ds) {
		ds->memory_limit = MAX(0, bytes);
		memory_spill(ds);
	}
}

int64_t vine_manager_data_service_vault_get_usage(struct vine_manager_data_service *ds)
{
	return ds ? ds->tiers[0].used + ds->tiers[0].reserved : 0;
}

int vine_manager_data_service_vault_add_tier(struct vine_manager_data_service *ds, const char *path, int64_t limit, int shared)
{
	if (!ds || !path || limit < 0 || (shared && ds->shared_tier)) {
		errno = EINVAL;
		return 0;
	}
	if (ds->tier_count >= VINE_DATA_TIERS_MAX) {
		errno = ENOSPC;
		return 0;
	}
	/* A tier that the Manager writes below an unlimited one would never be reached. The shared tier is outside that
	 * chain. */
	int last = ds->tier_count - 1;
	while (last > 0 && ds->tiers[last].shared) {
		last--;
	}
	if (!shared && last > 0 && ds->tiers[last].limit <= 0) {
		errno = EINVAL;
		return 0;
	}
	/* Links in the vault directory name the files, so the path must not depend on the working directory. */
	char *resolved = realpath(path, NULL);
	if (!resolved) {
		return 0;
	}
	char *run = string_format("%s/vine-vault-XXXXXX", resolved);
	free(resolved);
	if (!run || !mkdtemp(run)) {
		int saved_errno = run ? errno : ENOMEM;
		free(run);
		errno = saved_errno;
		return 0;
	}
	/* A shared file system may bound the writes into one directory, so files spread over subdirectories. */
	for (int i = 0; i < 256; i++) {
		char *subdirectory = string_format("%s/%02x", run, i);
		int made = subdirectory && mkdir(subdirectory, 0700) == 0;
		int saved_errno = subdirectory ? errno : ENOMEM;
		free(subdirectory);
		if (!made) {
			unlink_recursive(run);
			free(run);
			errno = saved_errno;
			return 0;
		}
	}
	struct vault_tier *tier = &ds->tiers[ds->tier_count];
	memset(tier, 0, sizeof(*tier));
	tier->displaceable = priority_queue_create(0);
	tier->removals.owner = ds;
	tier->removals.items = list_create();
	tier->removals.stops = 1;
	if (!tier->displaceable || !tier->removals.items) {
		priority_queue_delete(tier->displaceable);
		removal_queue_clear(&tier->removals);
		unlink_recursive(run);
		free(run);
		errno = ENOMEM;
		return 0;
	}
	tier->directory = run;
	tier->limit = limit;
	tier->shared = shared;
	if (shared) {
		ds->shared_tier = ds->tier_count;
	}
	debug(D_VINE, "vault: tier %d in %s, limit %" PRId64 " bytes%s", ds->tier_count, run, limit, shared ? ", written by Workers" : "");
	ds->tier_count++;
	return 1;
}

int vine_manager_data_service_vault_tiers(struct vine_manager_data_service *ds)
{
	return ds ? ds->tier_count : 0;
}

int vine_manager_data_service_vault_get_tier_stats(struct vine_manager_data_service *ds, int tier, struct vine_manager_data_service_tier_stats *stats)
{
	memset(stats, 0, sizeof(*stats));
	if (!ds || tier < 0 || tier >= ds->tier_count) {
		return 0;
	}
	struct vault_tier *t = &ds->tiers[tier];
	stats->limit = t->limit;
	stats->bytes = t->used;
	stats->reserved = t->reserved;
	stats->evicting = t->evicting;
	stats->state = t->disabled ? -1 : 1;
	if (tier == 0) {
		stats->entries = hash_table_size(ds->vault_table);
		for (int k = 1; k < ds->tier_count; k++) {
			stats->entries -= ds->tiers[k].entries;
		}
		stats->memory_bytes = ds->memory_used;
		stats->memory_entries = ds->memory_entries;
	} else {
		stats->entries = t->entries;
	}
	stats->displacing = t->displacing;
	stats->displaced_entries = t->displaced_entries;
	stats->displaced_bytes = t->displaced_bytes;
	stats->displacements_failed = t->displacements_failed;
	pthread_mutex_lock(&ds->lock);
	stats->removal_entries = t->removals.count;
	stats->removal_bytes = t->removals.bytes;
	stats->shared = t->shared;
	stats->stored_bytes = t->stored_bytes;
	stats->store_seconds = t->store_time / 1000000.0;
	stats->store_rate = t->store_time ? t->stored_bytes / (t->store_time / 1000000.0) : 0;
	pthread_mutex_unlock(&ds->lock);
	return 1;
}
