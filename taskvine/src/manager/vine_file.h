/*
Copyright (C) 2022- The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

#ifndef VINE_FILE_H
#define VINE_FILE_H

/*
This module defines the internal structure and details of a single file.
Here, a "file" can come from many different sources: a local file,
a remote url, a command to run on the worker, etc, and is then eventually
mapped into a tasks' working directory via a vine_mount.
As a result, it has several kinds of names:

- f->source indicates the name of the source file, url, or command that provides the data.
- f->cached_name indicates the name of the file as it is stored in the worker's cache.

This module is private to the manager and should not be invoked by the end user.
*/

#include "taskvine.h"
#include "timestamp.h"

#include <sys/types.h>

typedef enum {
  VINE_FILE_STATE_PENDING, /**< This file has not yet been created by a task. */
  VINE_FILE_STATE_CREATED   /**< This file has been created at some point.  (although it might have been lost!) */
} vine_file_state_t;

struct vine_file {
	vine_file_type_t  type;  // Type of data source: VINE_FILE, VINE_BUFFER, VINE_URL, etc.
	vine_file_flags_t flags; // Whether or not to transfer this file between workers.
	vine_file_state_t state; // Whether the file is PENDING or has been CREATED
	vine_cache_level_t cache_level; // How aggressively this file should be cached.
	char *source;       // Name of source file, url, buffer.
	char *cached_name;  // Name of file in the worker's cache directory.
	size_t size;        // Length of source data, if known.
	time_t mtime;       // Modification time of source data, if known.
	mode_t mode;        // Manual override for Unix mode bits sent to worker.  Zero if unset.
	char *data;         // Raw data for an input or output buffer.
	struct vine_task *mini_task; // Mini task used to generate the desired output file.
	struct vine_task *recovery_task; // For temp files, a copy of the task that created it.
	int original_producer_task_id;   // For temp files, the task ID of the original task that produces this file.
	int active_writers; // For temp files, the number of tasks (recovery tasks included) that write it and are submitted but not done.
	struct vine_worker_info *source_worker; // if this is a substitute file, attach the worker serving it. 
	int change_message_shown; // True if error message already shown.
	int manager_sends;	  // Copies of this file that the manager is sending itself, counted only for a file whose sends it limits (see vine_manager_limits_sends()).
	int origin_failures; // For a url or mini task, the times a worker failed to fetch it from its origin, not a peer.
	char *origin_error;  // For a url or mini task, the error message of its latest origin failure, or null.
	int refcount;       // Number of references from a task object, delete when zero.

	/* Scheduler state of a file that keeps ready tasks from every worker (see vine_schedule.h). blocked_serial advances
	 * on every event that may change whether the file blocks them. blocked_registered is one more than the serial at
	 * which the file was registered with those events, or zero. The memo holds the file's own check, valid for one
	 * dispatch pass and serial: whether it is held without a transfer source, and whether no holder has room. */
	uint64_t blocked_serial;
	uint64_t blocked_registered;
	uint64_t blocked_memo_pass;
	uint64_t blocked_memo_serial;
	int blocked_memo_held;
	int blocked_memo_alone;

	/* The data service's index entry of this file's copy in the vault, or NULL when the vault holds none. The data
	 * service sets and clears it with the entry, so the scheduler and dispatch learn whether a declared file is in the
	 * vault without a lookup by cache name, which they otherwise make for every input of every task they consider. */
	void *vault_entry;

	/* The number of data service jobs of this file: checkpoint receives, including cancelled ones whose executors have
	 * not returned, and writes of its vault entry to disk. The data service counts them as it indexes them by cache
	 * name, so a vault removal of a file with no entry and no job, such as the second pruning of an output when it is
	 * undeclared, costs no lookup by name. */
	int vault_jobs;

	/* When a checkpoint of this file over a connection first found the host of every Worker
	 * that holds it sending files, or zero. The checkpoint then waits for those transfers only, not for ones that start
	 * later, so readers of other files never hold it back for good (see find_checkpoint_source()). */
	timestamp_t checkpoint_deferred;

	/* Set once a Worker answered that the file cannot be stored in the shared vault tier because it is a directory, so
	 * its checkpoint is received by the Manager instead. */
	int vault_store_refused;
};

struct vine_file * vine_file_create( const char *source, const char *cached_name, const char *data, size_t size, vine_file_type_t type, struct vine_task *mini_task, vine_cache_level_t cache_level, vine_file_flags_t flags);

struct vine_file * vine_file_substitute_url( struct vine_file *f, const char *source, struct vine_worker_info *w );

struct vine_file *vine_file_addref( struct vine_file *f );

/* Decreases reference count of file, and frees if zero. */
int vine_file_delete( struct vine_file *f );

int vine_file_has_changed( struct vine_file *f );

char * vine_file_make_file_url( const char * source);

struct vine_file *vine_file_local( const char *source, vine_cache_level_t cache, vine_file_flags_t flags );
struct vine_file *vine_file_url( const char *source, vine_cache_level_t cache, vine_file_flags_t flags );
struct vine_file *vine_file_temp();
struct vine_file *vine_file_temp_no_peers( const char *staging_dir );
struct vine_file *vine_file_buffer( const char *buffer, size_t size, vine_cache_level_t cache, vine_file_flags_t flags );
struct vine_file *vine_file_mini_task( struct vine_task *t, const char *name, vine_cache_level_t cache, vine_file_flags_t flags );
struct vine_file *vine_file_untar( struct vine_file *f, vine_cache_level_t cache, vine_file_flags_t flags );
struct vine_file *vine_file_poncho( struct vine_file *f, vine_cache_level_t cache, vine_file_flags_t flags );
struct vine_file *vine_file_starch( struct vine_file *f, vine_cache_level_t cache, vine_file_flags_t flags );
struct vine_file *vine_file_xrootd( const char *source, struct vine_file *proxy, struct vine_file *env, vine_cache_level_t cache, vine_file_flags_t flags );
struct vine_file *vine_file_chirp( const char *server, const char *source, struct vine_file *ticket, struct vine_file *env, vine_cache_level_t cache, vine_file_flags_t flags );

#endif
