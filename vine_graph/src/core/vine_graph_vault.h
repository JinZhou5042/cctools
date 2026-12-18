/*
Copyright (C) 2026- The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

/*
The vault keeps copies of temporary files beside the manager, so that a file outlives the workers that hold it.
It knows TaskVine only through taskvine.h. Files of at most 64 KiB come over the connections of the workers and stay in
memory. For larger files the vault is a small http server with one directory. Workers PUT each file to a secret url of
its own, and tasks GET it from there. The vault lives as long as its manager and never deletes a file to make room.

All functions belong to the thread that calls vine_wait(). Threads of the vault only move bytes.
*/

#ifndef VINE_GRAPH_VAULT_H
#define VINE_GRAPH_VAULT_H

#include "taskvine.h"
#include "vine_graph_executor.h"

#include <stdint.h>

struct vine_graph_vault;

/* Files up to this size come over the connections of the workers, the most that vine_fetch_file_async() takes. */
#define VINE_GRAPH_VAULT_SMALL_FILE 65536

/* The answer to a request for a copy. Only VINE_GRAPH_VAULT_ADMITTED is followed by a result. */
typedef enum {
	VINE_GRAPH_VAULT_ADMITTED,  /* The copy is on its way. */
	VINE_GRAPH_VAULT_PRESENT,   /* The vault has the file already, or an earlier request for it did not end yet. */
	VINE_GRAPH_VAULT_BUSY,	    /* Too many copies are on their way. */
	VINE_GRAPH_VAULT_NO_SOURCE, /* No worker can send the file now. */
	VINE_GRAPH_VAULT_FULL,	    /* The limit leaves no room for the file. */
} vine_graph_vault_answer_t;

/* What became of an admitted request. */
typedef enum {
	VINE_GRAPH_VAULT_STORED,
	VINE_GRAPH_VAULT_FAILED,     /* Try again later. */
	VINE_GRAPH_VAULT_UNSENDABLE, /* Workers cannot send the file, for example because it is a directory. */
} vine_graph_vault_result_t;

/* Create a vault in an existing directory, on a free port from low to high, or of the default range if they are zero. If
 * that range has no free port, the vault takes any, and says so. Return NULL if it cannot be created. */
struct vine_graph_vault *vine_graph_vault_create(struct vine_manager *m, const char *directory, int low_port, int high_port);

/* End all transfers without results, and delete all copies. Call it before vine_delete(). */
void vine_graph_vault_delete(struct vine_graph_vault *v);

/* Bound the bytes of all copies, and of those in memory. Zero means no bound, and no memory, respectively. */
void vine_graph_vault_set_limits(struct vine_graph_vault *v, int64_t bytes, int64_t memory_bytes);

/* Ask for a copy of a created temporary file. A required file is taken beyond the limits. A name begins the name of the
 * file on disk, which ends with a number and the size, and may be NULL. */
vine_graph_vault_answer_t vine_graph_vault_request(struct vine_graph_vault *v, struct vine_file *f, int required, const char *name);

/* Return a file whose request ended, and its result, or NULL if there is none now. Each request that was admitted ends
 * here exactly once, unless the file is removed before. Call this until it returns NULL after each vine_wait(). */
struct vine_file *vine_graph_vault_next(struct vine_graph_vault *v, vine_graph_vault_result_t *result);

/* Use a local file as the copy of a temporary file that no task writes. The vault never deletes it. Return true on success. */
int vine_graph_vault_adopt(struct vine_graph_vault *v, struct vine_file *f, const char *path);

/* These five serve the journal of a run, see vine_graph_journal.h. The vault leaves the named files when it is deleted,
 * numbers new files from first on, and counts bytes of files that are there already. */
void vine_graph_vault_continue(struct vine_graph_vault *v, uint64_t first, int64_t bytes);

/* Do as vine_graph_vault_adopt() with one of those files, which belongs to the vault from then on. */
int vine_graph_vault_take(struct vine_graph_vault *v, struct vine_file *f, const char *path);

/* Write a copy that is in memory to a named file with these mode bits too, which is deleted with the copy. */
void vine_graph_vault_save(struct vine_graph_vault *v, struct vine_file *f, const char *name, int mode);

/* Leave the file of a copy on disk when the copy is removed. */
void vine_graph_vault_leave(struct vine_graph_vault *v, struct vine_file *f);

/* Run a function in the thread that deletes files, after all that was passed to it before, deletions included. */
void vine_graph_vault_run(struct vine_graph_vault *v, void (*function)(void *, void *), void *first, void *second);

/* Return true if the vault has a complete copy. Only the manager knows whether tasks can read it: it forgets a url that
 * fails three times in a row, and vine_temp_exists_somewhere() is false once no worker has the file either. Then the
 * task that wrote the file runs again, and the copy is removed. */
int vine_graph_vault_contains(struct vine_graph_vault *v, struct vine_file *f);

/* Return the path of a copy on disk, or NULL. vine_file_contents() gives a copy in memory. */
const char *vine_graph_vault_path(struct vine_graph_vault *v, struct vine_file *f);

/* Return true if that path stays when the vault is deleted, so whoever changes the file would change what others read. */
int vine_graph_vault_lasts(struct vine_graph_vault *v, struct vine_file *f);

/* Drop the copy of a file, or the request for it. Call this before the file is pruned, reset, or undeclared. */
void vine_graph_vault_remove(struct vine_graph_vault *v, struct vine_file *f);

struct vine_graph_vault_stats vine_graph_vault_get_stats(struct vine_graph_vault *v);
int vine_graph_vault_port(struct vine_graph_vault *v);

#endif
