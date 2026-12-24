/*
Copyright (C) 2026- The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

#include "vine_graph_journal.h"

#include "debug.h"
#include "full_io.h"
#include "hash_table.h"
#include "stringtools.h"
#include "xxmalloc.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

/* A line of the journal is a key and a newline. */
#define LINE_LENGTH (VINE_GRAPH_KEY_LENGTH + 1)

/* An output that an earlier run left. */
struct output {
	uint64_t number; /* The output with the highest number is the latest. */
	int64_t size;
	char path[];
};

struct vine_graph_journal {
	struct vine_graph_journal *next;
	dev_t device; /* With inode it tells the directory from every other one. */
	ino_t inode;
	struct vine_graph_vault *vault;
	char *directory;
	char *path;
	int lock;
	int fd;
	int forget;
	int error; /* Why a line could not be written, or zero, which the thread of the vault sets atomically. */
	int noticed;
	struct hash_table *keys;
	struct hash_table *outputs; /* <key>.<output> -> output. */
};

/* The journals that this process has open, since the lock of a file only keeps other processes out. */
static struct vine_graph_journal *open_journals;
static pthread_mutex_t open_journals_lock = PTHREAD_MUTEX_INITIALIZER;

/* Enter a journal in the list. Return zero if its directory cannot be looked at or is there already. */

static int list_journal(struct vine_graph_journal *j)
{
	struct stat info;
	if (stat(j->directory, &info) < 0) {
		return 0;
	}
	j->device = info.st_dev;
	j->inode = info.st_ino;

	pthread_mutex_lock(&open_journals_lock);
	struct vine_graph_journal *other = open_journals;
	while (other && (other->device != j->device || other->inode != j->inode)) {
		other = other->next;
	}
	if (!other) {
		j->next = open_journals;
		open_journals = j;
	}
	pthread_mutex_unlock(&open_journals_lock);
	return !other;
}

static void unlist_journal(struct vine_graph_journal *j)
{
	pthread_mutex_lock(&open_journals_lock);
	struct vine_graph_journal **link = &open_journals;
	while (*link && *link != j) {
		link = &(*link)->next;
	}
	if (*link) {
		*link = j->next;
	}
	pthread_mutex_unlock(&open_journals_lock);
}

/* Return how many names a directory has, with the two that each has, or -1. */

static int count_names(const char *directory)
{
	struct dirent **names = NULL;
	int count = scandir(directory, &names, NULL, NULL);
	for (int i = 0; i < count; i++) {
		free(names[i]);
	}
	free(names);
	return count;
}

/* Take the lock, which ends with the process. Return NULL, or the reason why it is not possible. */

static char *lock_directory(struct vine_graph_journal *j)
{
	static const char *const foreign = "it must be empty or come from an earlier run, and be writable";
	char owner[320] = "";

	if (!list_journal(j)) {
		return xxstrdup("another Executor of this process uses it, or it cannot be read");
	}
	char *path = string_format("%s/lock", j->directory);
	j->lock = open(path, O_RDWR | O_CLOEXEC);
	/* Files are deleted here, so never take a directory that holds something else. */
	if (j->lock < 0 && count_names(j->directory) == 2) {
		j->lock = open(path, O_RDWR | O_CREAT | O_CLOEXEC, 0600);
	}
	free(path);
	if (j->lock < 0) {
		return xxstrdup(foreign);
	}

	struct flock whole = {.l_type = F_WRLCK, .l_whence = SEEK_SET};
	if (fcntl(j->lock, F_SETLK, &whole) < 0) {
		full_pread(j->lock, owner, sizeof(owner) - 1, 0);
		return string_format("another Executor uses it (%s)", owner);
	}
	/* Another program may have a file of this name. Ours names a process, unless that ended before it made anything else. */
	int ours = full_pread(j->lock, owner, sizeof(owner) - 1, 0) > 0 && strstr(owner, " process ");
	if (!ours && count_names(j->directory) != 3) {
		return xxstrdup(foreign);
	}
	memset(owner, 0, sizeof(owner));
	gethostname(owner, 255);
	string_nformat(owner + strlen(owner), 64, " process %d", (int)getpid());
	/* The file is never empty in between, since the next run would then refuse the directory. */
	int length = strlen(owner);
	if (full_pwrite(j->lock, owner, length, 0) != length || ftruncate(j->lock, length) < 0) {
		return xxstrdup(foreign);
	}
	return NULL;
}

/* Read the keys. A line that the manager could not finish is dropped. Return zero, or an error number, and then the
 * journal stays as it is. */

static int read_keys(struct vine_graph_journal *j)
{
	char line[LINE_LENGTH];
	off_t length = 0;
	struct stat info;

	while (full_read(j->fd, line, LINE_LENGTH) == LINE_LENGTH) {
		line[VINE_GRAPH_KEY_LENGTH] = 0;
		if (!hash_table_lookup(j->keys, line)) {
			hash_table_insert(j->keys, line, j);
		}
		length += LINE_LENGTH;
	}
	if (fstat(j->fd, &info) < 0) {
		return errno;
	}
	/* Only a read that failed leaves a whole line. */
	if (info.st_size - length >= LINE_LENGTH) {
		return EIO;
	}
	ftruncate(j->fd, length);
	lseek(j->fd, length, SEEK_SET);
	return 0;
}

/* Return true if the vault made a file with this name. That is <key>.<output>.<number>.<size>, whose length is given, or a
 * number for an output of a node without a key, both with .part while they are received. */

static int is_ours(const char *name, int length)
{
	const char *rest = name + (length ? length : (int)strspn(name, "0123456789"));
	return rest > name && (!*rest || !strcmp(rest, ".part"));
}

/* Find the outputs of the nodes in the journal, and delete every other file that was made here. Return zero, or an error
 * number if the directory cannot be listed to its end. */

static int read_outputs(struct vine_graph_journal *j)
{
	DIR *dir = opendir(j->directory);
	struct dirent *d;
	uint64_t last = 0;
	int64_t bytes = 0;

	if (!dir) {
		return errno;
	}
	while (errno = 0, (d = readdir(dir))) {
		char key[LINE_LENGTH], index[16];
		uint64_t number = 0;
		int64_t size = 0;
		int length = 0;
		struct stat info;
		if (d->d_name[0] == '.') {
			continue;
		}
		char *path = string_format("%s/%s", j->directory, d->d_name);
		int fields = sscanf(d->d_name, "%32[0-9a-f].%15[0-9].%" SCNu64 ".%" SCNd64 "%n", key, index, &number, &size, &length);
		last = number > last ? number : last;
		if (fields == 4 && !d->d_name[length] && !j->forget && hash_table_lookup(j->keys, key) && stat(path, &info) == 0 && info.st_size == size) {
			char *name = string_format("%s.%s", key, index);
			struct output *other = hash_table_lookup(j->outputs, name);
			if (!other || other->number < number) {
				struct output *o = xxmalloc(sizeof(*o) + strlen(path) + 1);
				o->number = number;
				o->size = size;
				strcpy(o->path, path);
				bytes += size;
				if (other) {
					hash_table_remove(j->outputs, name);
					unlink(other->path);
					bytes -= other->size;
					free(other);
				}
				hash_table_insert(j->outputs, name, o);
			} else {
				unlink(path);
			}
			free(name);
		} else if (is_ours(d->d_name, length)) {
			unlink(path);
		}
		free(path);
	}
	int error = errno;
	closedir(dir);
	if (!error && !j->forget) {
		vine_graph_vault_continue(j->vault, last + 1, bytes);
	}
	return error;
}

struct vine_graph_journal *vine_graph_journal_open(struct vine_graph_vault *v, const char *directory, char **problem)
{
	struct vine_graph_journal *j = xxcalloc(1, sizeof(*j));
	j->vault = v;
	j->directory = xxstrdup(directory);
	j->path = string_format("%s/journal", directory);
	j->keys = hash_table_create(0, 0);
	j->outputs = hash_table_create(0, 0);
	j->fd = -1;
	j->lock = -1;

	*problem = lock_directory(j);
	if (!*problem) {
		j->fd = open(j->path, O_RDWR | O_CREAT | O_CLOEXEC, 0600);
		if (j->fd < 0) {
			*problem = string_format("its journal cannot be opened: %s", strerror(errno));
		}
	}
	if (!*problem) {
		int error = read_keys(j);
		if (!error) {
			error = read_outputs(j);
		}
		if (error) {
			*problem = string_format("it cannot be read: %s", strerror(error));
		}
	}
	if (*problem) {
		vine_graph_journal_close(j);
		return NULL;
	}
	return j;
}

void vine_graph_journal_forget(struct vine_graph_journal *j)
{
	/* Without the journal a later run ignores the files, however many are deleted until then. */
	j->forget = 1;
	unlink(j->path);
}

void vine_graph_journal_close(struct vine_graph_journal *j)
{
	if (j->forget) {
		hash_table_clear(j->outputs, free);
		read_outputs(j);
	}
	if (j->fd >= 0) {
		close(j->fd);
	}
	if (j->lock >= 0) {
		close(j->lock);
	}
	unlist_journal(j);
	hash_table_delete(j->keys);
	hash_table_clear(j->outputs, free);
	hash_table_delete(j->outputs);
	free(j->directory);
	free(j->path);
	free(j);
}

/* Write a line, in the thread of the vault. A part of a line would spoil those after it, so it is taken back. */

static void write_line(void *journal, void *line)
{
	struct vine_graph_journal *j = journal;
	off_t length = lseek(j->fd, 0, SEEK_CUR);
	errno = 0;
	if (full_write(j->fd, line, LINE_LENGTH) != LINE_LENGTH) {
		__atomic_store_n(&j->error, errno ? errno : EIO, __ATOMIC_RELAXED);
		ftruncate(j->fd, length);
		lseek(j->fd, length, SEEK_SET);
	}
	free(line);
}

void vine_graph_journal_add(struct vine_graph_journal *j, const char *key)
{
	int error = __atomic_load_n(&j->error, __ATOMIC_RELAXED);
	if (error && !j->noticed) {
		j->noticed = 1;
		debug(D_NOTICE | D_VINE, "could not write to %s, so a later run may compute more again: %s", j->path, strerror(error));
	}
	vine_graph_vault_run(j->vault, write_line, j, string_format("%.*s\n", VINE_GRAPH_KEY_LENGTH, key));
}

int vine_graph_journal_contains(struct vine_graph_journal *j, const char *key)
{
	return hash_table_lookup(j->keys, key) != NULL;
}

char *vine_graph_journal_take(struct vine_graph_journal *j, const char *name, int64_t *size)
{
	struct output *o = hash_table_remove(j->outputs, name);
	if (!o) {
		return NULL;
	}
	char *path = xxstrdup(o->path);
	*size = o->size;
	free(o);
	return path;
}

int vine_graph_journal_size(struct vine_graph_journal *j)
{
	return hash_table_size(j->keys);
}
