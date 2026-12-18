/*
Copyright (C) 2026- The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

#include "vine_graph_journal.h"

#include "debug.h"
#include "full_io.h"
#include "hash_table.h"
#include "md5.h"
#include "stringtools.h"
#include "xxmalloc.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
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

/* Take the lock, which ends with the process. Return NULL, or the reason why it is not possible. */

static char *lock_directory(struct vine_graph_journal *j)
{
	char *path = string_format("%s/lock", j->directory);
	struct dirent **names = NULL;
	char owner[320] = "";

	j->lock = open(path, O_RDWR | O_CLOEXEC);
	if (j->lock < 0) {
		/* Files are deleted here, so never take a directory that holds something else. */
		int count = scandir(j->directory, &names, NULL, NULL);
		for (int i = 0; i < count; i++) {
			free(names[i]);
		}
		free(names);
		if (count == 2) {
			j->lock = open(path, O_RDWR | O_CREAT | O_CLOEXEC, 0600);
		}
	}
	free(path);
	if (j->lock < 0) {
		return xxstrdup("it must be empty or come from an earlier run, and be writable");
	}

	struct flock whole = {.l_type = F_WRLCK, .l_whence = SEEK_SET};
	if (fcntl(j->lock, F_SETLK, &whole) < 0) {
		full_pread(j->lock, owner, sizeof(owner) - 1, 0);
		return string_format("another Executor uses it (%s)", owner);
	}
	gethostname(owner, 255);
	string_nformat(owner + strlen(owner), 64, " process %d", (int)getpid());
	ftruncate(j->lock, 0);
	full_pwrite(j->lock, owner, strlen(owner), 0);
	return NULL;
}

/* Read the keys. A line that the manager could not finish is dropped. */

static void read_keys(struct vine_graph_journal *j)
{
	char line[LINE_LENGTH];
	off_t length = 0;

	while (full_read(j->fd, line, LINE_LENGTH) == LINE_LENGTH) {
		line[VINE_GRAPH_KEY_LENGTH] = 0;
		if (!hash_table_lookup(j->keys, line)) {
			hash_table_insert(j->keys, line, j);
		}
		length += LINE_LENGTH;
	}
	ftruncate(j->fd, length);
	lseek(j->fd, length, SEEK_SET);
}

/* Return true if the vault made a file with this name. That is <key>.<output>.<number>.<size>, whose length is given, or a
 * number for an output of a node without a key, both with .part while they are received. */

static int is_ours(const char *name, int length)
{
	const char *rest = name + (length ? length : (int)strspn(name, "0123456789"));
	return rest > name && (!*rest || !strcmp(rest, ".part"));
}

/* Find the outputs of the nodes in the journal, and delete every other file that was made here. */

static void read_outputs(struct vine_graph_journal *j)
{
	DIR *dir = opendir(j->directory);
	struct dirent *d;
	uint64_t last = 0;
	int64_t bytes = 0;

	while (dir && (d = readdir(dir))) {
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
	if (dir) {
		closedir(dir);
	}
	if (!j->forget) {
		vine_graph_vault_continue(j->vault, last + 1, bytes);
	}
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

	*problem = lock_directory(j);
	if (!*problem) {
		j->fd = open(j->path, O_RDWR | O_CREAT | O_CLOEXEC, 0600);
		if (j->fd < 0) {
			*problem = string_format("its journal cannot be opened: %s", strerror(errno));
		}
	}
	if (*problem) {
		vine_graph_journal_close(j);
		return NULL;
	}
	read_keys(j);
	read_outputs(j);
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

static int compare_names(const struct dirent **a, const struct dirent **b)
{
	return strcmp((*a)->d_name, (*b)->d_name);
}

/* Add what changes with a file to a digest: its size and time of change, where it links to, and the files of a
 * directory. A link to a directory is not followed, since it may lead back. */

static void stamp_tree(md5_context_t *context, const char *path, const char *name, int top)
{
	struct stat info;
	char link[PATH_MAX];
	if (lstat(path, &info) != 0) {
		return;
	}
	int linked = S_ISLNK(info.st_mode);
	if (linked && !top) {
		ssize_t length = readlink(path, link, sizeof(link));
		md5_update(context, link, length > 0 ? length : 0);
	}
	if (linked && stat(path, &info) != 0) {
		return;
	}
	int directory = S_ISDIR(info.st_mode);
	char *text = string_format("%s %" PRId64 " %" PRId64 ".%09ld", directory ? "directory" : "file", directory ? 0 : (int64_t)info.st_size, directory ? 0 : (int64_t)info.st_mtim.tv_sec, directory ? 0 : info.st_mtim.tv_nsec);
	md5_update(context, name, strlen(name) + 1);
	md5_update(context, text, strlen(text) + 1);
	free(text);
	if (!directory || (linked && !top)) {
		return;
	}
	struct dirent **entries = NULL;
	int count = scandir(path, &entries, NULL, compare_names);
	for (int i = 0; i < count; i++) {
		if (strcmp(entries[i]->d_name, ".") && strcmp(entries[i]->d_name, "..")) {
			char *entry = string_format("%s/%s", path, entries[i]->d_name);
			stamp_tree(context, entry, entries[i]->d_name, 0);
			free(entry);
		}
		free(entries[i]);
	}
	free(entries);
	md5_update(context, "", 1);
}

char *vine_graph_journal_stamp(const char *path)
{
	unsigned char digest[MD5_DIGEST_LENGTH];
	md5_context_t context;
	md5_init(&context);
	stamp_tree(&context, path, path, 1);
	md5_final(digest, &context);
	return xxstrdup(md5_to_string(digest));
}
