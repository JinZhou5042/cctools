/*
Copyright (C) 2026- The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

#include "vine_graph_store.h"

#include "mkdir_recursive.h"
#include "stringtools.h"
#include "unlink_recursive.h"
#include "xxmalloc.h"

#include <dirent.h>
#include <errno.h>
#include <inttypes.h>
#include <limits.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

struct vine_graph_store {
	char *path;
	char host[256];
	uint64_t count; /* Writes so far, which threads count atomically. */
};

/* Delete the writes that dead processes of this host left. */

static void remove_leftovers(struct vine_graph_store *s)
{
	char *directory = string_format("%s/tmp", s->path);
	DIR *entries = opendir(directory);
	size_t length = strlen(s->host);
	struct dirent *d;
	while (entries && (d = readdir(entries))) {
		int pid, end = 0;
		if (strncmp(d->d_name, s->host, length) || sscanf(d->d_name + length, "-%d-%*[0-9]%n", &pid, &end) != 1 || !end || d->d_name[length + end]) {
			continue;
		}
		if (pid > 0 && kill(pid, 0) != 0 && errno == ESRCH) {
			char *path = string_format("%s/%s", directory, d->d_name);
			unlink_recursive(path);
			free(path);
		}
	}
	if (entries) {
		closedir(entries);
	}
	free(directory);
}

struct vine_graph_store *vine_graph_store_open(const char *path, int *error)
{
	char *directory = string_format("%s/tmp", path);
	struct vine_graph_store *s = NULL;
	char *full = mkdir_recursive(directory, 0777) == 0 || errno == EEXIST ? realpath(path, NULL) : NULL;
	if (full) {
		s = xxcalloc(1, sizeof(*s));
		s->path = full;
		gethostname(s->host, sizeof(s->host) - 1);
		remove_leftovers(s);
	} else {
		*error = errno;
	}
	free(directory);
	return s;
}

void vine_graph_store_close(struct vine_graph_store *s)
{
	if (s) {
		free(s->path);
		free(s);
	}
}

const char *vine_graph_store_path(const struct vine_graph_store *s)
{
	return s->path;
}

char *vine_graph_store_entry(const struct vine_graph_store *s, const char *key)
{
	return string_format("%s/%.2s/%s", s->path, key, key);
}

char *vine_graph_store_name(int output, int parts, const char *name)
{
	return output > 0 && output <= parts ? xxstrdup(name) : string_format("%d", output > parts ? output - parts : 0);
}

/* Write one output. The file gets the permissions of a new file, which the mode of the directory tells, since the copies
 * of the vault are private. */

static int write_output(const struct vine_graph_data *data, const char *path, mode_t directory)
{
	struct vine_graph_data copied = *data;
	struct stat info;
	copied.lasting = 1;
	int error = vine_graph_data_save(&copied, path);
	if (!error && stat(path, &info) == 0 && S_ISREG(info.st_mode)) {
		error = chmod(path, directory & (info.st_mode & 0100 ? 0777 : 0666)) < 0 ? errno : 0;
	}
	return error;
}

/* Make a directory of our own in tmp. One of this name may be left by a dead process that had our number. Return zero or
 * an error number. */

static int make_temporary(struct vine_graph_store *s, char **path)
{
	int error;
	*path = NULL;
	do {
		free(*path);
		*path = string_format("%s/tmp/%s-%d-%" PRIu64, s->path, s->host, (int)getpid(), __atomic_add_fetch(&s->count, 1, __ATOMIC_RELAXED));
		error = mkdir_recursive_parents(*path, 0777) < 0 && errno != EEXIST ? errno : 0;
		if (!error && mkdir(*path, 0777) < 0) {
			error = errno;
		}
	} while (error == EEXIST);
	return error;
}

/* Return non-zero when an entry lacks an output, which makes it of no use to anybody. A part of one may be missing. */

static int is_damaged(const char *entry, const struct vine_graph_entry_file *files, int count)
{
	int damaged = 0;
	for (int i = 0; !damaged && i < count; i++) {
		char *path = string_format("%s/%s", entry, files[i].name);
		damaged = !files[i].part && access(path, F_OK) < 0 && errno == ENOENT;
		free(path);
	}
	return damaged;
}

int vine_graph_store_write(struct vine_graph_store *s, const char *key, const struct vine_graph_entry_file *files, int count)
{
	char *temporary;
	int error = make_temporary(s, &temporary);
	char *entry = vine_graph_store_entry(s, key);
	struct stat info;
	if (!error && stat(temporary, &info) < 0) {
		error = errno;
	}
	for (int i = 0; !error && i < count; i++) {
		char *path = string_format("%s/%s", temporary, files[i].name);
		error = write_output(&files[i].data, path, info.st_mode);
		free(path);
	}
	if (!error && mkdir_recursive_parents(entry, 0777) < 0 && errno != EEXIST) {
		error = errno;
	}
	if (!error && rename(temporary, entry) < 0) {
		error = errno == ENOTEMPTY ? EEXIST : errno;
	}
	if (error == EEXIST && is_damaged(entry, files, count)) {
		/* Renaming keeps every other program from seeing an entry in part. */
		char *damaged;
		if (!make_temporary(s, &damaged)) {
			error = rename(entry, damaged) < 0 || rename(temporary, entry) < 0 ? EEXIST : 0;
			unlink_recursive(damaged);
		}
		free(damaged);
	}
	if (error) {
		unlink_recursive(temporary);
	}
	free(entry);
	free(temporary);
	return error;
}
