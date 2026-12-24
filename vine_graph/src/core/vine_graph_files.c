/*
Copyright (C) 2026- The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

/* What every frontend needs for files and commands and that needs no executor: the names of the files a node reads, the
 * command line that reports what a user's command did, and a file of the caller's choice for an output. */

#include "vine_graph_internal.h"

#include "buffer.h"
#include "copy_stream.h"
#include "hash_table.h"
#include "mkdir_recursive.h"
#include "stringtools.h"
#include "unlink_recursive.h"
#include "xxmalloc.h"

#include <ctype.h>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

/* Return whether a path starts with a scheme, as in https://. */
int vine_graph_path_is_url(const char *path)
{
	size_t length = 0;
	while (isalnum((unsigned char)path[length]) || (length > 0 && strchr("+-.", path[length]) && path[length])) {
		length++;
	}
	return length > 0 && !strncmp(path + length, "://", 3);
}

/* Return the owned last part of a path, or of a URL without its query, which is empty when that has no name. */
static char *vine_graph_base_name(const char *path)
{
	int url = vine_graph_path_is_url(path);
	const char *start = url ? strstr(path, "://") + 3 : path;
	const char *end = start + (url ? strcspn(start, "?#") : strlen(start));
	while (end > start && end[-1] == '/') {
		end--;
	}
	const char *name = end;
	while (name > start && name[-1] != '/') {
		name--;
	}
	/* The host of a URL is no name. */
	return string_format("%.*s", url && name == start ? 0 : (int)(end - name), name);
}

/* Return whether a name in a sandbox belongs to the library, the Worker, the resource monitor, or the frontend. */
static int vine_graph_name_reserved(const char *name)
{
	return !strcmp(name, ".") || !strcmp(name, "..") || !strcmp(name, "infile") || !strcmp(name, "outfile") || string_prefix_is(name, ".taskvine.") || string_prefix_is(name, "vine-graph-") || string_prefix_is(name, "cctools-monitor");
}

/* Return whether a name is one of the outputs or a directory of one. */
static int vine_graph_name_clashes(const char *name, const char *const *outputs, int output_count)
{
	size_t length = strlen(name);
	for (int i = 0; i < output_count; i++) {
		if (!strncmp(outputs[i], name, length) && (!outputs[i][length] || outputs[i][length] == '/')) {
			return 1;
		}
	}
	return 0;
}

int vine_graph_name_files(struct vine_graph_input *inputs, int count, const char *const *outputs, int output_count, char **text)
{
	enum { LONGEST = 255 };
	struct hash_table *uses = hash_table_create(0, 0); // name -> how many files would take it, and whether one was given it
	char **bases = xxcalloc(count + 1, sizeof(*bases));
	char (*names)[LONGEST + 1] = xxcalloc(count + 1, sizeof(*names));
	char *error = NULL;
	for (int i = 0; i < count && !error; i++) {
		const char *given = vine_graph_given(inputs[i].task_path);
		const char *path = inputs[i].path ? inputs[i].path : "";
		if (!given && !*path) {
			continue;
		}
		const char *name = given ? given : (bases[i] = vine_graph_base_name(path));
		uintptr_t use = (uintptr_t)hash_table_remove(uses, name);
		if (given && (use & 1)) {
			error = string_format("reads two files named '%s'", name);
		} else if (given && vine_graph_name_clashes(name, outputs, output_count)) {
			error = string_format("reads the file %s under the name '%s' of a file it writes", path, name);
		} else if (given && (vine_graph_name_reserved(name) || strlen(name) > LONGEST)) {
			error = string_format("cannot read the file %s under the name '%s', which is reserved or too long", path, name);
		}
		hash_table_insert(uses, name, (void *)(use + 2 + (given ? 1 - (use & 1) : 0)));
	}
	for (int i = 0; i < count && !error; i++) {
		const char *name = bases[i];
		if (!name) {
			continue;
		}
		inputs[i].task_path = names[i];
		int shared = (uintptr_t)hash_table_lookup(uses, name) > 3;
		if (*name && !shared && *name != '-' && !vine_graph_name_reserved(name) && !vine_graph_name_clashes(name, outputs, output_count) && strlen(name) <= LONGEST) {
			strcpy(names[i], name);
			continue;
		}
		/* The end of a name holds its extension, so the start goes when it is too long, up to a whole character of UTF-8. */
		int used = snprintf(names[i], sizeof(names[i]), "vine-graph-file-%d-", i + 1);
		size_t length = strlen(name);
		size_t room = LONGEST - used;
		if (length > room) {
			name += length - room;
			while ((*name & 0xc0) == 0x80) {
				name++;
			}
		}
		strcpy(names[i] + used, name);
	}
	for (int i = 0; i < count; i++) {
		free(bases[i]);
	}
	free(bases);
	hash_table_delete(uses);
	if (error) {
		free(names);
	}
	*text = error ? error : (char *)names;
	return error ? -1 : 0;
}

char *vine_graph_command_text(const char *command, const char *const *outputs, int output_count, size_t print_limit)
{
	buffer_t text;
	buffer_init(&text);
	buffer_abortonfailure(&text, 1);
	char *result = output_count > 0 ? string_escape_shell(outputs[0]) : NULL;
	buffer_putfstring(&text, "(\n%s\n)%s%s\nvine_graph_status=$?\n", command, result ? " > " : "", result ? result : "");
	if (result && print_limit > 0) {
		buffer_putfstring(&text, "truncate -s '<%zu' %s 2>/dev/null\n", print_limit, result);
	}
	free(result);
	buffer_putliteral(&text, "if [ $vine_graph_status -eq 0 ]; then\n:\n");
	for (int i = 1; i < output_count; i++) {
		char *path = string_escape_shell(outputs[i]);
		buffer_putfstring(&text, "if [ ! -e %s ]; then echo \"vine_graph: the command did not write its output \"%s >&2; vine_graph_status=1; fi\n", path, path);
		free(path);
	}
	buffer_putliteral(&text, "fi\nexit $vine_graph_status");
	char *line;
	buffer_dup(&text, &line);
	buffer_free(&text);
	return line;
}

/* Copy a file to a new path. Return zero or an errno. */
static int vine_graph_copy_file(const char *source, const char *target)
{
	struct stat info;
	if (stat(source, &info) != 0) {
		return errno;
	}
	/* Nothing else can be read to its end. */
	if (!S_ISREG(info.st_mode)) {
		return EINVAL;
	}
	/* A full disk may end a copy early, which then returns the bytes it wrote. */
	errno = 0;
	return copy_file_to_file(source, target) != info.st_size ? (errno ? errno : EIO) : 0;
}

/* Link a file to a new path, or copy it where links fail, such as across file systems, or when it lasts. Return zero or
 * an errno. */
static int vine_graph_link_or_copy(const char *source, const char *target, int lasting)
{
	return !lasting && linkat(AT_FDCWD, source, AT_FDCWD, target, AT_SYMLINK_FOLLOW) == 0 ? 0 : vine_graph_copy_file(source, target);
}

/* Copy a directory with its links to a new path, whose files are linked where that works. Return zero or an errno. */
static int vine_graph_copy_directory(const char *source, const char *target, int lasting)
{
	struct stat info;
	if (stat(source, &info) != 0 || mkdir(target, 0700) != 0) {
		return errno;
	}
	DIR *entries = opendir(source);
	if (!entries) {
		return errno;
	}
	int error = 0;
	struct dirent *entry;
	while (!error && (errno = 0, entry = readdir(entries))) {
		if (!strcmp(entry->d_name, ".") || !strcmp(entry->d_name, "..")) {
			continue;
		}
		char *from = string_format("%s/%s", source, entry->d_name);
		char *to = string_format("%s/%s", target, entry->d_name);
		struct stat kind;
		char link[PATH_MAX];
		ssize_t length;
		/* A copy of a lasting directory holds files in place of links, which may lead out of it. */
		int found = lasting ? stat(from, &kind) : -1;
		/* A link that leads nowhere stays one. */
		if ((!lasting || (found != 0 && errno == ENOENT)) && lstat(from, &kind) == 0) {
			found = 0;
		}
		if (found != 0) {
			error = errno;
		} else if (S_ISDIR(kind.st_mode)) {
			error = vine_graph_copy_directory(from, to, lasting);
		} else if (!S_ISLNK(kind.st_mode)) {
			error = vine_graph_link_or_copy(from, to, lasting);
		} else if ((length = readlink(from, link, sizeof(link) - 1)) < 0) {
			error = errno;
		} else {
			link[length] = 0;
			error = symlink(link, to) != 0 ? errno : 0;
		}
		free(from);
		free(to);
	}
	if (!error) {
		/* Zero at the end of the directory, and otherwise why the rest of it cannot be listed. */
		error = errno;
	}
	closedir(entries);
	if (!error && chmod(target, info.st_mode & 07777) != 0) {
		error = errno;
	}
	return error;
}

/* Write bytes to a new file. Return zero or an errno. */
static int vine_graph_write_file(const struct vine_graph_data *d, const char *path)
{
	FILE *f = fopen(path, "w");
	if (!f) {
		return errno;
	}
	int error = fwrite(d->bytes, 1, d->length, f) == d->length ? 0 : errno;
	if (!error && d->executable && fchmod(fileno(f), 0755) != 0) {
		error = errno;
	}
	if (fclose(f) != 0 && !error) {
		error = errno;
	}
	return error;
}

/* Take the file that a read brought into memory. A directory, and a file that cannot be read, stays a path. */
void vine_graph_data_load(struct vine_graph_data *d)
{
	struct stat info;
	char *bytes = NULL;
	size_t length = 0;
	if (!d->path || stat(d->path, &info) != 0 || !S_ISREG(info.st_mode)) {
		return;
	}
	if (copy_file_to_buffer(d->path, &bytes, &length) != info.st_size) {
		free(bytes);
		return;
	}
	vine_graph_data_free(d);
	d->bytes = bytes;
	d->length = length;
	d->executable = (info.st_mode & 0100) != 0;
}

int vine_graph_data_save(const struct vine_graph_data *saved, const char *path)
{
	static uint64_t count;
	if (mkdir_recursive_parents(path, 0777) != 0) {
		return errno;
	}
	if (!saved->bytes && !saved->path) {
		return EINVAL;
	}
	struct stat info;
	int directory = !saved->bytes && stat(saved->path, &info) == 0 && S_ISDIR(info.st_mode);
	if (directory && lstat(path, &info) == 0) {
		return EEXIST;
	}
	/* The output appears at the path whole, under a name of its own first. That is short, since the name of the file may have
	 * the greatest length. */
	const char *slash = strrchr(path, '/');
	char *temporary = string_format("%.*s.vine-graph-%d-%" PRIu64, slash ? (int)(slash + 1 - path) : 0, path, (int)getpid(), __atomic_add_fetch(&count, 1, __ATOMIC_RELAXED));
	int error;
	if (saved->bytes) {
		error = vine_graph_write_file(saved, temporary);
	} else if (directory) {
		error = vine_graph_copy_directory(saved->path, temporary, saved->lasting);
	} else {
		error = vine_graph_link_or_copy(saved->path, temporary, saved->lasting);
	}
	if (!error && rename(temporary, path) != 0) {
		error = errno == ENOTEMPTY ? EEXIST : errno;
	}
	/* A rename onto another link to the same file leaves the name, and so does a failure. */
	if (lstat(temporary, &info) == 0) {
		unlink_recursive(temporary);
	}
	free(temporary);
	return error;
}
