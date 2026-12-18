/*
Copyright (C) 2026- The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

/* By what others know a node. The frontend says what the node itself runs, with a digest, and this file adds what the
 * node reads. The thread that submits a node makes its keys, so the run thread touches no file for them. */

#include "vine_graph_internal.h"

#include <dirent.h>
#include <inttypes.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include "itable.h"
#include "md5.h"
#include "stringtools.h"
#include "xxmalloc.h"

/*************************************************************/
/* Files of the frontend */
/*************************************************************/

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

char *vine_graph_stamp_file(const char *path)
{
	unsigned char digest[MD5_DIGEST_LENGTH];
	md5_context_t context;
	md5_init(&context);
	stamp_tree(&context, path, path, 1);
	md5_final(digest, &context);
	return xxstrdup(md5_to_string(digest));
}

/* Return the owned text that tells others whether an input is the same one, which is the address of a URL, or the path of
 * a local file with what changes when it does. Return NULL for any other input, since the digest covers bytes and files
 * of the run. While there are Workers a file is looked at once, because they keep what they got of it, too. */
static char *vine_graph_executor_stamp_input(struct vine_graph_executor *e, const struct vine_graph_input *input)
{
	if (!vine_graph_input_is_file(input) || vine_graph_executor_owns(e, input->path)) {
		return NULL;
	}
	if (vine_graph_path_is_url(input->path)) {
		return xxstrdup(input->path);
	}
	char *stamp = NULL;
	if (vine_graph_executor_lock(e)) {
		const struct vine_graph_source *source = hash_table_lookup(e->sources, input->path);
		stamp = source && source->stamp ? xxstrdup(source->stamp) : NULL;
		vine_graph_executor_unlock(e);
	}
	if (!stamp) {
		char *changes = vine_graph_stamp_file(input->path);
		stamp = string_format("%s %s", input->path, changes);
		free(changes);
	}
	return stamp;
}

char **vine_graph_executor_stamp_inputs(struct vine_graph_executor *e, const struct vine_graph_task *t)
{
	char **stamps = xxcalloc(t->input_count + 1, sizeof(*stamps));
	for (int i = 0; i < t->input_count; i++) {
		stamps[i] = vine_graph_executor_stamp_input(e, &t->inputs[i]);
	}
	return stamps;
}

void vine_graph_stamps_delete(char **stamps, int count)
{
	for (int i = 0; stamps && i < count; i++) {
		free(stamps[i]);
	}
	free(stamps);
}

/*************************************************************/
/* Keys */
/*************************************************************/

static void vine_graph_hash_string(md5_context_t *context, const char *string)
{
	md5_update(context, string, strlen(string) + 1);
}

static void vine_graph_hash_number(md5_context_t *context, int number)
{
	char text[16];
	snprintf(text, sizeof(text), "%d", number);
	vine_graph_hash_string(context, text);
}

static void vine_graph_end_hash(md5_context_t *context, char key[VINE_GRAPH_KEY_LENGTH + 1])
{
	unsigned char digest[MD5_DIGEST_LENGTH];
	md5_final(digest, context);
	memcpy(key, md5_to_string(digest), VINE_GRAPH_KEY_LENGTH + 1);
}

/* Add to a digest what a submission says and what its inputs are. Return zero when it has no digest or reads a node
 * without a key. Called with the lock held. */
static int vine_graph_executor_hash_task(struct vine_graph_executor *e, md5_context_t *context, const struct vine_graph_task *t, char **stamps)
{
	int known = t->digest != NULL;
	vine_graph_hash_string(context, known ? t->digest : "");
	vine_graph_hash_number(context, t->output_count);
	for (int i = 0; i < t->output_count; i++) {
		vine_graph_hash_string(context, t->outputs[i] ? t->outputs[i] : "");
	}
	for (int i = 0; known && i < t->input_count; i++) {
		const struct vine_graph_input *input = &t->inputs[i];
		if (input->node) {
			/* A part is not told apart from the whole, since the digest says what is read of it. */
			const struct vine_graph_node *parent = vine_graph_get_node(e->graph, input->node);
			const char *key = parent && parent->keys ? parent->keys->run : "";
			known = *key != 0;
			vine_graph_hash_string(context, key);
			vine_graph_hash_number(context, parent && input->output > parent->parts ? input->output - parent->parts : 0);
		} else if (stamps[i]) {
			vine_graph_hash_string(context, stamps[i]);
		}
	}
	return known;
}

/* Give a node the key by which a later run knows it. A node of a step counts with the key of the client node, and equal
 * nodes are told apart by a number, in the order they were submitted. A second submission makes a new key from the one
 * that the node had. Called with the lock held. */
void vine_graph_executor_make_keys(struct vine_graph_executor *e, struct vine_graph_node *node, const struct vine_graph_task *t, char **stamps, int again)
{
	const struct vine_graph_node *step = again ? node : t->step ? vine_graph_get_node(e->graph, t->step) : NULL;
	const char *before = step && step->keys ? step->keys->run : "";
	md5_context_t context;
	md5_init(&context);
	vine_graph_hash_string(&context, before);
	int known = vine_graph_executor_hash_task(e, &context, t, stamps) && (*before || !again);
	if (!known) {
		if (node->keys) {
			node->keys->run[0] = 0;
		}
		return;
	}
	if (!node->keys) {
		node->keys = xxcalloc(1, sizeof(*node->keys));
	}
	char *key = node->keys->run;
	vine_graph_end_hash(&context, key);
	if (!again) {
		char start[17];
		snprintf(start, sizeof(start), "%.16s", key);
		uint64_t id = strtoull(start, NULL, 16);
		uintptr_t count = (uintptr_t)itable_remove(e->equal, id);
		itable_insert(e->equal, id, (void *)(count + 1));
		if (count > 0) {
			md5_init(&context);
			vine_graph_hash_string(&context, key);
			vine_graph_hash_number(&context, (int)count);
			vine_graph_end_hash(&context, key);
		}
	}
}
