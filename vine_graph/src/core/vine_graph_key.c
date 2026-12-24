/*
Copyright (C) 2026- The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

/* By what others know a node, and its entry in the store. The frontend says what the node itself runs, with a digest, and
 * this file adds what the node reads. The thread that submits a node makes its keys and looks into the store, so the run
 * thread touches no file for that. The run thread looks again only before it would run a completed node again.
 *
 * There are two keys. Every program that runs the same knows the shared key, so it follows only from what the node and
 * its ancestors are. The key of the run also tells equal nodes apart, such as ten simulations without a seed, since a
 * later run gives each of them its own result back. Both are made by one function, from the same kind of key of each
 * parent. */

#include "vine_graph_internal.h"

#include <dirent.h>
#include <errno.h>
#include <inttypes.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include "debug.h"
#include "itable.h"
#include "macros.h"
#include "md5.h"
#include "set.h"
#include "stringtools.h"
#include "vine_file.h"
#include "vine_temp.h"
#include "xxmalloc.h"

/*************************************************************/
/* Files of the frontend */
/*************************************************************/

static int compare_names(const struct dirent **a, const struct dirent **b)
{
	return strcmp((*a)->d_name, (*b)->d_name);
}

/* Write a digest as text. md5_to_string() is of no use here, since all threads would share its buffer. */
static void vine_graph_end_hash(md5_context_t *context, char key[VINE_GRAPH_KEY_LENGTH + 1])
{
	unsigned char digest[MD5_DIGEST_LENGTH];
	md5_final(digest, context);
	for (int i = 0; i < MD5_DIGEST_LENGTH; i++) {
		snprintf(key + 2 * i, 3, "%02x", digest[i]);
	}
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
		md5_update(context, name, strlen(name) + 1);
		md5_update(context, link, length > 0 ? length : 0);
		md5_update(context, "", 1);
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
	char stamp[VINE_GRAPH_KEY_LENGTH + 1];
	md5_context_t context;
	md5_init(&context);
	stamp_tree(&context, path, path, 1);
	vine_graph_end_hash(&context, stamp);
	return xxstrdup(stamp);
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
	if (vine_graph_executor_enter(e)) {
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

/* Add to a digest what a submission says and what its inputs are. Return zero when it has no digest, reads a node without
 * a key, or, for a shared key, reads a URL, whose content may change, or is not meant for the store. Called with the lock
 * held. */
static int vine_graph_executor_hash_task(struct vine_graph_executor *e, md5_context_t *context, const struct vine_graph_task *t, char **stamps, int shared)
{
	int known = t->digest && (!shared || (t->flags & VINE_GRAPH_TASK_CACHE));
	vine_graph_hash_string(context, known ? t->digest : "");
	/* Which parts a node writes depends on what else the program submits, so other programs leave them out. */
	int left_out = shared ? t->parts : 0;
	vine_graph_hash_number(context, t->output_count - left_out);
	for (int i = 0; i < t->output_count; i++) {
		if (i == 0 || i > left_out) {
			vine_graph_hash_string(context, t->outputs[i] ? t->outputs[i] : "");
		}
	}
	uint64_t last = 0;
	int last_output = 0;
	for (int i = 0; known && i < t->input_count; i++) {
		const struct vine_graph_input *input = &t->inputs[i];
		if (input->node) {
			/* A part is not told apart from the whole, since the digest says what is read of it, and a node that
			 * mounts both counts once. */
			const struct vine_graph_node *parent = vine_graph_get_node(e->graph, input->node);
			const char *key = "";
			int output = 0;
			if (parent && parent->keys) {
				key = shared ? parent->keys->shared : parent->keys->run;
				output = MAX(input->output - parent->keys->parts, 0);
			}
			known = *key != 0;
			if (input->node != last || output != last_output) {
				vine_graph_hash_string(context, key);
				vine_graph_hash_number(context, output);
			}
			last = input->node;
			last_output = output;
		} else if (stamps[i]) {
			known = !shared || !vine_graph_path_is_url(t->inputs[i].path);
			vine_graph_hash_string(context, stamps[i]);
		}
	}
	return known;
}

static struct vine_graph_keys *vine_graph_get_keys(struct vine_graph_node *node, const struct vine_graph_task *t)
{
	if (!node->keys) {
		node->keys = xxcalloc(1, sizeof(*node->keys));
		node->keys->parts = t->parts;
	}
	return node->keys;
}

/* Take in the shared key of a node of the store, or an empty one when it can have none, and whether the store has its entry.
 * Called with the lock held. */
void vine_graph_executor_set_shared_key(struct vine_graph_executor *e, struct vine_graph_node *node, const struct vine_graph_task *t, const char *key, int found)
{
	if (*key) {
		struct vine_graph_keys *keys = vine_graph_get_keys(node, t);
		memcpy(keys->shared, key, sizeof(keys->shared));
		keys->found = found;
		e->store_stats.hits += found;
	} else {
		e->store_stats.uncached++;
	}
}

/* Give a node the key by which a later run knows it. A node of a step counts with the key of the client node, and equal
 * nodes are told apart by a number, in the order they were submitted. A second submission makes a new key from the one
 * that the node had. Called with the lock held. */
void vine_graph_executor_make_run_key(struct vine_graph_executor *e, struct vine_graph_node *node, const struct vine_graph_task *t, char **stamps, int again)
{
	const struct vine_graph_node *step = again ? node : vine_graph_get_node(e->graph, t->step);
	const char *before = step && step->keys ? step->keys->run : "";
	md5_context_t context;
	md5_init(&context);
	vine_graph_hash_string(&context, before);
	int known = vine_graph_executor_hash_task(e, &context, t, stamps, 0) && (*before || !again);
	if (!known) {
		if (node->keys) {
			node->keys->run[0] = 0;
		}
		return;
	}
	char *key = vine_graph_get_keys(node, t)->run;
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

/*************************************************************/
/* The store */
/*************************************************************/

/* Make the shared key of a submission, which is empty when it can have none, and return non-zero when the store has its
 * entry. With parts set, the entry has to hold the parts of the first output too. */
int vine_graph_executor_look_up_task(struct vine_graph_executor *e, const struct vine_graph_task *t, char **stamps, int parts, char key[VINE_GRAPH_KEY_LENGTH + 1])
{
	*key = 0;
	if (!vine_graph_executor_lock(e)) {
		return 0;
	}
	md5_context_t context;
	md5_init(&context);
	int known = vine_graph_executor_hash_task(e, &context, t, stamps, 1);
	vine_graph_executor_unlock(e);
	if (!known) {
		return 0;
	}
	vine_graph_end_hash(&context, key);
	char *entry = vine_graph_store_entry(e->store, key);
	int found = t->output_count > 0;
	for (int i = 0; found && i < t->output_count; i++) {
		if (i > 0 && i <= t->parts && !parts) {
			continue;
		}
		char *name = vine_graph_store_name(i, t->parts, t->outputs[i]);
		char *path = string_format("%s/%s", entry, name);
		found = access(path, F_OK) == 0;
		free(path);
		free(name);
	}
	free(entry);
	return found;
}

int vine_graph_executor_set_store(struct vine_graph_executor *e, const char *path)
{
	int error = EINVAL;
	struct vine_graph_store *store = vine_graph_given(path) ? vine_graph_store_open(path, &error) : NULL;
	if (!store) {
		return error;
	}
	error = EBUSY;
	if (vine_graph_executor_enter(e)) {
		if (!e->store) {
			e->store = store;
			store = NULL;
			error = 0;
		}
		vine_graph_executor_unlock(e);
	}
	vine_graph_store_close(store);
	return error;
}

char *vine_graph_executor_get_entry(struct vine_graph_executor *e, uint64_t node_id)
{
	char *entry = NULL;
	if (vine_graph_executor_enter(e)) {
		const struct vine_graph_node *node = vine_graph_get_node(e->graph, node_id);
		if (node && node->keys && node->keys->found) {
			entry = vine_graph_store_entry(e->store, node->keys->shared);
		}
		vine_graph_executor_unlock(e);
	}
	return entry;
}

struct vine_graph_store_stats vine_graph_executor_get_store_stats(struct vine_graph_executor *e)
{
	struct vine_graph_store_stats stats = {0};
	if (vine_graph_executor_lock(e)) {
		stats = e->store_stats;
		vine_graph_executor_unlock(e);
	}
	return stats;
}

/* Write an entry, and free what it was made from. Return zero, EEXIST, or another errno. */
static int vine_graph_executor_write_entry(struct vine_graph_executor *e, const char *key, struct vine_graph_entry_file *files, int count)
{
	int error = vine_graph_store_write(e->store, key, files, count);
	for (int i = 0; i < count; i++) {
		free(files[i].name);
		vine_graph_data_free(&files[i].data);
	}
	free(files);
	if (vine_graph_executor_lock(e)) {
		e->store_stats.stored += !error;
		vine_graph_executor_unlock(e);
	}
	return error;
}

int vine_graph_executor_store(struct vine_graph_executor *e, uint64_t node_id, const char *const *outputs, int output_count)
{
	char key[VINE_GRAPH_KEY_LENGTH + 1] = "";
	if (vine_graph_executor_enter(e)) {
		const struct vine_graph_node *node = vine_graph_get_node(e->graph, node_id);
		if (node && node->keys && output_count == node->output_count && node->keys->parts == 0) {
			memcpy(key, node->keys->shared, sizeof(key));
		}
		vine_graph_executor_unlock(e);
	}
	if (!*key) {
		return EINVAL;
	}
	struct vine_graph_entry_file *files = xxcalloc(output_count + 1, sizeof(*files));
	for (int i = 0; i < output_count; i++) {
		files[i].name = vine_graph_store_name(i, 0, NULL);
		files[i].data.path = xxstrdup(outputs[i]);
	}
	int error = vine_graph_executor_write_entry(e, key, files, output_count);
	return error == EEXIST ? 0 : error;
}

/* An entry on its way to the store. */
struct vine_graph_entry {
	char key[VINE_GRAPH_KEY_LENGTH + 1];
	int count;
	struct vine_graph_entry_file *files;
};

/* Write an entry in the thread of the vault that deletes files. */
static void vine_graph_executor_run_write(void *executor, void *written)
{
	struct vine_graph_executor *e = executor;
	struct vine_graph_entry *entry = written;
	int error = vine_graph_executor_write_entry(e, entry->key, entry->files, entry->count);
	free(entry);
	if (vine_graph_executor_lock(e)) {
		if (error && error != EEXIST && !e->store_error) {
			e->store_error = error;
		}
		vine_graph_executor_end_entry(e);
		vine_graph_executor_unlock(e);
	}
}

/* Tell the user once that an entry could not be written. */
void vine_graph_executor_note_store_error(struct vine_graph_executor *e)
{
	int error = 0;
	if (vine_graph_executor_lock(e)) {
		error = e->store_error;
		vine_graph_executor_unlock(e);
	}
	if (error && !e->store_noticed) {
		e->store_noticed = 1;
		debug(D_NOTICE | D_VINE, "could not keep a result in the store %s: %s", vine_graph_store_path(e->store), strerror(error));
	}
}

/* Write the outputs of a node to the store once the Manager has all of them. The thread that deletes files of the vault
 * does it, so a file that is deleted after this call is still there when it is copied, and the node may be released at
 * once. Costs O(1), or O(outputs) when the vault refused one. */
void vine_graph_executor_store_if_ready(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	if (!node->storing || (!vine_graph_node_is_stored(node) && !node->keys->refused)) {
		return;
	}
	for (int i = 0; i < node->outputs.count; i++) {
		const struct vine_graph_mount *output = node->outputs.items[i];
		if (output->state != VINE_GRAPH_OUTPUT_STORED && !itable_lookup(e->copies, (uint64_t)(uintptr_t)output->file)) {
			return;
		}
	}
	struct vine_graph_entry *entry = xxcalloc(1, sizeof(*entry));
	node->storing = 0;
	vine_graph_output_changed(&e->outputs, node);
	memcpy(entry->key, node->keys->shared, sizeof(entry->key));
	entry->count = node->outputs.count;
	entry->files = xxcalloc(entry->count, sizeof(*entry->files));
	for (int i = 0; i < entry->count; i++) {
		const struct vine_graph_mount *output = node->outputs.items[i];
		struct vine_graph_entry_file *f = &entry->files[i];
		f->name = vine_graph_store_name(i, node->keys->parts, output->task_path);
		f->part = i > 0 && i <= node->keys->parts;
		vine_graph_executor_copy_output(e, output->file, &f->data);
	}
	vine_graph_executor_note_store_error(e);
	vine_graph_vault_run(e->vault, vine_graph_executor_run_write, e, entry);
}

/* Give up the entry of a node, whose outputs the vault cannot get. */
void vine_graph_executor_give_up_entry(struct vine_graph_executor *e, struct vine_graph_node *node)
{
	if (!node->storing) {
		return;
	}
	node->storing = 0;
	vine_graph_output_changed(&e->outputs, node);
	for (int i = 0; i < node->outputs.count; i++) {
		const struct vine_graph_mount *output = node->outputs.items[i];
		const struct vine_graph_request *request = node->requests;
		while (request && request->output != i) {
			request = request->next;
		}
		if (!request) {
			set_remove(e->fetch_pending, output->file);
		}
	}
	if (vine_graph_node_completed(node) && vine_graph_executor_lock(e)) {
		vine_graph_executor_end_entry(e);
		vine_graph_executor_unlock(e);
	}
}

/* Return the owned path of the copy that the store has of an output, or NULL. A directory counts only with directories
 * set. */
static char *vine_graph_executor_stored_path(struct vine_graph_executor *e, const struct vine_graph_node *node, const struct vine_graph_mount *output, int directories)
{
	struct stat info;
	char *entry = vine_graph_store_entry(e->store, node->keys->shared);
	char *name = vine_graph_store_name(output->index, node->keys->parts, output->task_path);
	char *path = string_format("%s/%s", entry, name);
	free(entry);
	free(name);
	if (stat(path, &info) != 0 || !(S_ISREG(info.st_mode) || (directories && S_ISDIR(info.st_mode)))) {
		free(path);
		return NULL;
	}
	return path;
}

/* Take the outputs of a node that exist nowhere from the store. Return non-zero when all outputs exist then, and change
 * nothing otherwise. The vault has the files that it took, and the caller says so with vine_graph_executor_count_stored().
 * With directories set it takes those too, which then serve the program and no task. */
int vine_graph_executor_take_entry(struct vine_graph_executor *e, struct vine_graph_node *node, int directories)
{
	struct stat info;
	if (!e->manager || !node->keys || !*node->keys->shared) {
		return 0;
	}
	int taken = 0;
	int count = node->outputs.count;
	char **paths = xxcalloc(count + 1, sizeof(*paths));
	int all = count > 0;
	for (int i = 0; all && i < count; i++) {
		const struct vine_graph_mount *output = node->outputs.items[i];
		if (!vine_temp_exists_somewhere(e->manager, output->file)) {
			paths[i] = vine_graph_executor_stored_path(e, node, output, directories);
			all = paths[i] != NULL;
		}
	}
	for (; all && taken < count; taken++) {
		struct vine_graph_mount *output = node->outputs.items[taken];
		if (!paths[taken]) {
			continue;
		}
		vine_graph_vault_remove(e->vault, output->file);
		vine_graph_output_withdraw(&e->outputs, output);
		if (stat(paths[taken], &info) == 0 && S_ISDIR(info.st_mode)) {
			free(itable_remove(e->copies, (uint64_t)(uintptr_t)output->file));
			itable_insert(e->copies, (uint64_t)(uintptr_t)output->file, xxstrdup(paths[taken]));
			continue;
		}
		if (stat(paths[taken], &info) != 0 || !vine_graph_vault_adopt(e->vault, output->file, paths[taken])) {
			all = 0;
			break;
		}
		output->file->size = info.st_size;
		vine_file_set_mode(output->file, info.st_mode & 0777);
	}
	for (int i = 0; i < count; i++) {
		const struct vine_graph_mount *output = node->outputs.items[i];
		if (!all && i < taken && paths[i]) {
			vine_graph_vault_remove(e->vault, output->file);
			free(itable_remove(e->copies, (uint64_t)(uintptr_t)output->file));
		}
		free(paths[i]);
	}
	free(paths);
	return all;
}
