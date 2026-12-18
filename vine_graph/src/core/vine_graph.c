#include <inttypes.h>
#include <stdlib.h>
#include <string.h>

#include "debug.h"
#include "list.h"
#include "set.h"
#include "vine_graph.h"
#include "xxmalloc.h"

#include "vine_file.h"

struct vine_graph *vine_graph_create(void)
{
	struct vine_graph *g = malloc(sizeof(*g));
	if (!g) {
		return NULL;
	}
	g->nodes = itable_create(0);
	g->producers = itable_create(0);
	g->commands = itable_create(0);
	g->last_node_id = 0;
	return g;
}

/* Append a pointer to an array. The first pointer stays in the array itself, and storage then doubles when full. */
void vine_graph_array_push(struct vine_graph_array *array, void *item)
{
	if (array->count == array->capacity) {
		if (array->capacity == 0) {
			array->items = &array->first;
			array->capacity = 1;
		} else if (array->items == &array->first) {
			array->items = xxmalloc(sizeof(*array->items) * 2);
			array->items[0] = array->first;
			array->capacity = 2;
		} else {
			array->capacity *= 2;
			array->items = xxrealloc(array->items, sizeof(*array->items) * array->capacity);
		}
	}
	array->items[array->count++] = item;
}

/* Free an array's storage and leave it empty. */
void vine_graph_array_clear(struct vine_graph_array *array)
{
	if (array->items != &array->first) {
		free(array->items);
	}
	array->items = NULL;
	array->count = array->capacity = 0;
}

uint64_t vine_graph_add_node(struct vine_graph *g)
{
	struct vine_graph_node *node = calloc(1, sizeof(*node));
	if (!node) {
		return 0;
	}
	/* Ids start from one and are never reused, because the frontend may remove nodes. */
	node->node_id = ++g->last_node_id;
	itable_insert(g->nodes, node->node_id, node);
	return node->node_id;
}

struct vine_graph_node *vine_graph_get_node(const struct vine_graph *g, uint64_t node_id)
{
	return itable_lookup(g->nodes, node_id);
}

/* Add a mount of a file that producer writes, if any, to the mounts of a node. */
static struct vine_graph_mount *vine_graph_mount_file(struct vine_file *file, struct vine_graph_node *producer, const char *task_path, struct vine_graph_array *mounts)
{
	size_t length = strlen(task_path) + 1;
	struct vine_graph_mount *mount = xxcalloc(1, sizeof(*mount) + length);
	mount->file = file ? vine_file_addref(file) : NULL;
	memcpy(mount->task_path, task_path, length);
	mount->node = producer;
	mount->index = mounts->count;
	vine_graph_array_push(mounts, mount);
	return mount;
}

struct vine_graph_mount *vine_graph_add_output(struct vine_graph *g, struct vine_graph_node *node, struct vine_file *file, const char *task_path)
{
	if (node->state != VINE_GRAPH_NODE_NEW || itable_lookup(g->producers, (uint64_t)(uintptr_t)file)) {
		return NULL;
	}
	struct vine_graph_mount *mount = vine_graph_mount_file(file, node, task_path, &node->outputs);
	itable_insert(g->producers, (uint64_t)(uintptr_t)file, mount);
	return mount;
}

struct vine_graph_mount *vine_graph_add_input(struct vine_graph_node *node, struct vine_file *file, struct vine_graph_node *producer, const char *task_path)
{
	if (node->state != VINE_GRAPH_NODE_NEW && !node->open) {
		return NULL;
	}
	return vine_graph_mount_file(file, producer, task_path, &node->inputs);
}

struct vine_graph_mount *vine_graph_find_output(const struct vine_graph *g, struct vine_file *file)
{
	return itable_lookup(g->producers, (uint64_t)(uintptr_t)file);
}

int vine_graph_set_command(struct vine_graph *g, struct vine_graph_node *node, const char *command)
{
	if (node->state != VINE_GRAPH_NODE_NEW && !node->open) {
		return -1;
	}
	char *copy = strdup(command);
	if (!copy) {
		return -1;
	}
	free(itable_remove(g->commands, node->node_id));
	itable_insert(g->commands, node->node_id, copy);
	return 0;
}

const char *vine_graph_get_command(const struct vine_graph *g, const struct vine_graph_node *node)
{
	return itable_lookup(g->commands, node->node_id);
}

struct vine_graph_node *vine_graph_get_producer(const struct vine_graph *g, struct vine_file *file)
{
	struct vine_graph_mount *mount = vine_graph_find_output(g, file);
	return mount ? mount->node : NULL;
}

/* Make a node a child of a parent that is already in its parents array. */
static void vine_graph_link_parent(struct vine_graph_node *node, struct vine_graph_node *parent)
{
	vine_graph_array_push(&parent->children, node);
	parent->live_children++;
	/* A hidden node is no reader of the program, which may still ask for the parent. */
	parent->has_reader |= !node->hidden;
	node->refs++;
	if (node->depth < parent->depth + 1) {
		node->depth = parent->depth + 1;
	}
	if (!vine_graph_node_completed(parent) || parent->sync_wait) {
		node->remaining_parents++;
	}
}

int vine_graph_link_node(struct vine_graph_node *node)
{
	/* Collect each producer once, however many of its files the node reads, with one lookup per mount. A node that
	 * reads an output of a node not submitted is left as it was. */
	int known = node->parents.count;
	struct set *linked = set_create(node->inputs.count);
	for (int i = 0; i < known; i++) {
		set_insert(linked, node->parents.items[i]);
	}
	for (int i = node->linked_inputs; i < node->inputs.count; i++) {
		struct vine_graph_mount *mount = node->inputs.items[i];
		struct vine_graph_node *parent = mount->node;
		if (!parent || set_lookup(linked, parent)) {
			continue;
		}
		if (parent->state == VINE_GRAPH_NODE_NEW || parent == node) {
			debug(D_ERROR, "node %" PRIu64 " reads an output of node %" PRIu64 ", which is not submitted before it", node->node_id, parent->node_id);
			set_delete(linked);
			node->parents.count = known;
			return -1;
		}
		set_insert(linked, parent);
		vine_graph_array_push(&node->parents, parent);
	}
	for (int i = known; i < node->parents.count; i++) {
		vine_graph_link_parent(node, node->parents.items[i]);
	}
	node->linked_inputs = node->inputs.count;
	set_delete(linked);
	return 0;
}

static void vine_graph_mounts_delete(struct vine_graph_array *mounts)
{
	for (int i = 0; i < mounts->count; i++) {
		struct vine_graph_mount *mount = mounts->items[i];
		if (mount->file) {
			vine_file_delete(mount->file);
		}
		free(mount);
	}
	vine_graph_array_clear(mounts);
}

/* Free what a node publishes to the frontend, and the node. */
static void vine_graph_node_delete(struct vine_graph_node *node)
{
	if (node->own) {
		free(node->own->history);
		free(node->own);
	}
	free(node->name);
	free(node->keys);
	free(node);
}

void vine_graph_node_unref(struct vine_graph_node *node)
{
	if (--node->refs == 0 && node->state == VINE_GRAPH_NODE_REMOVED) {
		vine_graph_node_delete(node);
	}
}

/* Drop the entries of a node's children array that point to removed children. Entries of children that remain point
 * to structures that the graph still owns. */
static void vine_graph_node_drop_removed_children(struct vine_graph_node *node)
{
	for (int i = 0; i < node->children.count; i++) {
		struct vine_graph_node *child = node->children.items[i];
		if (child->state == VINE_GRAPH_NODE_REMOVED) {
			vine_graph_node_unref(child);
		}
	}
	vine_graph_array_clear(&node->children);
}

/* Free what only the run thread uses of a node. Its children array must hold no entry for a removed child anymore. */
static void vine_graph_node_clear(struct vine_graph_node *node)
{
	vine_task_delete(node->task);
	node->task = NULL;
	vine_graph_mounts_delete(&node->inputs);
	vine_graph_mounts_delete(&node->outputs);
	vine_graph_array_clear(&node->children);
	vine_graph_array_clear(&node->parents);
}

void vine_graph_remove_node(struct vine_graph *g, struct vine_graph_node *node)
{
	for (int i = 0; i < node->outputs.count; i++) {
		struct vine_graph_mount *mount = node->outputs.items[i];
		itable_remove(g->producers, (uint64_t)(uintptr_t)mount->file);
	}
	free(itable_remove(g->commands, node->node_id));
	/* Every child was removed before the node, so every entry of its children array points to a removed child. */
	vine_graph_node_drop_removed_children(node);
	vine_graph_node_clear(node);
	if (node->refs == 0) {
		vine_graph_node_delete(node);
	}
}

void vine_graph_clear(struct vine_graph *g)
{
	/* Removed nodes are freed while every node that remains still exists. */
	uint64_t node_id;
	struct vine_graph_node *node;
	ITABLE_ITERATE(g->nodes, node_id, node)
	{
		vine_graph_node_drop_removed_children(node);
	}
	ITABLE_ITERATE(g->nodes, node_id, node)
	{
		vine_graph_node_clear(node);
	}
	char *command;
	ITABLE_ITERATE(g->commands, node_id, command)
	{
		free(command);
	}
	itable_clear(g->commands, NULL);
	itable_clear(g->producers, NULL);
}

void vine_graph_delete(struct vine_graph *g)
{
	uint64_t node_id;
	struct vine_graph_node *node;
	ITABLE_ITERATE(g->nodes, node_id, node)
	{
		vine_graph_node_delete(node);
	}
	itable_delete(g->nodes);
	itable_delete(g->producers);
	itable_delete(g->commands);
	free(g);
}
