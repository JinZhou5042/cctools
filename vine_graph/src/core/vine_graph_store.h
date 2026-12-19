/*
Copyright (C) 2026- The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

/*
The store is a directory that keeps outputs of nodes for every program, until somebody deletes it. It knows neither
executors nor the vault, so a run without Workers uses it too.

An entry is the directory <store>/<first two digits of the key>/<key>, which holds the output number n of a node in the
file or directory n. An output that only repeats a part of the first one stands there under its own name. The frontend may
add such a file to an entry later. Nothing else in an entry ever changes.

An entry is written to <store>/tmp/<host>-<process>-<number>, and renamed once it is complete. So wherever a program dies,
an entry is complete or absent, and of several programs that write the same one the first wins. The next program of a
host deletes what dead ones left in tmp.
*/

#ifndef VINE_GRAPH_STORE_H
#define VINE_GRAPH_STORE_H

#include "vine_graph_executor.h"

struct vine_graph_store;

/* One output to write. */
struct vine_graph_entry_file {
	char *name; // owned name in the entry
	struct vine_graph_data data;
	int part; // it repeats a part of the first output, so an entry without it is whole
};

/* Use a directory as a store, which is made when it is missing. Return NULL with the errno otherwise. */
struct vine_graph_store *vine_graph_store_open(const char *path, int *error);
void vine_graph_store_close(struct vine_graph_store *s);

const char *vine_graph_store_path(const struct vine_graph_store *s);

/* Return the owned path of the entry of a key, whether it exists or not. */
char *vine_graph_store_entry(const struct vine_graph_store *s, const char *key);

/* Return the owned name in an entry of an output of a node, after whose first output come parts of it. */
char *vine_graph_store_name(int output, int parts, const char *name);

/* Copy files and bytes to the entry of a key. Return zero, EEXIST when there is one already, which stays unless somebody
 * deleted an output from it, or another errno. Threads may write at once. */
int vine_graph_store_write(struct vine_graph_store *s, const char *key, const struct vine_graph_entry_file *files, int count);

#endif
