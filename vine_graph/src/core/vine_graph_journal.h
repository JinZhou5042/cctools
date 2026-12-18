/*
Copyright (C) 2026- The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

/*
The journal lets a run go on after its manager died. It is a file in the directory of the vault that lists the keys of
the nodes that are done for good, because their outputs are in the vault or nothing needs them anymore. The outputs are
the files <key>.<output>.<number>.<size> beside it.

The thread of the vault that deletes files also writes the journal, all in the order in which the manager thread asks
for it. So wherever the manager dies, the directory holds an earlier state of the run.
*/

#ifndef VINE_GRAPH_JOURNAL_H
#define VINE_GRAPH_JOURNAL_H

#include "vine_graph_vault.h"

/* Digits of a key, which is hexadecimal. */
#define VINE_GRAPH_KEY_LENGTH 32

struct vine_graph_journal;

/* Lock the directory of a vault for this process, and read what earlier runs left there. From then on the vault leaves
 * the files of its copies when it is deleted. Return NULL with the reason, which the caller frees, if it is not
 * possible. */
struct vine_graph_journal *vine_graph_journal_open(struct vine_graph_vault *v, const char *directory, char **problem);

/* Close the journal, after the vault was deleted. */
void vine_graph_journal_close(struct vine_graph_journal *j);

/* The run ended well, so closing the journal empties the directory. */
void vine_graph_journal_forget(struct vine_graph_journal *j);

/* Add a node that is done for good. */
void vine_graph_journal_add(struct vine_graph_journal *j, const char *key);

/* Return true if an earlier run added the key. */
int vine_graph_journal_contains(struct vine_graph_journal *j, const char *key);

/* Return an owned text that changes when a local file changes, or any file of a directory. */
char *vine_graph_journal_stamp(const char *path);

/* Return how many nodes earlier runs added. */
int vine_graph_journal_size(struct vine_graph_journal *j);

/* Return the path of the output <key>.<output> of an earlier run, which the caller frees, or NULL. It is found once. */
char *vine_graph_journal_take(struct vine_graph_journal *j, const char *name, int64_t *size);

#endif
