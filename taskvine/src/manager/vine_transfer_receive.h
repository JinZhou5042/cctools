/*
Copyright (C) 2022- The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

#ifndef VINE_TRANSFER_RECEIVE_H
#define VINE_TRANSFER_RECEIVE_H

/*
The receiving half of the streaming transfer protocol, shared by the Worker, which receives from peers and from the
Manager, and by the Manager data service, which receives checkpoints from Workers. The sending half is in
vine_transfer_send.h.
*/

#include "link.h"

#include <stdint.h>
#include <time.h>

/* Receive one item into the directory dirname, under the name that the sender gives, and add the bytes of its files
and symlinks to totalsize. Return 1 after one item, 2 after the "end" of a directory, 0 on failure, and -1 when the
sender reported with "error" that it cannot send the item or an entry inside it, which a retry from the same sender
cannot change. On failure, a partial item may remain in dirname, and error_message, if not NULL, receives an allocated
explanation unless it already holds one. */
/* The receive fails when no data arrives for timeout seconds, however long the whole transfer takes. */
int vine_transfer_get_any(struct link *lnk, const char *dirname, int64_t *totalsize, int *mode, int *mtime, int timeout, char **error_message);

#endif
