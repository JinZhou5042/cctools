/*
Copyright (C) 2026 The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

#ifndef VINE_TRANSFER_SEND_H
#define VINE_TRANSFER_SEND_H

/*
The sending half of the transfer protocol that vine_transfer_receive.h describes, shared by Workers and the Manager
data service. Links are followed and sent as what they lead to.
*/

#include "link.h"

/* What a receiver accepts. */
typedef enum {
	VINE_TRANSFER_MODE_ANY,	      /* A file or a directory. */
	VINE_TRANSFER_MODE_FILE_ONLY, /* Only a file: any other item is sent as an error. */
} vine_transfer_mode_t;

/* Send the item at path under name. The transfer fails when the link takes no data for timeout seconds. An entry of a
 * directory that cannot be sent goes out as "error", which fails the receive. Return zero once everything was sent, an
 * errno if the item itself cannot be sent, of which nothing was sent, or -1 if the transfer failed. */
int vine_transfer_send_item(struct link *lnk, const char *path, const char *name, vine_transfer_mode_t mode, int timeout);

/* Send the error of an item that cannot be sent, which fails its receiver. Return zero if the link failed. */
int vine_transfer_send_error(struct link *lnk, const char *name, int errnum, int timeout);

#endif
