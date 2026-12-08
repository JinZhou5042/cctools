/*
Copyright (C) 2022- The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

#ifndef VINE_TRANSFER_SEND_H
#define VINE_TRANSFER_SEND_H

/*
The sending half of the streaming transfer protocol (file, dir, symlink, end, error), shared by the Worker, which sends
cached files to peers and to the Manager, and by the Manager data service, which sends vault entries to Workers. The
receiving half is in vine_transfer_receive.h.
*/

#include "link.h"

#include <time.h>

/* What a receiver accepts. */
typedef enum {
	VINE_TRANSFER_MODE_ANY,	      /* A file or a directory. */
	VINE_TRANSFER_MODE_FILE_ONLY, /* Only a file: any other item is sent as an error. */
} vine_transfer_mode_t;

/* Send the item at full_name under relative_name. An item that cannot be read is sent as "error", which fails its
receiver. Return zero if the link failed while a file was sent, else one. */
int vine_transfer_put_path(struct link *lnk, const char *full_name, const char *relative_name, vine_transfer_mode_t xfer_mode, time_t stoptime);

#endif
