/*
Copyright (C) 2022- The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

/* Send and receive cached files and directories using the Worker transfer protocol. */

#ifndef VINE_TRANSFER_H
#define VINE_TRANSFER_H

#include "vine_cache.h"
#include "vine_transfer_receive.h"
#include "link.h"
#include "vine_transfer_send.h"

/* This prefix identifies a source that the Manager's data port serves. */
#define VINE_TRANSFER_MANAGER_PREFIX "manager://"

/* Send a cached file or directory, or the error of one that cannot be sent. The transfer fails when the link takes no
 * data for timeout seconds. Return 0 if it failed. */

int vine_transfer_put_any(struct link *lnk, struct vine_cache *cache, const char *filename, vine_transfer_mode_t mode, int timeout);

/* Request an item by name, and then receive it in the same way as vine_transfer_get_any. */

int vine_transfer_request_any(struct link *lnk, const char *request_name, const char *dirname, int64_t *totalsize, int *mode, int *mtime, int timeout, char **error_message);

#endif
