/*
Copyright (C) 2022- The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

#include "vine_transfer.h"
#include "vine_protocol.h"
#include "vine_worker.h"

#include "debug.h"
#include "link.h"
#include "macros.h"
#include "path.h"
#include "stringtools.h"
#include "url_encode.h"
#include "xxmalloc.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

/* Temporary hacks to access global values. */

__attribute__((format(printf, 2, 3))) void send_message(struct link *l, const char *fmt, ...);
int flush_async_messages(struct link *l, time_t stoptime);

/* The streaming transfer protocol is described in vine_transfer_send.c. */

/*
Send a cached object of any type down the wire.
*/

int vine_transfer_put_any(struct link *lnk, struct vine_cache *cache, const char *filename, vine_transfer_mode_t xfer_mode, time_t stoptime)
{
	/* The protocol writes to the link directly, so the messages queued for it go first. */
	if (!flush_async_messages(lnk, stoptime)) {
		return 0;
	}

	char *cached_path = vine_cache_data_path(cache, filename);
	int r;

	if (path_within_dir(cached_path, workspace->cache_dir)) {
		r = vine_transfer_put_path(lnk, cached_path, path_basename(filename), xfer_mode, stoptime);
	} else {
		/* Same reply as an unreadable file in vine_transfer_put_path(). */
		debug(D_VINE, "refusing to send %s: not within %s", cached_path, workspace->cache_dir);
		char filename_encoded[VINE_LINE_MAX];
		url_encode(path_basename(filename), filename_encoded, sizeof(filename_encoded));
		send_message(lnk, "error %s %d\n", filename_encoded, EACCES);
		r = 1;
	}

	free(cached_path);
	return r;
}

int vine_transfer_request_any(struct link *lnk, const char *request_path, const char *dirname, int64_t *totalsize, int *mode, int *mtime, int timeout, char **error_message)
{
	send_message(lnk, "get %s\n", request_path);
	return vine_transfer_get_any(lnk, dirname, totalsize, mode, mtime, timeout, error_message);
}
