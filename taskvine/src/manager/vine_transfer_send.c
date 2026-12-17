/*
Copyright (C) 2026 The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

#include "vine_transfer_send.h"
#include "vine_protocol.h"

#include "debug.h"
#include "macros.h"
#include "stringtools.h"
#include "url_encode.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdarg.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

/* Send a header line. The log gets only the header of the requested item, for which entries is NULL, and one line when
 * a directory ends, as a receive logs. Return zero if the link failed. */
__attribute__((format(printf, 4, 5))) static int send_line(struct link *lnk, int timeout, const int64_t *entries, const char *fmt, ...)
{
	char line[2 * VINE_LINE_MAX];
	va_list va;
	va_start(va, fmt);
	int length = vsnprintf(line, sizeof(line), fmt, va);
	va_end(va);
	if (length < 0 || (size_t)length >= sizeof(line)) {
		return 0;
	}
	if (!entries) {
		debug(D_VINE, "tx: %s", line);
	}
	return link_putlstring(lnk, line, length, time(0) + timeout) == length;
}

/* Send the contents of an open file. Each piece of 64 KB gets a new deadline, so a large file that keeps moving is
 * never cut off. Return zero on failure. */
static int send_contents(struct link *lnk, int fd, int64_t length, int timeout)
{
	int64_t actual = 0;
	while (actual < length) {
		int64_t wanted = MIN(length - actual, 1 << 16);
		if (link_stream_from_fd(lnk, fd, wanted, time(0) + timeout) != wanted) {
			return 0;
		}
		actual += wanted;
	}
	return 1;
}

/* Send one item, whose results are those of vine_transfer_send_item(). entries is NULL for the requested item, and
 * counts the items sent inside it otherwise. */
static int send_item(struct link *lnk, const char *path, const char *name, vine_transfer_mode_t xfer_mode, int timeout, int64_t *entries)
{
	struct stat info;
	if (stat(path, &info) != 0) {
		return errno;
	}

	/* URL encode the name to handle spaces and unprintable characters. */
	char encoded[VINE_LINE_MAX];
	url_encode(name, encoded, sizeof(encoded));

	/* Send only the normal mode bits. */
	int mode = info.st_mode & 0777;

	if (S_ISREG(info.st_mode)) {
		int fd = open(path, O_RDONLY | O_CLOEXEC);
		if (fd < 0) {
			return errno;
		}
		int64_t length = info.st_size;
		int ok = send_line(lnk, timeout, entries, "file %s %" PRId64 " 0%o %lld\n", encoded, length, mode, (long long)info.st_mtime) && send_contents(lnk, fd, length, timeout);
		if (!ok) {
			debug(D_VINE, "failed to send %s: %s", path, strerror(errno));
		}
		close(fd);
		return ok ? 0 : -1;
	}

	/* Choose a suitable error number for what the receiver cannot take. */
	if (!S_ISDIR(info.st_mode)) {
		return EINVAL;
	}
	if (xfer_mode == VINE_TRANSFER_MODE_FILE_ONLY) {
		return EISDIR;
	}

	DIR *dir = opendir(path);
	if (!dir) {
		return errno;
	}

	int64_t count = 0;
	int64_t *counter = entries ? entries : &count;
	int ok = send_line(lnk, timeout, entries, "dir %s %o %lld\n", encoded, mode, (long long)info.st_mtime);

	struct dirent *dent;
	while (ok && (dent = readdir(dir))) {
		if (!strcmp(dent->d_name, ".") || !strcmp(dent->d_name, "..")) {
			continue;
		}
		char *sub_path = string_format("%s/%s", path, dent->d_name);
		int result = send_item(lnk, sub_path, dent->d_name, xfer_mode, timeout, counter);
		(*counter)++;
		if (result > 0) {
			debug(D_VINE, "cannot send %s: %s", sub_path, strerror(result));
			ok = vine_transfer_send_error(lnk, dent->d_name, result, timeout);
		} else {
			ok = result == 0;
		}
		free(sub_path);
	}
	closedir(dir);

	ok = ok && send_line(lnk, timeout, counter, "end\n");
	if (!entries) {
		debug(D_VINE, "tx: %s directory %s: %" PRId64 " entries", ok ? "sent" : "failed to send", name, count);
	}
	return ok ? 0 : -1;
}

int vine_transfer_send_item(struct link *lnk, const char *path, const char *name, vine_transfer_mode_t mode, int timeout)
{
	return send_item(lnk, path, name, mode, timeout, NULL);
}

int vine_transfer_send_error(struct link *lnk, const char *name, int errnum, int timeout)
{
	char encoded[VINE_LINE_MAX];
	url_encode(name, encoded, sizeof(encoded));
	return send_line(lnk, timeout, NULL, "error %s %d\n", encoded, errnum);
}
