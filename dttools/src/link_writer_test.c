/* Copyright (C) 2026 The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

/* Checks of link_writer: messages and file ranges written in order without waiting, a large file through a small
 * socket buffer, a sealed queue that still writes what it holds, a file that cannot be read, the stall rule, the idle
 * limit of a synchronous send, and deadlines. */

#include "link.h"
#include "link_writer.h"
#include "timestamp.h"

#include <fcntl.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#define CHECK(msg, cond) \
	do { \
		if (!(cond)) { \
			printf("FAIL: %s\n", msg); \
			passed = 0; \
		} else { \
			printf("PASS: %s\n", msg); \
		} \
	} while (0)

static struct link *listener;

/* Connect a client to the listener and return the accepted end in server. The queue writes to the client. */
static struct link *connect_pair(struct link **server)
{
	char addr[LINK_ADDRESS_MAX];
	int port;
	link_address_local(listener, addr, &port);
	struct link *client = link_connect("127.0.0.1", port, time(0) + 10);
	if (!client) {
		return NULL;
	}
	*server = link_accept(listener, time(0) + 10);
	return client;
}

/* Fill a buffer with a pattern that tells offsets apart, starting at seed. */
static char *pattern(size_t length, int seed)
{
	char *data = malloc(length);
	for (size_t i = 0; i < length; i++) {
		data[i] = (char)((i * 7 + seed) % 251);
	}
	return data;
}

/* Write a queue and read its peer in turns until length bytes arrived or ten seconds passed, and compare them with the
 * expected stream. */
static int pump(struct link_writer *q, struct link *peer, const char *expected, size_t length)
{
	char *got = malloc(length + 1);
	size_t received = 0;
	time_t stop = time(0) + 10;
	while (received < length && time(0) < stop) {
		link_writer_send_async(q, timestamp_monotonic() + 100000);
		ssize_t n = link_read_avail(peer, got + received, length - received, LINK_NOWAIT);
		if (n > 0) {
			received += n;
		} else if (n == 0) {
			break;
		} else {
			usleep(1000);
		}
	}
	int same = received == length && !memcmp(got, expected, length) && link_writer_empty(q);
	free(got);
	return same;
}

static int write_file(const char *path, const char *data, size_t length)
{
	FILE *file = fopen(path, "w");
	if (!file) {
		return 0;
	}
	int ok = fwrite(data, 1, length, file) == length;
	return fclose(file) == 0 && ok;
}

/* A reader thread that takes chunk bytes every pause microseconds until it has read total bytes or the link fails. */
struct reader {
	struct link *link;
	size_t total;
	size_t chunk;
	int pause;
	size_t got;
};

static void *read_slowly(void *arg)
{
	struct reader *r = arg;
	char *buffer = malloc(r->chunk);
	while (r->got < r->total) {
		size_t wanted = r->total - r->got < r->chunk ? r->total - r->got : r->chunk;
		ssize_t n = link_read(r->link, buffer, wanted, time(0) + 30);
		if (n <= 0) {
			break;
		}
		r->got += n;
		if (r->pause) {
			usleep(r->pause);
		}
	}
	free(buffer);
	return NULL;
}

/* Wait a moment, read some bytes, and stop, so a write in progress moves and then stalls. */
static void *read_some_later(void *arg)
{
	struct reader *r = arg;
	usleep(300000);
	read_slowly(r);
	return NULL;
}

int main(int argc, char **argv)
{
	int passed = 1;

	listener = link_serve_address("127.0.0.1", 0);
	if (!listener) {
		printf("FAIL: cannot listen\n");
		return 1;
	}

	struct link *peer;
	struct link *client = connect_pair(&peer);
	struct link_writer *q = client && peer ? link_writer_create(client) : NULL;
	CHECK("connect a queue", q != NULL);
	if (!q) {
		return 1;
	}

	char path[] = "link_writer_test.XXXXXX";
	int fd = mkstemp(path);
	CHECK("create a temporary file", fd >= 0);
	close(fd);

	/* Messages and file ranges, in order. */
	size_t small = 3000;
	char *bytes = pattern(small, 1);
	CHECK("write the file", write_file(path, bytes, small));
	CHECK("queue a message", link_writer_push(q, "file a\n", 7));
	CHECK("queue a file range", link_writer_push_file(q, path, 100, 1000));
	CHECK("queue a whole file", link_writer_push_file(q, path, 0, small));
	CHECK("queue the end", link_writer_push(q, "end\n", 4));
	size_t length = 7 + 1000 + small + 4;
	char *expected = malloc(length);
	memcpy(expected, "file a\n", 7);
	memcpy(expected + 7, bytes + 100, 1000);
	memcpy(expected + 1007, bytes, small);
	memcpy(expected + 1007 + small, "end\n", 4);
	CHECK("messages and file ranges arrive in order", pump(q, peer, expected, length));
	free(expected);
	free(bytes);

	/* A large file through a small socket buffer, written only as the peer reads. */
	size_t large = 8 * 1024 * 1024;
	bytes = pattern(large, 3);
	CHECK("write a large file", write_file(path, bytes, large));
	link_writer_push(q, "big\n", 4);
	link_writer_push_file(q, path, 0, large);
	CHECK("a send without a reader does not wait", (link_writer_send_async(q, timestamp_monotonic() + 2000000), !link_writer_empty(q)));
	expected = malloc(4 + large);
	memcpy(expected, "big\n", 4);
	memcpy(expected + 4, bytes, large);
	CHECK("a large file arrives whole", pump(q, peer, expected, 4 + large));
	free(expected);
	free(bytes);

	/* A sealed queue refuses new data, but writes what it holds. */
	link_writer_push(q, "last\n", 5);
	link_writer_seal(q);
	CHECK("a sealed queue refuses data", !link_writer_push(q, "late\n", 5) && !link_writer_push_file(q, path, 0, 10));
	CHECK("a sealed queue writes what it holds", pump(q, peer, "last\n", 5));
	link_writer_delete(q);

	/* A file that cannot be read when it reaches the head fails the queue, which then refuses data. */
	q = link_writer_create(client);
	link_writer_push_file(q, "link_writer_test.no-such-file", 0, 10);
	link_writer_send_async(q, timestamp_monotonic() + 100000);
	CHECK("a missing file fails the queue", link_writer_failed(q) && link_writer_empty(q));
	CHECK("a failed queue refuses data", !link_writer_push(q, "x\n", 2));
	link_writer_delete(q);
	link_close(client);
	link_close(peer);
	client = connect_pair(&peer);
	q = link_writer_create(client);

	/* A queue whose peer reads nothing stalls, and a flush with a passed stoptime fails it. */
	size_t huge = 64 * 1024 * 1024;
	bytes = pattern(huge, 5);
	link_writer_delete(q);
	q = link_writer_create(client);
	CHECK("write a file larger than the socket buffers", write_file(path, bytes, huge));
	link_writer_push_file(q, path, 0, huge);
	/* Fill the socket buffers, which may grow while the queue writes. */
	timestamp_t fill_end = timestamp_monotonic() + 1000000;
	while (timestamp_monotonic() < fill_end) {
		link_writer_send_async(q, timestamp_monotonic() + 100000);
		usleep(10000);
	}
	CHECK("a fresh writer reports recent progress", timestamp_monotonic() - link_writer_last_progress(q) < 1000000);
	sleep(2);
	link_writer_send_async(q, timestamp_monotonic() + 100000);
	CHECK("a writer whose peer reads nothing reports no progress", timestamp_monotonic() - link_writer_last_progress(q) >= 1000000 && !link_writer_empty(q) && !link_writer_failed(q));
	CHECK("a flush that cannot finish fails the queue", !link_writer_send_sync(q, timestamp_monotonic() + 1000000, 0) && link_writer_failed(q));
	unlink(path);
	free(bytes);
	link_writer_delete(q);
	link_close(client);
	link_close(peer);

	/* A synchronous send whose peer stops reading fails after the idle time, without a deadline. */
	client = connect_pair(&peer);
	q = link_writer_create(client);
	bytes = pattern(huge, 6);
	CHECK("write a file for the idle checks", write_file(path, bytes, huge));
	link_writer_push_file(q, path, 0, huge);
	fill_end = timestamp_monotonic() + 1000000;
	while (timestamp_monotonic() < fill_end) {
		link_writer_send_async(q, timestamp_monotonic() + 100000);
		usleep(10000);
	}
	timestamp_t start = timestamp_monotonic();
	int sent = link_writer_send_sync(q, 0, 1);
	double waited = (timestamp_monotonic() - start) / 1e6;
	printf("idle send failed after %.2f s\n", waited);
	CHECK("a synchronous send fails when its peer reads nothing for the idle time", !sent && link_writer_failed(q) && waited >= 0.5 && waited < 2.5);
	link_writer_delete(q);
	link_close(client);
	link_close(peer);

	/* A peer that reads part of a write and stops fails the send after one idle period, not two. */
	client = connect_pair(&peer);
	q = link_writer_create(client);
	link_writer_push_file(q, path, 0, huge);
	fill_end = timestamp_monotonic() + 1000000;
	while (timestamp_monotonic() < fill_end) {
		link_writer_send_async(q, timestamp_monotonic() + 100000);
		usleep(10000);
	}
	struct reader some = {peer, 256 * 1024, 256 * 1024, 0, 0};
	pthread_t some_thread;
	pthread_create(&some_thread, NULL, read_some_later, &some);
	start = timestamp_monotonic();
	sent = link_writer_send_sync(q, 0, 1);
	waited = (timestamp_monotonic() - start) / 1e6;
	pthread_join(some_thread, NULL);
	printf("send stalled in the middle of a write failed after %.2f s\n", waited);
	CHECK("a peer that stops in the middle of a write fails the send after one idle period", !sent && link_writer_failed(q) && some.got > 0 && waited < 1.8);
	link_writer_delete(q);
	link_close(client);
	link_close(peer);

	/* A slow peer that keeps reading never fails an idle limit shorter than the whole send. */
	client = connect_pair(&peer);
	q = link_writer_create(client);
	size_t slow_total = 24 * 1024 * 1024;
	link_writer_push_file(q, path, 0, slow_total);
	struct reader slow = {peer, slow_total, 512 * 1024, 100000, 0};
	pthread_t thread;
	pthread_create(&thread, NULL, read_slowly, &slow);
	start = timestamp_monotonic();
	sent = link_writer_send_sync(q, 0, 1);
	waited = (timestamp_monotonic() - start) / 1e6;
	pthread_join(thread, NULL);
	printf("slow send took %.2f s\n", waited);
	CHECK("a slow peer that keeps reading completes a send longer than the idle time", sent && link_writer_empty(q) && slow.got == slow_total && waited > 1.5);
	link_writer_delete(q);
	link_close(client);
	link_close(peer);

	unlink(path);
	free(bytes);

	/* A deadline that passed returns at once, and progress is a time of the monotonic clock. */
	client = connect_pair(&peer);
	q = link_writer_create(client);
	bytes = pattern(huge, 7);
	CHECK("write a file for the deadline checks", write_file(path, bytes, huge));
	link_writer_push_file(q, path, 0, huge);
	timestamp_t before = timestamp_monotonic();
	link_writer_send_async(q, before + 100000);
	timestamp_t progress = link_writer_last_progress(q);
	CHECK("progress is a time of the monotonic clock", progress >= before && progress <= timestamp_monotonic());
	link_writer_send_async(q, timestamp_monotonic() + 100000);
	CHECK("progress never goes back", link_writer_last_progress(q) >= progress);
	start = timestamp_monotonic();
	sent = link_writer_send_sync(q, start - 1, 0);
	waited = (timestamp_monotonic() - start) / 1e6;
	CHECK("a synchronous send with a deadline that passed returns at once", !sent && waited < 0.5);
	unlink(path);
	free(bytes);
	link_writer_delete(q);
	link_close(client);
	link_close(peer);

	link_close(listener);
	printf(passed ? "ALL PASSED\n" : "SOME FAILED\n");
	return passed ? 0 : 1;
}
