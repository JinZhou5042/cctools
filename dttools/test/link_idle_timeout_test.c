/* Copyright (C) 2026 The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

/* Checks of link idle timeouts (link_set_idle_timeout()) and link_last_read(): a read or write with LINK_FOREVER fails
 * once no data moves for the idle timeout, a peer that keeps making progress is never cut, later waits fail at once,
 * LINK_NOWAIT and links without an idle timeout behave as before, and, given an SSL key and certificate, a TLS
 * handshake with a peer that stops fails within its stoptime or idle timeout while a healthy one succeeds. */

#include "link.h"
#include "link_writer.h"
#include "timestamp.h"

#include <errno.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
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

static int passed = 1;
static struct link *listener;

static double seconds_since(timestamp_t start)
{
	return (timestamp_monotonic() - start) / 1e6;
}

/* Fork a child that connects and runs body on its link, and return the accepted end. */
static struct link *pair(void (*body)(struct link *), pid_t *pid)
{
	char addr[LINK_ADDRESS_MAX];
	int port;
	link_address_local(listener, addr, &port);
	*pid = fork();
	if (*pid == 0) {
		struct link *client = link_connect("127.0.0.1", port, time(0) + 10);
		if (!client) {
			_exit(1);
		}
		body(client);
		link_close(client);
		_exit(0);
	}
	return link_accept(listener, time(0) + 10);
}

static void finish(pid_t pid)
{
	kill(pid, SIGKILL);
	waitpid(pid, NULL, 0);
}

static void silent(struct link *l)
{
	sleep(30);
}

static void trickle(struct link *l)
{
	/* 12 bytes, one every 0.4 s: 4.8 s in all, longer than the idle timeout of 1 s. */
	for (int i = 0; i < 12; i++) {
		usleep(400000);
		link_write(l, "x", 1, time(0) + 5);
	}
	sleep(30);
}

static void partial_line(struct link *l)
{
	link_write(l, "hello wor", 9, time(0) + 5);
	sleep(30);
}

static void slow_reader(struct link *l)
{
	/* Reads 1 MB every 0.2 s until the end. The kernel reports a socket writable only once about half of what it
	 * queued has left, so progress on the writer's side comes in steps of that size, and a reader slower than about
	 * half the send buffer per idle timeout is judged stopped. */
	static char buffer[1 << 20];
	while (1) {
		usleep(200000);
		if (link_read(l, buffer, sizeof(buffer), time(0) + 30) <= 0) {
			break;
		}
	}
}

static void check_plain(void)
{
	pid_t pid;
	char buffer[64];

	/* A silent peer fails a read with LINK_FOREVER after the idle timeout. */
	struct link *l = pair(silent, &pid);
	link_set_idle_timeout(l, 1);
	timestamp_t start = timestamp_monotonic();
	ssize_t n = link_read(l, buffer, 10, LINK_FOREVER);
	double s = seconds_since(start);
	CHECK("a read from a silent peer fails after the idle timeout", n < 0 && errno == ETIMEDOUT && s >= 0.9 && s < 2.5);
	start = timestamp_monotonic();
	n = link_read(l, buffer, 10, LINK_FOREVER);
	CHECK("a later wait on the link fails at once", n < 0 && seconds_since(start) < 0.2);
	link_close(l);
	finish(pid);

	/* A stoptime earlier than the idle timeout still applies. */
	l = pair(silent, &pid);
	link_set_idle_timeout(l, 5);
	start = timestamp_monotonic();
	n = link_read(l, buffer, 10, time(0) + 1);
	s = seconds_since(start);
	CHECK("an earlier stoptime ends the read first", n < 0 && s < 2.5);
	link_close(l);
	finish(pid);

	/* LINK_NOWAIT is not affected, and does not mark the link. */
	l = pair(silent, &pid);
	link_set_idle_timeout(l, 1);
	start = timestamp_monotonic();
	n = link_read(l, buffer, 10, LINK_NOWAIT);
	CHECK("a read with LINK_NOWAIT returns at once", n < 0 && seconds_since(start) < 0.2);
	start = timestamp_monotonic();
	n = link_read(l, buffer, 10, LINK_FOREVER);
	s = seconds_since(start);
	CHECK("LINK_NOWAIT leaves the idle timeout intact", n < 0 && s >= 0.9 && s < 2.5);
	link_close(l);
	finish(pid);

	/* A peer that makes progress more often than the idle timeout is never cut. */
	l = pair(trickle, &pid);
	link_set_idle_timeout(l, 1);
	timestamp_t before = link_last_read(l);
	start = timestamp_monotonic();
	n = link_read(l, buffer, 12, LINK_FOREVER);
	s = seconds_since(start);
	CHECK("a trickling peer completes a read longer than the idle timeout", n == 12 && s > 4);
	CHECK("link_last_read follows the bytes read", link_last_read(l) > before && seconds_since(link_last_read(l)) < 0.5);
	link_close(l);
	finish(pid);

	/* The rest of a begun line. */
	l = pair(partial_line, &pid);
	link_set_idle_timeout(l, 1);
	start = timestamp_monotonic();
	int got = link_readline(l, buffer, sizeof(buffer), LINK_FOREVER);
	s = seconds_since(start);
	CHECK("the rest of a line that never comes fails after the idle timeout", !got && s >= 0.9 && s < 2.5);
	link_close(l);
	finish(pid);

	/* Writes: a peer that reads nothing fails a write after the idle timeout, a slow reader does not. */
	size_t length = 64 << 20;
	char *data = calloc(1, length);
	l = pair(silent, &pid);
	link_set_idle_timeout(l, 1);
	start = timestamp_monotonic();
	n = link_write(l, data, length, LINK_FOREVER);
	s = seconds_since(start);
	CHECK("a write to a peer that reads nothing fails after the idle timeout", n < (ssize_t)length && s >= 0.9 && s < 2.5);
	link_close(l);
	finish(pid);

	length = 32 << 20;
	l = pair(slow_reader, &pid);
	link_set_idle_timeout(l, 1);
	start = timestamp_monotonic();
	n = link_write(l, data, length, LINK_FOREVER);
	s = seconds_since(start);
	printf("slow reader: wrote %zd of %zu bytes in %.1f s\n", n, length, s);
	CHECK("a write to a slow reader that keeps reading completes", n == (ssize_t)length && s > 2);
	link_close(l);
	finish(pid);

	/* A writer's synchronous send with no idle bound of its own is bounded by the link's idle timeout. */
	l = pair(silent, &pid);
	link_set_idle_timeout(l, 1);
	struct link_writer *lw = link_writer_create(l);
	link_writer_push(lw, data, 64 << 20);
	start = timestamp_monotonic();
	int sent = link_writer_send_sync(lw, 0, 0);
	s = seconds_since(start);
	CHECK("send_sync with no idle bound fails after the link's idle timeout", !sent && s >= 0.9 && s < 2.5);
	link_writer_delete(lw);
	link_close(l);
	finish(pid);

	/* Without an idle timeout, a stoptime alone ends a wait, as before. */
	l = pair(silent, &pid);
	start = timestamp_monotonic();
	n = link_read(l, buffer, 10, time(0) + 2);
	s = seconds_since(start);
	CHECK("without an idle timeout the stoptime ends the read", n < 0 && s >= 1 && s < 3.5);
	link_close(l);
	finish(pid);
	free(data);
}

static const char *ssl_key, *ssl_cert;

static void ssl_client(struct link *l)
{
	link_ssl_wrap_connect(l, "localhost");
	link_write(l, "ok\n", 3, time(0) + 5);
	sleep(30);
}

static void check_ssl(void)
{
	pid_t pid;
	char line[64];

	/* A client that connects and sends nothing: the handshake fails at its stoptime. */
	struct link *l = pair(silent, &pid);
	timestamp_t start = timestamp_monotonic();
	int ok = link_ssl_wrap_accept_stoptime(l, ssl_key, ssl_cert, time(0) + 2);
	double s = seconds_since(start);
	CHECK("ssl: a silent client fails the handshake at its stoptime", ok <= 0 && s >= 1 && s < 3.5);
	link_close(l);
	finish(pid);

	/* The same with an idle timeout and no stoptime. */
	l = pair(silent, &pid);
	link_set_idle_timeout(l, 1);
	start = timestamp_monotonic();
	ok = link_ssl_wrap_accept(l, ssl_key, ssl_cert);
	s = seconds_since(start);
	CHECK("ssl: a silent client fails the handshake at the idle timeout", ok <= 0 && s >= 0.9 && s < 2.5);
	link_close(l);
	finish(pid);

	/* A healthy client completes the handshake and its data arrives. */
	l = pair(ssl_client, &pid);
	link_set_idle_timeout(l, 2);
	ok = link_ssl_wrap_accept_stoptime(l, ssl_key, ssl_cert, time(0) + 5);
	CHECK("ssl: a healthy client completes the handshake", ok > 0);
	CHECK("ssl: and its line arrives", ok > 0 && link_readline(l, line, sizeof(line), time(0) + 5) && !strcmp(line, "ok"));
	/* A read with LINK_NOWAIT on an SSL link with nothing to read returns at once instead of waiting forever. */
	start = timestamp_monotonic();
	ssize_t n = link_read(l, line, 10, LINK_NOWAIT);
	CHECK("ssl: a read with LINK_NOWAIT returns at once", n <= 0 && seconds_since(start) < 0.2);
	/* And with LINK_FOREVER it ends at the idle timeout. */
	start = timestamp_monotonic();
	n = link_read(l, line, 10, LINK_FOREVER);
	s = seconds_since(start);
	CHECK("ssl: a read from a silent peer fails at the idle timeout", n < 0 && s >= 1.9 && s < 3.5);
	link_close(l);
	finish(pid);
}

int main(int argc, char *argv[])
{
	signal(SIGPIPE, SIG_IGN);
	listener = link_serve_address("127.0.0.1", 0);
	if (!listener) {
		printf("FAIL: cannot listen\n");
		return 1;
	}
	check_plain();
	if (argc == 3) {
		ssl_key = argv[1];
		ssl_cert = argv[2];
		check_ssl();
	}
	link_close(listener);
	printf(passed ? "ALL PASSED\n" : "SOME FAILED\n");
	return passed ? 0 : 1;
}
