/* Copyright (C) 2026 The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

/* Checks of link_poll_set: readiness, order and fairness, events that are no longer confirmed, data left in a link's
 * buffer, write interest, removal and closing of ready links, closed peers, timeouts, and many idle links. Given an SSL
 * key and certificate, it also checks data that a read left decrypted inside the SSL object. */

#include "link.h"
#include "timestamp.h"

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

#define PAIRS 200

static struct link *listener;

/* Connect a client to the listener and return the accepted end in server, which the tests watch. */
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

static void send_text(struct link *link, const char *text)
{
	link_write(link, text, strlen(text), time(0) + 10);
}

/* Take every ready link and return how many there were. */
static int drain(struct link_poll_set *set)
{
	int n = 0;
	int revents;
	while (link_poll_set_next(set, &revents, NULL)) {
		n++;
	}
	return n;
}

#define SSL_PAYLOAD 20000

/* An SSL peer writes a line, a payload larger than one TLS record (16 KB), and two more lines in one write, so the
 * second record holds the end of the payload and the lines. A read of exactly the payload leaves the lines decrypted
 * inside the SSL object, where neither the link's buffer nor its socket shows them. */
static int check_ssl(const char *key, const char *cert)
{
	int passed = 1;
	char line[64];
	int revents;
	char addr[LINK_ADDRESS_MAX];
	int port;
	link_address_local(listener, addr, &port);

	pid_t pid = fork();
	if (pid == 0) {
		struct link *client = link_connect("127.0.0.1", port, time(0) + 10);
		if (!client || link_ssl_wrap_connect(client, "localhost") <= 0) {
			_exit(1);
		}
		char *message = malloc(SSL_PAYLOAD + 6);
		memcpy(message, "x\n", 2);
		memset(message + 2, 'p', SSL_PAYLOAD);
		memcpy(message + 2 + SSL_PAYLOAD, "y\nz\n", 4);
		link_write(client, message, SSL_PAYLOAD + 6, time(0) + 10);
		/* Keep the connection open until the other side closes it. */
		link_read(client, line, 1, time(0) + 30);
		_exit(0);
	}

	struct link *server = link_accept(listener, time(0) + 10);
	CHECK("ssl: accept a connection", server != NULL);
	if (!server) {
		kill(pid, SIGKILL);
		waitpid(pid, NULL, 0);
		return 0;
	}
	CHECK("ssl: handshake", link_ssl_wrap_accept(server, key, cert) > 0 && link_using_ssl(server));

	struct link_poll_set *set = link_poll_set_create();
	link_poll_set_add(set, server, LINK_READ, NULL);
	CHECK("ssl: the link is ready", link_poll_set_wait(set, 5000) == 1 && link_poll_set_next(set, &revents, NULL) == server);
	CHECK("ssl: read the first line", link_readline(server, line, sizeof(line), time(0) + 10) && !strcmp(line, "x"));
	char *payload = malloc(SSL_PAYLOAD);
	CHECK("ssl: read the payload", link_read(server, payload, SSL_PAYLOAD, time(0) + 10) == SSL_PAYLOAD && payload[SSL_PAYLOAD - 1] == 'p');
	free(payload);

	CHECK("ssl: data inside the SSL object is not an empty buffer", !link_buffer_empty(server));
	timestamp_t start = timestamp_get();
	CHECK("ssl: data inside the SSL object is ready in the set", link_poll_set_wait(set, 2000) == 1);
	CHECK("ssl: a wait with data inside the SSL object does not sleep", timestamp_get() - start < 100000);
	CHECK("ssl: the link is readable", link_poll_set_next(set, &revents, NULL) == server && revents == LINK_READ);
	struct link_info info = {.link = server, .events = LINK_READ};
	start = timestamp_get();
	CHECK("ssl: link_poll reports data inside the SSL object", link_poll(&info, 1, 2000) == 1 && (info.revents & LINK_READ));
	CHECK("ssl: link_poll does not sleep", timestamp_get() - start < 100000);
	start = timestamp_get();
	CHECK("ssl: link_usleep reports data inside the SSL object without sleeping", link_usleep(server, 2000000, 1, 0) && timestamp_get() - start < 100000);
	CHECK("ssl: read the lines left inside the SSL object", link_readline(server, line, sizeof(line), time(0) + 10) && !strcmp(line, "y") && link_readline(server, line, sizeof(line), time(0) + 10) && !strcmp(line, "z"));
	CHECK("ssl: nothing is left", link_buffer_empty(server) && link_poll_set_wait(set, 0) == 0);

	link_poll_set_delete(set);
	link_close(server);
	int status;
	waitpid(pid, &status, 0);
	CHECK("ssl: the peer wrote everything", WIFEXITED(status) && WEXITSTATUS(status) == 0);
	return passed;
}

int main(int argc, char **argv)
{
	int passed = 1;
	char line[64];
	int revents;
	void *data;

	listener = link_serve_address("127.0.0.1", 0);
	if (!listener) {
		printf("FAIL: cannot listen\n");
		return 1;
	}

	struct link_poll_set *set = link_poll_set_create();
	CHECK("create a set", set != NULL);
	CHECK("an empty set has nothing ready", link_poll_set_wait(set, 0) == 0);

	struct link *a, *b, *c;
	struct link *ca = connect_pair(&a);
	struct link *cb = connect_pair(&b);
	struct link *cc = connect_pair(&c);
	CHECK("connect three links", ca && cb && cc && a && b && c);

	CHECK("add links", link_poll_set_add(set, a, LINK_READ, "a") && link_poll_set_add(set, b, LINK_READ, "b") && link_poll_set_add(set, c, LINK_READ, "c"));
	struct link_poll_set *other = link_poll_set_create();
	CHECK("a link in another set is refused", !link_poll_set_add(other, a, LINK_READ, NULL));
	link_poll_set_delete(other);
	CHECK("idle links are not ready", link_poll_set_wait(set, 0) == 0 && link_poll_set_next(set, &revents, NULL) == NULL);

	timestamp_t start = timestamp_get();
	CHECK("a wait without activity returns nothing", link_poll_set_wait(set, 200) == 0);
	CHECK("a wait without activity sleeps", timestamp_get() - start >= 150000);

	/* Fairness: a link that was not taken comes before links that became ready later. */
	send_text(cb, "b1\n");
	CHECK("one ready link", link_poll_set_wait(set, 1000) == 1);
	send_text(ca, "a1\n");
	CHECK("a link not taken stays ready", link_poll_set_wait(set, 1000) == 2);
	struct link *first = link_poll_set_next(set, &revents, &data);
	CHECK("the earlier ready link comes first", first == b && revents == LINK_READ && !strcmp(data, "b"));
	link_readline(b, line, sizeof(line), time(0) + 10);
	send_text(cb, "b2\n");
	CHECK("both links ready again", link_poll_set_wait(set, 1000) == 2);
	first = link_poll_set_next(set, &revents, &data);
	CHECK("the link that was not served comes before the one that was", first == a && !strcmp(data, "a"));
	link_readline(a, line, sizeof(line), time(0) + 10);
	first = link_poll_set_next(set, &revents, &data);
	CHECK("then the served link", first == b);
	link_readline(b, line, sizeof(line), time(0) + 10);
	CHECK("nothing is left", link_poll_set_next(set, &revents, NULL) == NULL && link_poll_set_wait(set, 0) == 0);

	/* A link not taken whose data another read consumed is no longer reported. */
	send_text(cc, "c1\n");
	CHECK("c is ready", link_poll_set_wait(set, 1000) == 1);
	link_readline(c, line, sizeof(line), time(0) + 10);
	CHECK("c is dropped once its data was read elsewhere", link_poll_set_wait(set, 0) == 0);

	/* An urgent link comes ahead of links that became ready before it, and only it is taken by next_urgent. */
	send_text(ca, "a3\n");
	send_text(cb, "b3\n");
	CHECK("a and b are ready", link_poll_set_wait(set, 1000) == 2);
	send_text(cc, "c3\n");
	CHECK("mark c urgent", link_poll_set_urgent(set, c, 1));
	CHECK("c is ready too", link_poll_set_wait(set, 1000) == 3);
	first = link_poll_set_next_urgent(set, &revents, &data);
	CHECK("the urgent link comes first", first == c && revents == LINK_READ && !strcmp(data, "c"));
	CHECK("no other urgent link", link_poll_set_next_urgent(set, &revents, NULL) == NULL);
	link_readline(c, line, sizeof(line), time(0) + 10);
	send_text(cc, "c4\n");
	CHECK("all three are ready again", link_poll_set_wait(set, 1000) == 3);
	first = link_poll_set_next(set, &revents, &data);
	CHECK("next takes the urgent link first, though it was served", first == c);
	link_readline(c, line, sizeof(line), time(0) + 10);
	CHECK("making a ready link urgent moves it ahead", link_poll_set_urgent(set, b, 1) && link_poll_set_next(set, &revents, NULL) == b);
	link_readline(b, line, sizeof(line), time(0) + 10);
	CHECK("then the ordinary link", link_poll_set_next(set, &revents, NULL) == a);
	link_readline(a, line, sizeof(line), time(0) + 10);
	CHECK("make b and c ordinary", link_poll_set_urgent(set, b, 0) && link_poll_set_urgent(set, c, 0));
	CHECK("nothing is left after the urgent links", link_poll_set_next(set, &revents, NULL) == NULL && link_poll_set_wait(set, 0) == 0);

	/* Data that a read left in the buffer is reported although the socket holds nothing. */
	send_text(ca, "x\ny\n");
	link_poll_set_wait(set, 1000);
	link_poll_set_next(set, &revents, NULL);
	link_readline(a, line, sizeof(line), time(0) + 10);
	start = timestamp_get();
	CHECK("buffered data of a taken link is ready", link_poll_set_wait(set, 2000) == 1);
	CHECK("a wait with buffered data does not sleep", timestamp_get() - start < 100000);
	first = link_poll_set_next(set, &revents, NULL);
	CHECK("the buffered link is readable", first == a && revents == LINK_READ);
	link_readline(a, line, sizeof(line), time(0) + 10);
	CHECK("the buffer is empty again", !strcmp(line, "y") && link_poll_set_wait(set, 0) == 0);

	/* A link made ready only by its buffer stays ready while a caller does not take it, as when a step's budget
	 * expires before the link is reached. */
	send_text(ca, "s\nt\n");
	link_poll_set_wait(set, 1000);
	link_poll_set_next(set, &revents, NULL);
	link_readline(a, line, sizeof(line), time(0) + 10);
	CHECK("a buffered link is ready", link_poll_set_wait(set, 0) == 1);
	CHECK("a buffered link not taken is still ready in the next wait", link_poll_set_wait(set, 0) == 1);
	CHECK("and in the wait after that", link_poll_set_wait(set, 0) == 1 && link_poll_set_next(set, &revents, NULL) == a);
	link_readline(a, line, sizeof(line), time(0) + 10);
	CHECK("the buffered data is read", !strcmp(line, "t") && link_poll_set_wait(set, 0) == 0);

	send_text(cb, "u\nv\n");
	link_poll_set_wait(set, 1000);
	link_readline(b, line, sizeof(line), time(0) + 10);
	CHECK("buffered data left by a read of a link not taken is ready", link_poll_set_wait(set, 0) == 1 && link_poll_set_next(set, &revents, NULL) == b);
	link_readline(b, line, sizeof(line), time(0) + 10);
	link_poll_set_remove(set, b);
	send_text(cb, "p\nq\n");
	link_readline(b, line, sizeof(line), time(0) + 10);
	link_poll_set_add(set, b, LINK_READ, "b");
	CHECK("a link added with buffered data is ready", link_poll_set_wait(set, 0) == 1 && link_poll_set_next(set, &revents, NULL) == b);
	link_readline(b, line, sizeof(line), time(0) + 10);

	/* Write interest. */
	CHECK("add write interest", link_poll_set_modify(set, c, LINK_READ | LINK_WRITE));
	CHECK("a link with room is writable", link_poll_set_wait(set, 1000) == 1);
	CHECK("take the write event", link_poll_set_take(set, c, LINK_WRITE) == LINK_WRITE);
	CHECK("no event is left after the take", link_poll_set_next(set, &revents, NULL) == NULL);
	send_text(cc, "c2\n");
	link_poll_set_wait(set, 1000);
	CHECK("take only the write event", link_poll_set_take(set, c, LINK_WRITE) == LINK_WRITE);
	first = link_poll_set_next(set, &revents, NULL);
	CHECK("the read event is left", first == c && revents == LINK_READ);
	link_readline(c, line, sizeof(line), time(0) + 10);
	link_poll_set_wait(set, 0);
	CHECK("dropping write interest drops a pending write event", link_poll_set_modify(set, c, LINK_READ) && link_poll_set_next(set, &revents, NULL) == NULL);
	CHECK("a take of a link not ready finds nothing", link_poll_set_take(set, c, LINK_READ | LINK_WRITE) == 0);

	/* Removing or closing a ready link takes it out of the ready links. */
	send_text(ca, "a2\n");
	send_text(cb, "b3\n");
	CHECK("two links ready", link_poll_set_wait(set, 1000) == 2);
	link_poll_set_remove(set, a);
	link_close(b);
	b = NULL;
	CHECK("removed and closed links are not returned", link_poll_set_next(set, &revents, NULL) == NULL);
	CHECK("a removed link can join again", link_poll_set_add(set, a, LINK_READ, "a") && link_poll_set_wait(set, 0) == 1 && link_poll_set_next(set, &revents, NULL) == a);
	link_readline(a, line, sizeof(line), time(0) + 10);

	/* A closed peer is reported readable. */
	link_close(cc);
	CHECK("a closed peer makes its link ready", link_poll_set_wait(set, 1000) == 1);
	first = link_poll_set_next(set, &revents, NULL);
	CHECK("a closed peer is readable", first == c && (revents & LINK_READ) && link_read(c, line, 1, time(0) + 1) == 0);
	link_close(c);

	/* Many idle links cost nothing, and only active ones are reported. */
	struct link *servers[PAIRS], *clients[PAIRS];
	int connected = 1;
	for (int i = 0; i < PAIRS; i++) {
		clients[i] = connect_pair(&servers[i]);
		connected = connected && clients[i] && servers[i] && link_poll_set_add(set, servers[i], LINK_READ, &servers[i]);
	}
	CHECK("watch many links", connected);
	CHECK("many idle links are not ready", link_poll_set_wait(set, 0) == 0);
	send_text(clients[7], "1\n");
	send_text(clients[PAIRS / 2], "1\n");
	send_text(clients[PAIRS - 1], "1\n");
	timestamp_t wait_start = timestamp_get();
	while (link_poll_set_wait(set, 1000) < 3 && timestamp_get() - wait_start < 5000000) {
	}
	int found = 0;
	while ((first = link_poll_set_next(set, &revents, &data))) {
		struct link **slot = data;
		found += (*slot == first) && (first == servers[7] || first == servers[PAIRS / 2] || first == servers[PAIRS - 1]);
		link_readline(first, line, sizeof(line), time(0) + 10);
	}
	CHECK("only the active links are ready", found == 3 && link_poll_set_wait(set, 0) == 0);
	for (int i = 0; i < PAIRS; i += 2) {
		link_close(servers[i]);
		servers[i] = NULL;
	}
	send_text(clients[PAIRS - 1], "1\n");
	CHECK("closing half of the links keeps the rest watched", link_poll_set_wait(set, 1000) == 1 && link_poll_set_next(set, &revents, NULL) == servers[PAIRS - 1]);
	CHECK("drain", drain(set) == 0);

	/* Deleting the set leaves its links open. */
	link_poll_set_delete(set);
	send_text(clients[1], "z\n");
	CHECK("links outlive their set", link_readline(servers[1], line, sizeof(line), time(0) + 10) && !strcmp(line, "z"));
	for (int i = 0; i < PAIRS; i++) {
		link_close(servers[i]);
		link_close(clients[i]);
	}
	link_close(a);
	link_close(ca);
	link_close(cb);

	if (argc == 3) {
		passed = check_ssl(argv[1], argv[2]) && passed;
	}
	link_close(listener);

	printf("%s\n", passed ? "ALL PASSED" : "SOME FAILED");
	return passed ? 0 : 1;
}

/* vim: set noexpandtab tabstop=8: */
