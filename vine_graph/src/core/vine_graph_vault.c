/*
Copyright (C) 2026- The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

#include "vine_graph_vault.h"

#include "debug.h"
#include "full_io.h"
#include "hash_table.h"
#include "itable.h"
#include "link.h"
#include "list.h"
#include "macros.h"
#include "set.h"
#include "stringtools.h"
#include "xxmalloc.h"

#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

/* Copies on their way at once, over connections of the vault and over those of the workers. */
#define VAULT_RECEIVES 64
#define VAULT_FETCHES 256

/* Threads, which leaves at least half of them to send files while the others receive. They start on demand. */
#define VAULT_THREADS 128

/* How often workers are asked for a file that did not arrive, and the seconds between two looks at them. */
#define VAULT_ATTEMPTS 3
#define VAULT_ASK_SECONDS 1

/* Microseconds until the next try after a connection could not be accepted. */
#define VAULT_ACCEPT_PAUSE 100000

/* The error of a file whose size is not the one that its worker told the manager, as when a process that its task left
 * behind wrote more. Another try would end the same way. */
#define VAULT_OTHER_SIZE EMSGSIZE

/* A transfer may take as long as it takes at this many bytes per second, and at least this many seconds. */
#define VAULT_SLOWEST_RATE 1048576
#define VAULT_TRANSFER_SECONDS 60

#define VAULT_TOKEN_LENGTH 32

typedef enum {
	COPY_FETCHING,	/* Comes over the connection of a worker. */
	COPY_ASKED,	/* A worker was asked to connect. */
	COPY_RECEIVING, /* A thread receives it. */
	COPY_ENDED,	/* The thread is done, and the manager thread has not seen it yet. */
	COPY_STORED,
} copy_state_t;

struct copy {
	struct vine_file *file;
	copy_state_t state;
	char token[VAULT_TOKEN_LENGTH + 1]; /* Secret path of the url. */
	char *url;
	char *path;	   /* Copy on disk, or NULL for one in memory. */
	char *saved;	   /* File that a copy in memory was also written to, or NULL. */
	int named;	   /* The file stays when a vault that keeps files is deleted. */
	int adopted;	   /* The path belongs to the caller. */
	int64_t size;	   /* Reserved from the request on. */
	int attempts;	   /* How often a worker was asked, or zero if no request for the copy is open. */
	int mode;	   /* Unix mode bits that the worker named, or zero. */
	int error;	   /* Why a thread failed, or zero. */
	int removed;	   /* The manager thread forgot it, so the receiving thread passes it on to be deleted. */
	struct link *link; /* The connection while COPY_RECEIVING. */
};

struct vine_graph_vault {
	struct vine_manager *manager;
	char *directory;
	struct link *listener;
	int port;
	uint64_t next_id;
	int write_failure_noticed;
	int save_error; /* Why the last write of a small file failed, or zero, which the thread that writes sets atomically. */

	/* Only for the manager thread. */
	struct itable *copies; /* vine_file address -> copy. */
	struct list *fetching; /* COPY_FETCHING. */
	struct list *asked;    /* COPY_ASKED, COPY_RECEIVING, and COPY_ENDED. */
	int unchecked;	       /* Files in the list fetching still to look at in this round. */
	time_t next_ask;       /* When to look at the list asked. */
	int64_t limit, memory_limit;
	struct vine_graph_vault_stats stats; /* Without reserved, which the threads change. */

	pthread_mutex_t lock;	   /* Guards everything below, and state, error, removed, and link of each copy. */
	struct hash_table *tokens; /* Token -> copy on disk. */
	struct set *links;	   /* Connections being served. */
	struct list *ended;	   /* COPY_ENDED. */
	struct list *jobs;	   /* For the thread that deletes files. */
	int64_t reserved;
	int stopping;
	int threads, idle_threads;
	int deleter_started;
	pthread_t deleter;
	pthread_cond_t stopped; /* A thread ended. */
	pthread_cond_t work;	/* There is a job. */
};

struct job {
	void (*function)(void *, void *);
	void *first, *second;
};

/* Threads must not take the signals of the program. */

static int start_thread(pthread_t *thread, void *(*function)(void *), void *argument)
{
	sigset_t all, old;
	sigfillset(&all);
	pthread_sigmask(SIG_SETMASK, &all, &old);
	int result = pthread_create(thread, NULL, function, argument);
	pthread_sigmask(SIG_SETMASK, &old, NULL);
	return result == 0;
}

static void copy_delete(struct copy *c)
{
	free(c->url);
	free(c->path);
	free(c->saved);
	free(c);
}

/* An unlink can wait for the disk, so a thread of its own does it. */

static void *delete_files(void *argument)
{
	struct vine_graph_vault *v = argument;

	pthread_mutex_lock(&v->lock);
	while (1) {
		struct job *job = list_pop_head(v->jobs);
		if (job) {
			pthread_mutex_unlock(&v->lock);
			job->function(job->first, job->second);
			free(job);
			pthread_mutex_lock(&v->lock);
		} else if (v->stopping && !v->threads) {
			/* A thread that still receives a file may pass on another job. */
			break;
		} else {
			pthread_cond_wait(&v->work, &v->lock);
		}
	}
	pthread_mutex_unlock(&v->lock);

	return NULL;
}

/* Pass a job on, with the lock held. */

static void add_job(struct vine_graph_vault *v, void (*function)(void *, void *), void *first, void *second)
{
	struct job *job = xxmalloc(sizeof(*job));
	job->function = function;
	job->first = first;
	job->second = second;
	if (!v->deleter_started) {
		v->deleter_started = start_thread(&v->deleter, delete_files, v);
	}
	list_push_tail(v->jobs, job);
	pthread_cond_signal(&v->work);
}

void vine_graph_vault_run(struct vine_graph_vault *v, void (*function)(void *, void *), void *first, void *second)
{
	pthread_mutex_lock(&v->lock);
	add_job(v, function, first, second);
	pthread_mutex_unlock(&v->lock);
}

/* The size of a file stays reserved until it is gone. */

static void delete_copy(void *vault, void *copy)
{
	struct vine_graph_vault *v = vault;
	struct copy *c = copy;
	unlink(c->path ? c->path : c->saved);
	pthread_mutex_lock(&v->lock);
	v->reserved -= c->size;
	pthread_mutex_unlock(&v->lock);
	copy_delete(c);
}

static time_t transfer_stoptime(int64_t size)
{
	return time(0) + MAX(VAULT_TRANSFER_SECONDS, size / VAULT_SLOWEST_RATE);
}

static void reply(struct link *l, const char *status, int64_t length)
{
	link_printf(l, time(0) + VAULT_TRANSFER_SECONDS, "HTTP/1.1 %s\r\nContent-Length: %" PRId64 "\r\nConnection: close\r\n\r\n", status, length);
}

/* Receive a file under a temporary name, and rename it once it is complete. Return zero or an error number. */

static int receive_file(struct copy *c, struct link *l)
{
	char *temporary = string_format("%s.part", c->path);
	int error = 0;

	int fd = open(temporary, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0600);
	if (fd < 0) {
		error = errno;
	} else {
		errno = 0;
		int64_t actual = link_stream_to_fd(l, fd, c->size, transfer_stoptime(c->size));
		if (actual != c->size) {
			/* The result is negative for an error of the disk. */
			error = actual < 0 && errno ? errno : ECONNRESET;
		}
		if (c->mode) {
			fchmod(fd, (c->mode | 0600) & 0777);
		}
		/* Some file systems report a full disk only here. */
		if (close(fd) < 0 && !error) {
			error = errno;
		}
		if (!error && rename(temporary, c->path) < 0) {
			error = errno;
		}
		if (error) {
			unlink(temporary);
		}
	}

	free(temporary);
	return error;
}

static void handle_put(struct vine_graph_vault *v, struct link *l, const char *token, int64_t length, int mode, int expect_continue)
{
	pthread_mutex_lock(&v->lock);
	struct copy *c = hash_table_lookup(v->tokens, token);
	if (c && c->state == COPY_ASKED) {
		c->state = COPY_RECEIVING;
		c->link = l;
		c->mode = mode;
	} else {
		c = NULL;
	}
	pthread_mutex_unlock(&v->lock);

	if (!c) {
		reply(l, "404 Not Found", 0);
		return;
	}

	int error = VAULT_OTHER_SIZE;
	if (length == c->size) {
		if (expect_continue) {
			link_printf(l, time(0) + VAULT_TRANSFER_SECONDS, "HTTP/1.1 100 Continue\r\n\r\n");
		}
		error = receive_file(c, l);
	}

	pthread_mutex_lock(&v->lock);
	c->link = NULL;
	c->error = error;
	c->state = COPY_ENDED;
	if (c->removed) {
		add_job(v, delete_copy, v, c);
	} else {
		list_push_tail(v->ended, c);
	}
	pthread_mutex_unlock(&v->lock);

	reply(l, error ? "500 Internal Server Error" : "201 Created", 0);
	vine_wake(v->manager);
}

static void handle_get(struct vine_graph_vault *v, struct link *l, const char *token)
{
	int fd = -1;
	int64_t size = 0;

	/* The open file stays readable if the copy is deleted meanwhile. */
	pthread_mutex_lock(&v->lock);
	struct copy *c = hash_table_lookup(v->tokens, token);
	if (c && c->state == COPY_STORED) {
		fd = open(c->path, O_RDONLY | O_CLOEXEC);
		size = c->size;
	}
	pthread_mutex_unlock(&v->lock);

	/* A file of the caller may have been replaced, and a part of the new one would look whole to the worker. */
	struct stat info;
	if (fd >= 0 && (fstat(fd, &info) < 0 || info.st_size != size)) {
		close(fd);
		fd = -1;
	}

	if (fd < 0) {
		reply(l, "404 Not Found", 0);
		return;
	}

	reply(l, "200 OK", size);
	link_stream_from_fd(l, fd, size, transfer_stoptime(size));
	close(fd);
}

/* Serve one http request. */

static void serve(struct vine_graph_vault *v, struct link *l)
{
	char line[4096];
	char method[8], token[VAULT_TOKEN_LENGTH + 1];
	int64_t length = -1;
	int mode = 0;
	int expect_continue = 0;
	time_t stoptime = time(0) + VAULT_TRANSFER_SECONDS;

	if (!link_readline(l, line, sizeof(line), stoptime) || sscanf(line, "%7s /%32[0-9a-f] HTTP/1.", method, token) != 2) {
		return;
	}

	do {
		if (!link_readline(l, line, sizeof(line), stoptime)) {
			return;
		}
		if (!strncasecmp(line, "Content-Length:", 15)) {
			length = strtoll(line + 15, NULL, 10);
		} else if (!strncasecmp(line, "File-Mode:", 10)) {
			mode = strtol(line + 10, NULL, 8);
		} else if (!strncasecmp(line, "Expect: 100-continue", 20)) {
			expect_continue = 1;
		}
	} while (line[0] && line[0] != '\r');

	if (!strcmp(method, "PUT")) {
		handle_put(v, l, token, length, mode, expect_continue);
	} else if (!strcmp(method, "GET")) {
		handle_get(v, l, token);
	}
}

/* Without this, a connection from a host that vanished would last until its stoptime. */

static void detect_lost_host(struct link *l)
{
	link_keepalive(l, 1);
#ifdef TCP_KEEPIDLE
	int idle = 60, interval = 15, count = 4;
	setsockopt(link_fd(l), IPPROTO_TCP, TCP_KEEPIDLE, &idle, sizeof(idle));
	setsockopt(link_fd(l), IPPROTO_TCP, TCP_KEEPINTVL, &interval, sizeof(interval));
	setsockopt(link_fd(l), IPPROTO_TCP, TCP_KEEPCNT, &count, sizeof(count));
#endif
}

/* Each thread accepts and serves one connection after the other. The last idle one starts another before it serves. */

static void *serve_connections(void *argument)
{
	struct vine_graph_vault *v = argument;

	pthread_mutex_lock(&v->lock);
	while (!v->stopping) {
		v->idle_threads++;
		pthread_mutex_unlock(&v->lock);

		struct link *l = link_accept(v->listener, LINK_NOWAIT);
		if (!l && errno != EAGAIN && errno != EWOULDBLOCK) {
			/* Without a free file descriptor each try fails at once. */
			usleep(VAULT_ACCEPT_PAUSE);
		}

		pthread_mutex_lock(&v->lock);
		v->idle_threads--;
		if (l && !v->stopping && !v->idle_threads && v->threads < VAULT_THREADS) {
			pthread_t thread;
			if (start_thread(&thread, serve_connections, v)) {
				pthread_detach(thread);
				v->threads++;
			}
		}
		if (l) {
			set_insert(v->links, l);
			int stopping = v->stopping;
			pthread_mutex_unlock(&v->lock);
			if (!stopping) {
				fcntl(link_fd(l), F_SETFD, FD_CLOEXEC);
				detect_lost_host(l);
				serve(v, l);
			}
			pthread_mutex_lock(&v->lock);
			set_remove(v->links, l);
			pthread_mutex_unlock(&v->lock);
			link_close(l);
			pthread_mutex_lock(&v->lock);
		}
	}
	v->threads--;
	pthread_cond_signal(&v->stopped);
	pthread_mutex_unlock(&v->lock);

	return NULL;
}

static struct link *listen_in_range(int low, int high)
{
	struct link *l = link_serve_range(low, high);
	if (!l) {
		l = link_serve_address(0, 0);
		if (l) {
			char address[LINK_ADDRESS_MAX];
			int port;
			link_address_local(l, address, &port);
			debug(D_NOTICE | D_VINE, "the port range has no free port for the copies of outputs, so workers must reach port %d", port);
		}
	}
	if (l) {
		/* Many workers can connect at once. Idle threads wait inside of accept(), which wakes one of them for each
		 * connection, and look every second whether the vault stops. */
		struct timeval second = {1, 0};
		listen(link_fd(l), 1024);
		link_nonblocking(l, 0);
		setsockopt(link_fd(l), SOL_SOCKET, SO_RCVTIMEO, &second, sizeof(second));
	}
	return l;
}

struct vine_graph_vault *vine_graph_vault_create(struct vine_manager *m, const char *directory, int low_port, int high_port)
{
	struct link *listener = listen_in_range(low_port, high_port);
	if (!listener) {
		debug(D_NOTICE | D_VINE, "cannot listen for the copies of outputs: %s", strerror(errno));
		return NULL;
	}

	struct vine_graph_vault *v = xxcalloc(1, sizeof(*v));
	char address[LINK_ADDRESS_MAX];
	link_address_local(listener, address, &v->port);
	v->manager = m;
	v->directory = xxstrdup(directory);
	v->listener = listener;
	v->copies = itable_create(0);
	v->fetching = list_create();
	v->asked = list_create();
	v->tokens = hash_table_create(0, 0);
	v->links = set_create(0);
	v->ended = list_create();
	v->jobs = list_create();
	pthread_mutex_init(&v->lock, NULL);
	pthread_cond_init(&v->stopped, NULL);
	pthread_cond_init(&v->work, NULL);

	pthread_t thread;
	v->threads = 1;
	if (!start_thread(&thread, serve_connections, v)) {
		debug(D_NOTICE | D_VINE, "cannot start a thread for the copies of outputs");
		v->threads = 0;
		vine_graph_vault_delete(v);
		return NULL;
	}
	pthread_detach(thread);

	return v;
}

void vine_graph_vault_set_limits(struct vine_graph_vault *v, int64_t bytes, int64_t memory_bytes)
{
	v->limit = bytes;
	v->memory_limit = memory_bytes;
}

static struct copy *copy_create(struct vine_graph_vault *v, struct vine_file *f, int64_t size)
{
	struct copy *c = xxcalloc(1, sizeof(*c));
	c->file = f;
	c->size = size;
	itable_insert(v->copies, (uintptr_t)f, c);
	return c;
}

/* Give a copy a url, and so make it visible to the threads. Return true on success. */

static int copy_publish(struct vine_graph_vault *v, struct copy *c, copy_state_t state)
{
	unsigned char bytes[VAULT_TOKEN_LENGTH / 2];
	int fd = open("/dev/urandom", O_RDONLY | O_CLOEXEC);
	int result = fd >= 0 && full_read(fd, bytes, sizeof(bytes)) == sizeof(bytes);
	if (fd >= 0) {
		close(fd);
	}
	if (!result) {
		return 0;
	}

	for (size_t i = 0; i < sizeof(bytes); i++) {
		sprintf(c->token + 2 * i, "%02x", bytes[i]);
	}
	c->url = string_format("http://:%d/%s", v->port, c->token);

	pthread_mutex_lock(&v->lock);
	c->state = state;
	hash_table_insert(v->tokens, c->token, c);
	pthread_mutex_unlock(&v->lock);

	return 1;
}

/* Take back the url of a copy, unless a thread received it meanwhile. */

static int copy_withdraw(struct vine_graph_vault *v, struct copy *c)
{
	pthread_mutex_lock(&v->lock);
	int result = c->state == COPY_ASKED;
	if (result) {
		hash_table_remove(v->tokens, c->token);
	}
	pthread_mutex_unlock(&v->lock);
	return result;
}

static int64_t room_in_use(struct vine_graph_vault *v)
{
	pthread_mutex_lock(&v->lock);
	int64_t result = v->reserved + v->stats.bytes;
	pthread_mutex_unlock(&v->lock);
	return result;
}

static void reserve(struct vine_graph_vault *v, int64_t size)
{
	pthread_mutex_lock(&v->lock);
	v->reserved += size;
	pthread_mutex_unlock(&v->lock);
}

/* The name of a file tells what it holds, and how large it is if it is complete. */

static char *new_path(struct vine_graph_vault *v, const char *name, int64_t size)
{
	uint64_t id = v->next_id++;
	return name ? string_format("%s/%s.%" PRIu64 ".%" PRId64, v->directory, name, id, size) : string_format("%s/%" PRIu64, v->directory, id);
}

/* Count a complete copy, or one that is no longer used. */

static void count_stored(struct vine_graph_vault *v, struct copy *c, int sign)
{
	v->stats.entries += sign;
	if (!c->adopted) {
		v->stats.bytes += sign * c->size;
	}
	if (!c->path) {
		v->stats.memory_entries += sign;
		v->stats.memory_bytes += sign * c->size;
	}
}

vine_graph_vault_answer_t vine_graph_vault_request(struct vine_graph_vault *v, struct vine_file *f, int required, const char *name)
{
	struct copy *c = itable_lookup(v->copies, (uintptr_t)f);
	if (c) {
		return VINE_GRAPH_VAULT_PRESENT;
	}

	int64_t size = vine_file_size(f);
	if (!required && v->limit && room_in_use(v) + size > v->limit) {
		return VINE_GRAPH_VAULT_FULL;
	}

	int small = size <= VINE_GRAPH_VAULT_SMALL_FILE && (required || v->stats.memory_bytes + size <= v->memory_limit);
	if (list_size(small ? v->fetching : v->asked) >= (small ? VAULT_FETCHES : VAULT_RECEIVES)) {
		return VINE_GRAPH_VAULT_BUSY;
	}

	c = copy_create(v, f, size);
	reserve(v, size);

	int asked;
	if (small) {
		c->state = COPY_FETCHING;
		asked = vine_fetch_file_async(v->manager, f);
	} else {
		c->path = new_path(v, name, size);
		c->named = name != NULL;
		asked = copy_publish(v, c, COPY_ASKED) && vine_temp_send(v->manager, f, c->url);
	}
	if (!asked) {
		vine_graph_vault_remove(v, f);
		return VINE_GRAPH_VAULT_NO_SOURCE;
	}

	c->attempts = 1;
	list_push_tail(small ? v->fetching : v->asked, c);
	v->stats.requests++;
	v->stats.admitted++;
	debug(D_VINE, "vault asks for %s of %" PRId64 " bytes%s", vine_file_cached_name(f), size, required ? ", which the program reads" : "");

	return VINE_GRAPH_VAULT_ADMITTED;
}

/* End the request for a copy, and return the file. */

static struct vine_file *end_request(struct vine_graph_vault *v, struct copy *c, vine_graph_vault_result_t outcome, vine_graph_vault_result_t *result)
{
	struct vine_file *f = c->file;

	c->attempts = 0;
	v->stats.requests--;

	if (outcome == VINE_GRAPH_VAULT_STORED && c->path && !vine_temp_set_source(v->manager, f, c->url)) {
		outcome = VINE_GRAPH_VAULT_FAILED;
	}

	if (outcome == VINE_GRAPH_VAULT_STORED) {
		if (c->mode) {
			vine_file_set_mode(f, c->mode);
		}
		pthread_mutex_lock(&v->lock);
		c->state = COPY_STORED;
		pthread_mutex_unlock(&v->lock);
		v->stats.stored++;
		reserve(v, -c->size);
		count_stored(v, c, 1);
		debug(D_VINE, "vault stored %s", vine_file_cached_name(f));
	} else {
		v->stats.failed++;
		debug(D_VINE, "vault did not get %s", vine_file_cached_name(f));
		vine_graph_vault_remove(v, f);
	}

	*result = outcome;
	return f;
}

struct vine_file *vine_graph_vault_next(struct vine_graph_vault *v, vine_graph_vault_result_t *result)
{
	struct copy *c;

	/* Files that a thread received. */
	pthread_mutex_lock(&v->lock);
	c = list_pop_head(v->ended);
	pthread_mutex_unlock(&v->lock);
	if (c) {
		list_remove(v->asked, c);
		if (c->error) {
			debug(D_VINE, "could not store a copy of %" PRId64 " bytes in %s: %s", c->size, v->directory, strerror(c->error));
			if (c->error == VAULT_OTHER_SIZE) {
				return end_request(v, c, VINE_GRAPH_VAULT_UNSENDABLE, result);
			}
			if (c->error != ECONNRESET && !v->write_failure_noticed) {
				v->write_failure_noticed = 1;
				debug(D_NOTICE | D_VINE, "could not store the copy of an output in %s: %s", v->directory, strerror(c->error));
			}
		}
		return end_request(v, c, c->error ? VINE_GRAPH_VAULT_FAILED : VINE_GRAPH_VAULT_STORED, result);
	}

	/* Small files, each once in a round. The call does nothing while a file is on its way. */
	while (v->unchecked > 0 && (c = list_pop_head(v->fetching))) {
		v->unchecked--;
		int asked = vine_fetch_file_async(v->manager, c->file);
		if (vine_file_contents(c->file)) {
			/* The file may have changed since its worker told the size. */
			int64_t size = vine_file_size(c->file);
			reserve(v, size - c->size);
			c->size = size;
			return end_request(v, c, VINE_GRAPH_VAULT_STORED, result);
		} else if (!asked) {
			return end_request(v, c, VINE_GRAPH_VAULT_FAILED, result);
		} else if (asked > 1 && ++c->attempts > VAULT_ATTEMPTS) {
			return end_request(v, c, VINE_GRAPH_VAULT_UNSENDABLE, result);
		}
		list_push_tail(v->fetching, c);
	}
	v->unchecked = list_size(v->fetching);

	/* Files that no thread received yet, because their worker is slow, or lost, or cannot send them. */
	if (time(0) >= v->next_ask) {
		struct copy *silent = NULL;
		vine_graph_vault_result_t outcome = VINE_GRAPH_VAULT_FAILED;
		LIST_ITERATE(v->asked, c)
		{
			pthread_mutex_lock(&v->lock);
			copy_state_t state = c->state;
			pthread_mutex_unlock(&v->lock);
			if (state != COPY_ASKED) {
				continue;
			}
			int asked = vine_temp_send(v->manager, c->file, c->url);
			if (!asked) {
				silent = c;
				break;
			} else if (asked > 1 && ++c->attempts > VAULT_ATTEMPTS) {
				silent = c;
				outcome = VINE_GRAPH_VAULT_UNSENDABLE;
				break;
			}
		}
		if (silent && copy_withdraw(v, silent)) {
			list_remove(v->asked, silent);
			return end_request(v, silent, outcome, result);
		}
		v->next_ask = time(0) + VAULT_ASK_SECONDS;
	}

	return NULL;
}

static int adopt(struct vine_graph_vault *v, struct vine_file *f, const char *path, int adopted)
{
	struct stat info;

	if (itable_lookup(v->copies, (uintptr_t)f) || stat(path, &info) < 0 || !S_ISREG(info.st_mode)) {
		return 0;
	}

	struct copy *c = copy_create(v, f, info.st_size);
	c->path = xxstrdup(path);
	c->adopted = adopted;
	c->named = !adopted;
	if (!copy_publish(v, c, COPY_STORED)) {
		itable_remove(v->copies, (uintptr_t)f);
		copy_delete(c);
		return 0;
	}
	count_stored(v, c, 1);
	if (!vine_temp_set_source(v->manager, f, c->url)) {
		vine_graph_vault_remove(v, f);
		return 0;
	}

	return 1;
}

int vine_graph_vault_adopt(struct vine_graph_vault *v, struct vine_file *f, const char *path)
{
	return adopt(v, f, path, 1);
}

int vine_graph_vault_take(struct vine_graph_vault *v, struct vine_file *f, const char *path)
{
	if (!adopt(v, f, path, 0)) {
		return 0;
	}
	/* Its size was counted with the others that were there. */
	struct copy *c = itable_lookup(v->copies, (uintptr_t)f);
	v->stats.bytes -= c->size;
	return 1;
}

void vine_graph_vault_continue(struct vine_graph_vault *v, uint64_t first, int64_t bytes)
{
	v->next_id = first;
	v->stats.bytes += bytes;
}

static struct copy *lookup_stored(struct vine_graph_vault *v, struct vine_file *f)
{
	struct copy *c = itable_lookup(v->copies, (uintptr_t)f);
	if (!c) {
		return NULL;
	}

	pthread_mutex_lock(&v->lock);
	int stored = c->state == COPY_STORED;
	pthread_mutex_unlock(&v->lock);
	return stored ? c : NULL;
}

int vine_graph_vault_contains(struct vine_graph_vault *v, struct vine_file *f)
{
	return lookup_stored(v, f) != NULL;
}

const char *vine_graph_vault_path(struct vine_graph_vault *v, struct vine_file *f)
{
	struct copy *c = lookup_stored(v, f);
	return c ? c->path : NULL;
}

int vine_graph_vault_lasts(struct vine_graph_vault *v, struct vine_file *f)
{
	struct copy *c = lookup_stored(v, f);
	return c && c->path && (c->adopted || c->named);
}

/* A file that is written in part has not the size that its name says, so it is never used. */

struct small_file {
	char *path;
	int64_t size;
	int mode;
	char data[];
};

static void write_small_file(void *vault, void *file)
{
	struct small_file *s = file;
	struct vine_graph_vault *v = vault;
	errno = 0;
	/* A file of the right size is used, so it has its mode before its contents. */
	int fd = open(s->path, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, (s->mode | 0600) & 0777);
	if (fd < 0 || fchmod(fd, (s->mode | 0600) & 0777) < 0 || full_write(fd, s->data, s->size) != s->size) {
		__atomic_store_n(&v->save_error, errno ? errno : EIO, __ATOMIC_RELAXED);
	}
	if (fd >= 0) {
		close(fd);
	}
	free(s->path);
	free(s);
}

void vine_graph_vault_save(struct vine_graph_vault *v, struct vine_file *f, const char *name, int mode)
{
	struct copy *c = lookup_stored(v, f);
	if (!c || c->path || c->saved) {
		return;
	}
	int error = __atomic_load_n(&v->save_error, __ATOMIC_RELAXED);
	if (error && !v->write_failure_noticed) {
		v->write_failure_noticed = 1;
		debug(D_NOTICE | D_VINE, "could not store an output in %s, so a later run may compute more again: %s", v->directory, strerror(error));
	}

	c->saved = new_path(v, name, c->size);
	c->named = 1;
	/* The contents may be dropped before they are written. */
	struct small_file *s = xxmalloc(sizeof(*s) + c->size);
	s->path = xxstrdup(c->saved);
	s->size = c->size;
	s->mode = mode;
	memcpy(s->data, vine_file_contents(f), c->size);
	vine_graph_vault_run(v, write_small_file, v, s);
}

void vine_graph_vault_leave(struct vine_graph_vault *v, struct vine_file *f)
{
	struct copy *c = lookup_stored(v, f);
	/* The file still takes its room. */
	if (c && c->path) {
		c->adopted = 1;
	} else if (c && c->saved) {
		v->stats.bytes += c->size;
		free(c->saved);
		c->saved = NULL;
	}
}

void vine_graph_vault_remove(struct vine_graph_vault *v, struct vine_file *f)
{
	struct copy *c = itable_remove(v->copies, (uintptr_t)f);
	if (!c) {
		return;
	}

	int on_disk = c->path != NULL;
	if (c->attempts) {
		debug(D_VINE, "vault gives up %s", vine_file_cached_name(f));
		v->stats.requests--;
		v->stats.removed++;
		list_remove(on_disk ? v->asked : v->fetching, c);
	}

	/* One section decides who deletes the copy, because a thread can end its receive at any time. Without the token no
	 * thread begins to use the copy. */
	pthread_mutex_lock(&v->lock);
	if (on_disk) {
		hash_table_remove(v->tokens, c->token);
	}
	if (c->state == COPY_RECEIVING) {
		c->removed = 1;
		shutdown(link_fd(c->link), SHUT_RDWR);
	} else {
		list_remove(v->ended, c);
		if (c->state == COPY_STORED) {
			count_stored(v, c, -1);
			v->reserved += c->adopted ? 0 : c->size;
		}
		if ((c->saved || on_disk) && !c->adopted && c->state != COPY_ASKED) {
			add_job(v, delete_copy, v, c);
		} else {
			v->reserved -= c->adopted ? 0 : c->size;
			copy_delete(c);
		}
	}
	pthread_mutex_unlock(&v->lock);

	if (on_disk) {
		vine_temp_set_source(v->manager, f, NULL);
	} else {
		vine_file_drop_contents(f);
	}
}

struct vine_graph_vault_stats vine_graph_vault_get_stats(struct vine_graph_vault *v)
{
	struct vine_graph_vault_stats stats = v->stats;
	pthread_mutex_lock(&v->lock);
	stats.reserved = v->reserved;
	pthread_mutex_unlock(&v->lock);
	return stats;
}

int vine_graph_vault_port(struct vine_graph_vault *v)
{
	return v->port;
}

void vine_graph_vault_delete(struct vine_graph_vault *v)
{
	struct list *files = list_create();
	uint64_t key;
	struct copy *c;
	ITABLE_ITERATE(v->copies, key, c)
	{
		list_push_tail(files, c->file);
	}
	struct vine_file *f;
	while ((f = list_pop_head(files))) {
		c = itable_lookup(v->copies, (uintptr_t)f);
		if (c->named) {
			vine_graph_vault_leave(v, f);
		}
		vine_graph_vault_remove(v, f);
	}
	list_delete(files);

	pthread_mutex_lock(&v->lock);
	v->stopping = 1;
	struct link *l;
	int iteration;
	SET_ITERATE(v->links, iteration, l)
	{
		shutdown(link_fd(l), SHUT_RDWR);
	}
	/* On Linux this ends the accept() of idle threads at once. */
	shutdown(link_fd(v->listener), SHUT_RDWR);
	while (v->threads > 0) {
		pthread_cond_wait(&v->stopped, &v->lock);
	}
	pthread_cond_signal(&v->work);
	pthread_mutex_unlock(&v->lock);

	if (v->deleter_started) {
		pthread_join(v->deleter, NULL);
	}
	list_clear(v->jobs, free);

	link_close(v->listener);
	itable_delete(v->copies);
	list_delete(v->fetching);
	list_delete(v->asked);
	hash_table_delete(v->tokens);
	set_delete(v->links);
	list_delete(v->ended);
	list_delete(v->jobs);
	pthread_mutex_destroy(&v->lock);
	pthread_cond_destroy(&v->stopped);
	pthread_cond_destroy(&v->work);
	free(v->directory);
	free(v);
}
