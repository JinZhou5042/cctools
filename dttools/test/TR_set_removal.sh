#!/bin/sh

# Removal costs of a set: an iteration that removes the element it stands on stays valid, set_compact() frees what
# was removed, and a set that churns (insert, remove, insert) keeps a constant cost per operation.

. ../../dttools/test/test_runner_common.sh

exe="set_removal.test"

prepare()
{
	${CC} -g $CCTOOLS_TEST_CCFLAGS -o "$exe" -I ../src/ -x c - -x none ../src/libdttools.a -lm <<EOF2
#include <assert.h>
#include <stdint.h>
#include <stdio.h>
#include <time.h>

#include "set.h"

static double now(void)
{
	struct timespec ts;
	clock_gettime(CLOCK_MONOTONIC, &ts);
	return ts.tv_sec + ts.tv_nsec / 1e9;
}

/* Time n rounds of insert and remove of fresh elements while keep elements stay in the set. */
static double churn(struct set *s, uintptr_t start, uintptr_t n)
{
	double t = now();
	for (uintptr_t i = start; i < start + n; i++) {
		assert(set_insert(s, (void *)i));
		assert(set_remove(s, (void *)i));
	}
	return now() - t;
}

int main(int argc, char **argv)
{
	const uintptr_t N = 100000;
	struct set *s = set_create(0);
	uintptr_t i;
	void *e;
	int iteration;

	for (i = 1; i <= N; i++) {
		assert(set_insert(s, (void *)i));
	}

	/* Remove every element during an iteration, each one while the iteration stands on it. */
	uintptr_t seen = 0;
	SET_ITERATE(s, iteration, e)
	{
		assert(set_remove(s, e));
		seen++;
	}
	assert(seen == N);
	assert(set_size(s) == 0);
	assert(set_compact(s) == (int)N);
	assert(set_compact(s) == 0);

	/* Churn: the cost of a round must not grow with the number of earlier removals. */
	for (i = 1; i <= 1000; i++) {
		assert(set_insert(s, (void *)i));
	}
	double first = churn(s, 1u << 20, N);
	churn(s, 1u << 22, 20 * N);
	double last = churn(s, 1u << 26, N);
	printf("churn of %lu: first %.4f s, after %lu more %.4f s\n", (unsigned long)N, first, (unsigned long)(20 * N), last);
	assert(set_size(s) == 1000);
	assert(last < 4 * first + 0.05);

	for (i = 1; i <= 1000; i++) {
		assert(set_lookup(s, (void *)i));
	}
	set_delete(s);
	return 0;
}
EOF2
	return $?
}

run()
{
	./"$exe"
}

clean()
{
	rm -f "$exe"
}

dispatch "$@"

# vim: set noexpandtab tabstop=4:
