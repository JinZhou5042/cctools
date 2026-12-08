#!/bin/sh

# Check that a busy worker answers its manager within 2 s while it kills tasks, measures directory outputs of many
# files, and deletes one, and that it exits cleanly while it measures one.

. ../../dttools/test/test_runner_common.sh

PROGRAM=vine_worker_round_budget

prepare()
{
	make -s -f ../../config.mk -f - $PROGRAM <<'MAKE'
vine_worker_round_budget: vine_worker_round_budget.c ../src/manager/libtaskvine.a ../../dttools/src/libdttools.a
	$(CCTOOLS_CC) $(CCTOOLS_INTERNAL_CCFLAGS) -o $@.o -c $<
	$(CCTOOLS_LD) -o $@ $(CCTOOLS_INTERNAL_LDFLAGS) $@.o ../src/manager/libtaskvine.a ../../dttools/src/libdttools.a $(CCTOOLS_EXTERNAL_LINKAGE)
MAKE
}

run()
{
	# The workspace of the worker and the marker files of its tasks go to a directory of their own.
	base=${TMPDIR:-/tmp}
	mkdir -p "$base" || return 1
	TMPDIR=$(mktemp -d "$base/vine_worker_round_budget.XXXXXX") || return 1
	export TMPDIR
	# The fake manager listens on any free port.
	./$PROGRAM ../src/worker/vine_worker 0
	result=$?
	rm -rf "$TMPDIR"
	return $result
}

clean()
{
	rm -f $PROGRAM $PROGRAM.o $PROGRAM.d
	return 0
}

dispatch "$@"

# vim: set noexpandtab tabstop=4:
