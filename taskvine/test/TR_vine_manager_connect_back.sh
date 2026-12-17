#!/bin/sh

# Check checkpoints from a worker started with --connect-back, whose transfer port the manager cannot reach: the
# worker connects to the manager's data port to send the file, and a receive whose worker never connects fails.

. ../../dttools/test/test_runner_common.sh

PROGRAM=vine_manager_connect_back

prepare()
{
	make -s -f ../../config.mk -f - $PROGRAM <<'END'
vine_manager_connect_back: vine_manager_connect_back.c ../src/manager/libtaskvine.a ../../dttools/src/libdttools.a
	$(CCTOOLS_CC) $(CCTOOLS_INTERNAL_CCFLAGS) -I../src/manager -o $@.o -c $<
	$(CCTOOLS_LD) -o $@ $(CCTOOLS_INTERNAL_LDFLAGS) $@.o ../src/manager/libtaskvine.a ../../dttools/src/libdttools.a $(CCTOOLS_EXTERNAL_LINKAGE)
END
}

run()
{
	# The workspaces of the workers, which the test kills, and the manager's debug log go to a directory of their own.
	base=${TMPDIR:-/tmp}
	mkdir -p "$base" || return 1
	scratch=$(mktemp -d "$base/vine_manager_connect_back.XXXXXX") || return 1
	./$PROGRAM ../src/worker/vine_worker "$scratch"
	result=$?
	rm -rf "$scratch"
	return $result
}

clean()
{
	rm -rf $PROGRAM $PROGRAM.o $PROGRAM.d vine-run-info
	return 0
}

dispatch "$@"

# vim: set noexpandtab tabstop=4:
