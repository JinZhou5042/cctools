#!/bin/sh

# Check that workers that stop reading never stall the manager, while their queues hold small files and a large file,
# and that a worker shut down behind a large file exits instead of connecting again.

. ../../dttools/test/test_runner_common.sh

PROGRAM=vine_manager_send_queue

prepare()
{
	make -s -f ../../config.mk -f - $PROGRAM <<'END'
vine_manager_send_queue: vine_manager_send_queue.c ../src/manager/libtaskvine.a ../../dttools/src/libdttools.a
	$(CCTOOLS_CC) $(CCTOOLS_INTERNAL_CCFLAGS) -I../src/manager -o $@.o -c $<
	$(CCTOOLS_LD) -o $@ $(CCTOOLS_INTERNAL_LDFLAGS) $@.o ../src/manager/libtaskvine.a ../../dttools/src/libdttools.a $(CCTOOLS_EXTERNAL_LINKAGE)
END
}

run()
{
	# The input files and the workspaces of the workers, which the test kills, go to a directory of their own.
	base=${TMPDIR:-/tmp}
	mkdir -p "$base" || return 1
	TMPDIR=$(mktemp -d "$base/vine_manager_send_queue.XXXXXX") || return 1
	export TMPDIR
	./$PROGRAM ../src/worker/vine_worker
	result=$?
	rm -rf "$TMPDIR"
	return $result
}

clean()
{
	rm -rf $PROGRAM $PROGRAM.o $PROGRAM.d vine-run-info
	return 0
}

dispatch "$@"

# vim: set noexpandtab tabstop=4:
