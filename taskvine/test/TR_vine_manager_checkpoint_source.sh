#!/bin/sh

# Check that a large checkpoint leaves from a worker whose host sends nothing to other workers, and does not starve.

. ../../dttools/test/test_runner_common.sh

PROGRAM=vine_manager_checkpoint_source

prepare()
{
	make -s -f ../../config.mk -f - $PROGRAM <<'EOM'
vine_manager_checkpoint_source: vine_manager_checkpoint_source.c ../src/manager/libtaskvine.a ../../dttools/src/libdttools.a
	$(CCTOOLS_CC) $(CCTOOLS_INTERNAL_CCFLAGS) -o $@.o -c $<
	$(CCTOOLS_LD) -o $@ $(CCTOOLS_INTERNAL_LDFLAGS) $@.o ../src/manager/libtaskvine.a ../../dttools/src/libdttools.a $(CCTOOLS_EXTERNAL_LINKAGE)
EOM
}

run()
{
	# Workers killed by the test leave their workspaces in TMPDIR.
	scratch=$(mktemp -d "${TMPDIR:-/tmp}/checkpoint-source-XXXXXX")
	TMPDIR="$scratch" TCP_LOW_PORT=9252 TCP_HIGH_PORT=9259 ./$PROGRAM "$PWD/../src/worker/vine_worker"
	result=$?
	rm -rf "$scratch"
	return $result
}

clean()
{
	rm -rf $PROGRAM $PROGRAM.o $PROGRAM.d checkpoint_source.debug vine-run-info
	return 0
}

dispatch "$@"

# vim: set noexpandtab tabstop=4:
