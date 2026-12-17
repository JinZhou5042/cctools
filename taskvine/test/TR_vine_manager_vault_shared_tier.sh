#!/bin/sh

# Check the shared tier of the manager's vault, which workers write themselves: stores of large checkpoints, reads
# from its path by new workers, limits, and smaller checkpoints that go there when the other tiers are full.

. ../../dttools/test/test_runner_common.sh

PROGRAM=vine_manager_vault_shared_tier

prepare()
{
	make -s -f ../../config.mk -f - $PROGRAM <<'END'
vine_manager_vault_shared_tier: vine_manager_vault_shared_tier.c ../src/manager/libtaskvine.a ../../dttools/src/libdttools.a
	$(CCTOOLS_CC) $(CCTOOLS_INTERNAL_CCFLAGS) -I../src/manager -o $@.o -c $<
	$(CCTOOLS_LD) -o $@ $(CCTOOLS_INTERNAL_LDFLAGS) $@.o ../src/manager/libtaskvine.a ../../dttools/src/libdttools.a $(CCTOOLS_EXTERNAL_LINKAGE)
END
}

run()
{
	# The workspaces of the workers, which the test kills, and the directory of the shared tier, which every worker
	# reaches on this host, go to a directory of their own, in memory when the host has /dev/shm.
	base=${TMPDIR:-/tmp}
	if [ -d /dev/shm ] && [ -w /dev/shm ]; then
		base=/dev/shm
	fi
	scratch=$(mktemp -d "$base/vine_manager_vault_shared_tier.XXXXXX") || return 1
	mkdir "$scratch/workers" "$scratch/shared" || return 1
	./$PROGRAM "$scratch/workers" "$scratch/shared" ../src/worker/vine_worker
	result=$?
	chmod -R u+rwx "$scratch"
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
