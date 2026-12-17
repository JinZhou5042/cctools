#!/bin/sh

# Check the lower tiers of the manager's vault: placement, displacement of the largest entry, removal during a copy,
# reads of displaced entries, a failing tier, and a chain of two lower tiers.

. ../../dttools/test/test_runner_common.sh

PROGRAM=vine_manager_vault_tiers

prepare()
{
	make -s -f ../../config.mk -f - $PROGRAM <<'END'
vine_manager_vault_tiers: vine_manager_vault_tiers.c ../src/manager/libtaskvine.a ../../dttools/src/libdttools.a
	$(CCTOOLS_CC) $(CCTOOLS_INTERNAL_CCFLAGS) -I../src/manager -o $@.o -c $<
	$(CCTOOLS_LD) -o $@ $(CCTOOLS_INTERNAL_LDFLAGS) $@.o ../src/manager/libtaskvine.a ../../dttools/src/libdttools.a $(CCTOOLS_EXTERNAL_LINKAGE)
END
}

run()
{
	# The workspaces of the workers, which the test kills, and the directories of the tiers go to a directory of their
	# own, in memory when the host has /dev/shm.
	base=${TMPDIR:-/tmp}
	if [ -d /dev/shm ] && [ -w /dev/shm ]; then
		base=/dev/shm
	fi
	scratch=$(mktemp -d "$base/vine_manager_vault_tiers.XXXXXX") || return 1
	mkdir "$scratch/workers" "$scratch/tier1" "$scratch/tier2" || return 1
	./$PROGRAM "$scratch/workers" "$scratch/tier1" "$scratch/tier2" ../src/worker/vine_worker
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
