#!/bin/sh

# Check that a reader of a large file waits for a busy holder instead of reading the vault, which serves it once no holder may.

. ../../dttools/test/test_runner_common.sh

PROGRAM=vine_manager_vault_peer_wait

prepare()
{
	make -s -f ../../config.mk -f - $PROGRAM <<'EOM'
vine_manager_vault_peer_wait: vine_manager_vault_peer_wait.c ../src/manager/libtaskvine.a ../../dttools/src/libdttools.a
	$(CCTOOLS_CC) $(CCTOOLS_INTERNAL_CCFLAGS) -o $@.o -c $<
	$(CCTOOLS_LD) -o $@ $(CCTOOLS_INTERNAL_LDFLAGS) $@.o ../src/manager/libtaskvine.a ../../dttools/src/libdttools.a $(CCTOOLS_EXTERNAL_LINKAGE)
EOM
}

run()
{
	# Workers killed by the test leave their workspaces in TMPDIR.
	scratch=$(mktemp -d "${TMPDIR:-/tmp}/vault-peer-wait-XXXXXX")
	TMPDIR="$scratch" TCP_LOW_PORT=9262 TCP_HIGH_PORT=9269 ./$PROGRAM "$PWD/../src/worker/vine_worker"
	result=$?
	rm -rf "$scratch"
	return $result
}

clean()
{
	rm -rf $PROGRAM $PROGRAM.o $PROGRAM.d vault_peer_wait.debug vine-run-info
	return 0
}

dispatch "$@"

# vim: set noexpandtab tabstop=4:
