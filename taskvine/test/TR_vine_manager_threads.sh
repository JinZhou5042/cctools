#!/bin/sh

. ../../dttools/test/test_runner_common.sh

prepare()
{
	return 0
}

run()
{
	../src/tools/vine_manager_threads ../src/worker/vine_worker
	return $?
}

clean()
{
	rm -rf vine-run-info
	return 0
}

dispatch "$@"

# vim: set noexpandtab tabstop=4:
