#!/bin/sh

. ../../dttools/test/test_runner_common.sh

prepare()
{
	return 0
}

run()
{
	../src/trash_budget_test .
	return $?
}

clean()
{
	rm -rf trash_budget_test.tree trash_budget_test.trash
	return 0
}

dispatch "$@"

# vim: set noexpandtab tabstop=4:
