#!/bin/sh

. ../../dttools/test/test_runner_common.sh

prepare()
{
	return 0
}

run()
{
	../src/link_writer_test
}

clean()
{
	return 0
}

dispatch "$@"

# vim: set noexpandtab tabstop=4:
