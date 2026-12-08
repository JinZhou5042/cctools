#!/bin/sh
set -e

. ../../dttools/test/test_runner_common.sh

import_config_val CCTOOLS_PYTHON_TEST_EXEC
import_config_val CCTOOLS_PYTHON_TEST_DIR

export PYTHONPATH=$(pwd)/../../test_support/python_modules/${CCTOOLS_PYTHON_TEST_DIR}:$PYTHONPATH

check_needed()
{
	[ -n "${CCTOOLS_PYTHON_TEST_EXEC}" ] || return 1

	# The test gives Workers their own hostnames in user and UTS namespaces.
	unshare --user --map-root-user --uts true || return 1
}

prepare()
{
	return 0
}

run()
{
	${CCTOOLS_PYTHON_TEST_EXEC} vine_python_temp_distinct_hosts.py
}

clean()
{
	rm -rf vine-run-info
	return 0
}

dispatch "$@"

# vim: set noexpandtab tabstop=4:
