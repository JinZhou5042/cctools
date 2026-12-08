#!/bin/sh
set -e

. ../../dttools/test/test_runner_common.sh

import_config_val CCTOOLS_PYTHON_TEST_EXEC
import_config_val CCTOOLS_PYTHON_TEST_DIR

export PYTHONPATH=$(pwd)/../../test_support/python_modules/${CCTOOLS_PYTHON_TEST_DIR}:$PYTHONPATH

PORT_FILE=vine.port

check_needed()
{
	[ -n "${CCTOOLS_PYTHON_TEST_EXEC}" ] || return 1

	return 0
}

prepare()
{
	rm -f $PORT_FILE
	rm -rf worker0 worker1

	return 0
}

run()
{
	${CCTOOLS_PYTHON_TEST_EXEC} vine_python_reset_file.py $PORT_FILE ../src/worker/vine_worker
}

clean()
{
	rm -f $PORT_FILE
	rm -rf worker0 worker1 vine-run-info

	exit 0
}

dispatch "$@"

# vim: set noexpandtab tabstop=4:
