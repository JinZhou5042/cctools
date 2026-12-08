#!/bin/sh
set -e

. ../../dttools/test/test_runner_common.sh

import_config_val CCTOOLS_PYTHON_TEST_EXEC
import_config_val CCTOOLS_PYTHON_TEST_DIR

export PYTHONPATH=$(pwd)/../../test_support/python_modules/${CCTOOLS_PYTHON_TEST_DIR}:$PYTHONPATH
export PATH=$(dirname "${CCTOOLS_PYTHON_TEST_EXEC}"):$PATH

STATUS_FILE=vine.status
PORT_FILE=vine.port
WORKSPACE=vine.workspace

check_needed()
{
	[ -n "${CCTOOLS_PYTHON_TEST_EXEC}" ] || return 1
	"${CCTOOLS_PYTHON_TEST_EXEC}" -c "import cloudpickle" || return 1
	return 0
}

prepare()
{
	rm -f $STATUS_FILE $PORT_FILE
	rm -rf $WORKSPACE
	return 0
}

run()
{
	unset TCP_LOW_PORT TCP_HIGH_PORT
	( set +e; ${CCTOOLS_PYTHON_TEST_EXEC} vine_python_workspace_cleanup.py $PORT_FILE; echo $? > $STATUS_FILE ) &

	wait_for_file_creation $PORT_FILE 15
	# The workspace of a worker that was killed: the sandbox of task 1 still holds a file.
	mkdir -p $WORKSPACE/task.1
	touch $WORKSPACE/task.1/stale-file
	run_taskvine_worker $PORT_FILE worker.log --workspace $(pwd)/$WORKSPACE

	wait_for_file_creation $STATUS_FILE 90
	status=$(cat $STATUS_FILE)
	if [ $status -ne 0 ]
	then
		exit 1
	fi
	exit 0
}

clean()
{
	rm -f $STATUS_FILE $PORT_FILE worker.log
	rm -rf $WORKSPACE
	rm -rf vine-run-info
	exit 0
}

dispatch "$@"

# vim: set noexpandtab tabstop=4:
