#!/bin/sh
set -e

. ../../dttools/test/test_runner_common.sh

import_config_val CCTOOLS_PYTHON_TEST_EXEC
import_config_val CCTOOLS_PYTHON_TEST_DIR

export PYTHONPATH=$(pwd)/../../test_support/python_modules/${CCTOOLS_PYTHON_TEST_DIR}:$PYTHONPATH
export PATH=$(dirname "${CCTOOLS_PYTHON_TEST_EXEC}"):$PATH

STATUS_FILE=vine.status
PORT_FILE=vine.port
BLOCKED_FILE=vine.blocked

check_needed()
{
	[ -n "${CCTOOLS_PYTHON_TEST_EXEC}" ] || return 1
	"${CCTOOLS_PYTHON_TEST_EXEC}" -c "import cloudpickle" || return 1
	return 0
}

prepare()
{
	rm -f $STATUS_FILE $PORT_FILE $BLOCKED_FILE
	return 0
}

run()
{
	unset TCP_LOW_PORT TCP_HIGH_PORT
	( set +e; ${CCTOOLS_PYTHON_TEST_EXEC} vine_python_transfer_port_bind_failure.py $PORT_FILE $BLOCKED_FILE; echo $? > $STATUS_FILE ) &

	wait_for_file_creation $PORT_FILE 15
	run_taskvine_worker $PORT_FILE worker.log --transfer-port $(cat $BLOCKED_FILE)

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
	rm -f $STATUS_FILE $PORT_FILE $BLOCKED_FILE worker.log
	rm -rf vine-run-info
	exit 0
}

dispatch "$@"

# vim: set noexpandtab tabstop=4:
