#!/bin/sh

set -e

. ../../dttools/test/test_runner_common.sh

import_config_val CCTOOLS_PYTHON_TEST_EXEC
import_config_val CCTOOLS_PYTHON_TEST_DIR

export PYTHONPATH=$(pwd)/../../test_support/python_modules/${CCTOOLS_PYTHON_TEST_DIR}:$PYTHONPATH

STATUS_FILE=vine.status
PORT_FILE=vine.port
PYTHON_SCRIPT=vine_python_library_pool.py
OUTPUT_FILE=${PYTHON_SCRIPT}.output

check_needed()
{
	[ -n "${CCTOOLS_PYTHON_TEST_EXEC}" ] || return 1
	"${CCTOOLS_PYTHON_TEST_EXEC}" -c "from ast import unparse" || return 1
	"${CCTOOLS_PYTHON_TEST_EXEC}" -c "import cloudpickle" || return 1
	return 0
}

prepare()
{
	rm -f $STATUS_FILE $PORT_FILE $OUTPUT_FILE
	return 0
}

run()
{
	( ${CCTOOLS_PYTHON_TEST_EXEC} ${PYTHON_SCRIPT} $PORT_FILE > $OUTPUT_FILE 2>&1; echo $? > $STATUS_FILE ) &

	wait_for_file_creation $PORT_FILE 15

	run_taskvine_worker $PORT_FILE worker.log --cores 4 --memory 4000 --disk 4000

	wait_for_file_creation $STATUS_FILE 120

	cat $OUTPUT_FILE
	status=$(cat $STATUS_FILE)
	if [ $status -ne 0 ]
	then
		if [ -f worker.log ]
		then
			echo "worker log:"
			cat worker.log
		fi
		exit 1
	fi

	exit 0
}

clean()
{
	rm -f $STATUS_FILE $PORT_FILE $OUTPUT_FILE
	rm -rf vine-run-info
	rm -f worker.log
	exit 0
}

dispatch "$@"
