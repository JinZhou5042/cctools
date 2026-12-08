#!/bin/sh

set -e

. ../../dttools/test/test_runner_common.sh

import_config_val CCTOOLS_PYTHON_TEST_EXEC
import_config_val CCTOOLS_PYTHON_TEST_DIR

export PYTHONPATH=$(pwd)/../../test_support/python_modules/${CCTOOLS_PYTHON_TEST_DIR}:$PYTHONPATH

STATUS_FILE=vine.status
PORT_FILE=vine.port
PYTHON_SCRIPT=vine_python_function_call_slots.py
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

	run_taskvine_worker $PORT_FILE worker.log --cores 4 --memory 2000 --disk 2000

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

	# The 5-core call for the library sized by the worker is reported by the periodic check.
	if ! grep -q "waiting function call(s) need up to 5 slots" $OUTPUT_FILE
	then
		echo "the periodic check did not report the 5-core call"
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
