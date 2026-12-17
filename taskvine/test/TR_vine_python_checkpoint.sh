#!/bin/sh
set -e

# Check checkpoints of temporary files: readers of a temp whose worker was lost read it from the manager's vault,
# pruning removes the checkpoint, and a receive from a worker killed in the middle fails cleanly.

. ../../dttools/test/test_runner_common.sh

import_config_val CCTOOLS_PYTHON_TEST_EXEC
import_config_val CCTOOLS_PYTHON_TEST_DIR

export PYTHONPATH=$(pwd)/../../test_support/python_modules/${CCTOOLS_PYTHON_TEST_DIR}:$PYTHONPATH
export PATH=$(dirname "${CCTOOLS_PYTHON_TEST_EXEC}"):$PATH

check_needed()
{
	[ -n "${CCTOOLS_PYTHON_TEST_EXEC}" ] || return 1
	"${CCTOOLS_PYTHON_TEST_EXEC}" -c "import cloudpickle" || return 1

	return 0
}

prepare()
{
	return 0
}

run()
{
	${CCTOOLS_PYTHON_TEST_EXEC} vine_python_checkpoint.py
}

clean()
{
	rm -rf vine-run-info
	return 0
}

dispatch "$@"

# vim: set noexpandtab tabstop=4:
