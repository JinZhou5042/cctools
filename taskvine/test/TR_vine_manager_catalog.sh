#!/bin/sh

. ../../dttools/test/test_runner_common.sh

import_config_val CCTOOLS_PYTHON_TEST_EXEC
import_config_val CCTOOLS_PYTHON_TEST_DIR

export PYTHONPATH=$(pwd)/../../test_support/python_modules/${CCTOOLS_PYTHON_TEST_DIR}:$PYTHONPATH

check_needed()
{
	[ -n "${CCTOOLS_PYTHON_TEST_EXEC}" ] || return 1
}

prepare()
{
	rm -rf vine_manager_catalog.dir
	return 0
}

run()
{
	${CCTOOLS_PYTHON_TEST_EXEC} vine_manager_catalog.py vine_manager_catalog.dir
}

clean()
{
	rm -rf vine_manager_catalog.dir
	return 0
}

dispatch "$@"

# vim: set noexpandtab tabstop=4:
