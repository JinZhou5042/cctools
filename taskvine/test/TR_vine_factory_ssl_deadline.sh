#!/bin/sh

set -e

. ../../dttools/test/test_runner_common.sh

import_config_val CCTOOLS_PYTHON_TEST_EXEC
import_config_val CCTOOLS_OPENSSL_AVAILABLE

check_needed()
{
	[ -n "${CCTOOLS_PYTHON_TEST_EXEC}" ] || return 1
	[ "${CCTOOLS_OPENSSL_AVAILABLE}" = yes ] || return 1

	return 0
}

prepare()
{
	return 0
}

run()
{
	# The script starts its own factory and kills it.
	${CCTOOLS_PYTHON_TEST_EXEC} vine_factory_ssl_deadline.py
}

clean()
{
	return 0
}

dispatch "$@"

# vim: set noexpandtab tabstop=4:
