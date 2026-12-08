#!/bin/sh

. ../../dttools/test/test_runner_common.sh

import_config_val CCTOOLS_OPENSSL_AVAILABLE

KEY_FILE=link_poll_set_key.pem
CERT_FILE=link_poll_set_cert.pem

prepare()
{
	if [ "${CCTOOLS_OPENSSL_AVAILABLE}" = yes ]
	then
		openssl req -x509 -newkey rsa:2048 -keyout ${KEY_FILE} -out ${CERT_FILE} -sha256 -days 1 -nodes -subj "/CN=localhost" > /dev/null 2>&1 || rm -f ${KEY_FILE} ${CERT_FILE}
	fi
	return 0
}

run()
{
	if [ -f ${KEY_FILE} ] && [ -f ${CERT_FILE} ]
	then
		../src/link_poll_set_test ${KEY_FILE} ${CERT_FILE}
	else
		../src/link_poll_set_test
	fi
}

clean()
{
	rm -f ${KEY_FILE} ${CERT_FILE}
	return 0
}

dispatch "$@"

# vim: set noexpandtab tabstop=4:
