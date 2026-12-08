#!/bin/sh

# Check link idle timeouts, link_last_read(), and TLS handshakes that do not block.

. ../../dttools/test/test_runner_common.sh

import_config_val CCTOOLS_OPENSSL_AVAILABLE

PROGRAM=link_idle_timeout_test
KEY_FILE=link_idle_timeout_key.pem
CERT_FILE=link_idle_timeout_cert.pem

prepare()
{
	make -s -f ../../config.mk -f - $PROGRAM <<'EOF'
link_idle_timeout_test: link_idle_timeout_test.c ../src/libdttools.a
	$(CCTOOLS_CC) $(CCTOOLS_INTERNAL_CCFLAGS) -I../src -o $@.o -c $<
	$(CCTOOLS_LD) -o $@ $(CCTOOLS_INTERNAL_LDFLAGS) $@.o ../src/libdttools.a $(CCTOOLS_EXTERNAL_LINKAGE)
EOF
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
		./$PROGRAM ${KEY_FILE} ${CERT_FILE}
	else
		./$PROGRAM
	fi
}

clean()
{
	rm -f $PROGRAM $PROGRAM.o $PROGRAM.d ${KEY_FILE} ${CERT_FILE}
	return 0
}

dispatch "$@"

# vim: set noexpandtab tabstop=4:
