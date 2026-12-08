/*
Copyright (C) 2026 The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

/* Checks that jx_print_double() and jx_print_integer() print exactly what printf("%.16g") and printf("%lld") print,
 * for special values, values near powers of ten and rounding ties, the shapes that resource summaries and logs print
 * (decimals of 3 and 6 digits, microsecond timestamps in seconds, byte counts in megabytes), and random bit patterns.
 * It also checks that rmsummary_print_buffer() prints resources as the JX object of rmsummary_to_json() prints, and
 * that rmsummary_resource_to_str() prints whole numbers as printf("%.*f") does.
 * Optional arguments set the number of random values of each shape and the random seed. */

#include "buffer.h"
#include "jx.h"
#include "jx_print.h"
#include "rmsummary.h"

#include <float.h>
#include <inttypes.h>
#include <math.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static uint64_t state = 0x9e3779b97f4a7c15ULL;
static long checked = 0;
static long failures = 0;

static uint64_t next_random(void)
{
	state ^= state << 13;
	state ^= state >> 7;
	state ^= state << 17;
	return state;
}

static void check_double(double value)
{
	char expected[64];
	buffer_t b;

	snprintf(expected, sizeof(expected), "%.16g", value);
	buffer_init(&b);
	jx_print_double(value, &b);
	checked++;
	if (strcmp(expected, buffer_tostring(&b))) {
		if (failures < 20) {
			fprintf(stderr, "double %a: printf %s, jx_print_double %s\n", value, expected, buffer_tostring(&b));
		}
		failures++;
	}
	buffer_free(&b);
}

static void check_integer(int64_t value)
{
	char expected[64];
	buffer_t b;

	snprintf(expected, sizeof(expected), "%lld", (long long)value);
	buffer_init(&b);
	jx_print_integer(value, &b);
	checked++;
	if (strcmp(expected, buffer_tostring(&b))) {
		if (failures < 20) {
			fprintf(stderr, "integer %" PRId64 ": printf %s, jx_print_integer %s\n", value, expected, buffer_tostring(&b));
		}
		failures++;
	}
	buffer_free(&b);
}

/* Print random resource summaries both ways. */
static void check_summary(void)
{
	struct rmsummary *s = rmsummary_create(-1);
	size_t n = rmsummary_num_resources();
	const char **names = rmsummary_list_resources();
	size_t i;

	for (i = 0; i < n; i++) {
		uint64_t r = next_random();
		if (r % 3 == 0) {
			continue;
		}
		double value = (r % 5 == 0) ? (double)(next_random() % 100000) : (next_random() % 100000000000ULL) / 1000.0;
		rmsummary_set(s, names[i], value);
	}

	buffer_t direct;
	buffer_init(&direct);
	rmsummary_print_buffer(&direct, s, 1);

	struct jx *j = rmsummary_to_json(s, 1);
	char *expected = jx_print_string(j);
	checked++;
	if (strcmp(expected, buffer_tostring(&direct))) {
		if (failures < 20) {
			fprintf(stderr, "summary: jx %s, direct %s\n", expected, buffer_tostring(&direct));
		}
		failures++;
	}

	for (i = 0; i < n; i++) {
		double value = (double)(int64_t)(next_random() % 2000000) - 1000000;
		char want[256];
		int decimals = rmsummary_resource_decimals(names[i]);
		snprintf(want, sizeof(want), "%.*f %s", decimals, value, rmsummary_resource_units(names[i]));
		checked++;
		if (strcmp(want, rmsummary_resource_to_str(names[i], value, 1))) {
			if (failures < 20) {
				fprintf(stderr, "resource %s: printf %s, rmsummary %s\n", names[i], want, rmsummary_resource_to_str(names[i], value, 1));
			}
			failures++;
		}
	}

	free(expected);
	jx_delete(j);
	buffer_free(&direct);
	rmsummary_delete(s);
}

/* Check a value and both of its neighbors, and their negations. */
static void check_around(double value)
{
	check_double(value);
	check_double(-value);
	check_double(nextafter(value, INFINITY));
	check_double(nextafter(value, -INFINITY));
}

int main(int argc, char **argv)
{
	long count = argc > 1 ? atol(argv[1]) : 200000;
	if (argc > 2) {
		state = strtoull(argv[2], NULL, 0) | 1;
	}
	long i;
	int k;

	double specials[] = {0.0, -0.0, 1.0, 0.5, 0.1, 0.2, 0.3, 1e-4, 1e-5, 9.99999999999999e-5, 1e15, 1e16, 1e17, 9007199254740992.0, 9007199254740993.0, 9999999999999998.0, 9999999999999999.0, 1234567890123456.5, 2.5, 0.000123, 123456.789, DBL_MAX, DBL_MIN, 4.9406564584124654e-324, INFINITY, -INFINITY, NAN, 1792196032.566212, 0.02595710754394531};
	for (i = 0; i < (long)(sizeof(specials) / sizeof(specials[0])); i++) {
		check_around(specials[i]);
	}

	/* Powers of ten and their neighbors, where the exponent of %g changes. */
	for (k = -10; k <= 18; k++) {
		double p = pow(10, k);
		check_around(p);
		check_around(p * 0.9999999999999999);
		check_around(p * 9.999999999999999);
		check_around(p * 9.9999999999999995);
	}

	/* Ties: integers plus one half at 17 digits, and binary fractions with more than 16 digits. */
	for (i = 0; i < count / 10; i++) {
		uint64_t n = 1000000000000000ULL + next_random() % 9000000000000000ULL;
		check_double((double)n + 0.5);
		check_double(ldexp((double)(next_random() >> 11), -(int)(next_random() % 70)));
	}

	for (i = 0; i < count; i++) {
		uint64_t r = next_random();
		uint64_t bits;
		double value;

		/* Random bit patterns over every exponent. */
		bits = next_random();
		memcpy(&value, &bits, sizeof(value));
		check_double(value);

		/* Random bit patterns within the range printed without an exponent. */
		bits = (next_random() & ((1ULL << 52) - 1)) | ((uint64_t)(999 + r % 72) << 52);
		memcpy(&value, &bits, sizeof(value));
		check_double(value);

		/* Resource values with 3 and 6 decimals, as rmsummary prints them. */
		int64_t scaled = (int64_t)(next_random() % 100000000000ULL);
		check_double(scaled / 1000.0);
		check_double(scaled / 1000000.0);
		check_double((int64_t)(next_random() % 10000000000000000ULL) / 1000000.0);

		/* Timestamps and durations in seconds from microseconds, and sizes in megabytes from bytes. */
		check_double((1700000000000000ULL + next_random() % 200000000000000ULL) / 1000000.0);
		check_double((next_random() % 100000000ULL) / 1000000.0);
		check_double((next_random() % 1000ULL) / 1000000.0);
		check_double((next_random() % 100000ULL) / 1048576.0);
		check_double((next_random() % 100000000000ULL) / 1048576.0);

		check_integer((int64_t)next_random());
		check_integer((int64_t)(next_random() % 100000));
	}
	for (i = 0; i < count / 100; i++) {
		check_summary();
	}

	check_integer(INT64_MIN);
	check_integer(INT64_MAX);
	check_integer(0);
	check_integer(-1);

	if (failures) {
		fprintf(stderr, "jx_print_number_test: %ld of %ld values differ from printf\n", failures, checked);
		return 1;
	}
	printf("jx_print_number_test: %ld values match printf\n", checked);
	return 0;
}

/* vim: set noexpandtab tabstop=8: */
