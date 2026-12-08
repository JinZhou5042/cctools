/*
Copyright (C) 2026 The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

/*
Build a tree of many small files, measure it with path_disk_size_info_get_budget() in pieces of one millisecond, and
check that the pieces add up to one complete measurement. Then move the tree to the trash with trash_move() and empty
it with trash_empty_budget() in pieces of one millisecond until it is gone.
*/

#include "budget.h"
#include "create_dir.h"
#include "path_disk_size_info.h"
#include "stringtools.h"
#include "trash.h"
#include "unlink_recursive.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define DIRS 100
#define FILES_PER_DIR 500

static int make_tree(const char *root)
{
	for (int i = 0; i < DIRS; i++) {
		char *dir = string_format("%s/d%d", root, i);
		if (!create_dir(dir, 0700)) {
			free(dir);
			return 0;
		}
		for (int j = 0; j < FILES_PER_DIR; j++) {
			char *path = string_format("%s/f%d", dir, j);
			FILE *f = fopen(path, "w");
			free(path);
			if (!f) {
				free(dir);
				return 0;
			}
			fputs("x", f);
			fclose(f);
		}
		free(dir);
	}
	return 1;
}

int main(int argc, char *argv[])
{
	const char *base = argc > 1 ? argv[1] : ".";
	char *root = string_format("%s/trash_budget_test.tree", base);
	char *trashdir = string_format("%s/trash_budget_test.trash", base);
	int passed = 1;

	unlink_recursive(root);
	unlink_recursive(trashdir);
	if (!make_tree(root)) {
		printf("FAIL: could not create the tree under %s\n", root);
		return 1;
	}

	int64_t full_size = 0, full_count = 0;
	path_disk_size_info_get(root, &full_size, &full_count, NULL);

	struct path_disk_size_info *state = NULL;
	int measure_rounds = 0;
	do {
		struct budget b;
		budget_start(&b, 1000);
		path_disk_size_info_get_budget(root, &b, &state, NULL);
		measure_rounds++;
	} while (!state->complete_measurement);

	if (state->last_byte_size_complete != full_size || state->last_file_count_complete != full_count) {
		printf("FAIL: measurement in %d pieces found %" PRId64 " bytes in %" PRId64 " files, one call %" PRId64 " in %" PRId64 "\n", measure_rounds, state->last_byte_size_complete, state->last_file_count_complete, full_size, full_count);
		passed = 0;
	} else {
		printf("PASS: measurement in %d pieces found %" PRId64 " bytes in %" PRId64 " files\n", measure_rounds, full_size, full_count);
	}
	path_disk_size_info_delete_state(state);

	trash_setup(trashdir);
	trash_move(root);
	struct stat info;
	if (stat(root, &info) == 0) {
		printf("FAIL: %s still exists after trash_move()\n", root);
		passed = 0;
	}

	int empty_rounds = 0;
	int done = 0;
	while (!done) {
		struct budget b;
		budget_start(&b, 1000);
		done = trash_empty_budget(&b);
		empty_rounds++;
	}

	/* The count includes the trash directory itself. */
	int64_t left_size = 0, left_count = 0;
	path_disk_size_info_get(trashdir, &left_size, &left_count, NULL);
	if (left_count != 1) {
		printf("FAIL: the trash holds %" PRId64 " entries after %d pieces\n", left_count - 1, empty_rounds);
		passed = 0;
	} else {
		printf("PASS: the trash was emptied in %d pieces\n", empty_rounds);
	}

	unlink_recursive(trashdir);
	free(root);
	free(trashdir);
	return passed ? 0 : 1;
}

/* vim: set noexpandtab tabstop=8: */
