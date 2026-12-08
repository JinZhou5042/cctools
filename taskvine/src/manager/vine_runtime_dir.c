/*
Copyright (C) 2023- The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

#include <pthread.h>
#include <stdlib.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#include "assert.h"
#include "create_dir.h"
#include "list.h"
#include "path.h"
#include "stringtools.h"
#include "taskvine.h"
#include "unlink_recursive.h"
#include "vine_manager.h"
#include "xxmalloc.h"

static char *vine_runtime_info_path = "vine-run-info";
static char *vine_runtime_info_template = "%Y-%m-%dT%H%M%S";

/* The staging directories of every manager of this process, removed at exit. Managers in several threads of one
 * process register their directories at the same time, so the list is guarded by a mutex. */
static struct list *known_staging_dirs = NULL;
static pthread_mutex_t known_staging_dirs_mutex = PTHREAD_MUTEX_INITIALIZER;

void cleanup_staging_dirs()
{
	pthread_mutex_lock(&known_staging_dirs_mutex);
	if (!known_staging_dirs) {
		pthread_mutex_unlock(&known_staging_dirs_mutex);
		return;
	}

	char *path = NULL;
	LIST_ITERATE(known_staging_dirs, path)
	{
		if (!access(path, F_OK)) {
			unlink_recursive(path);
		}
	}

	list_free(known_staging_dirs);
	list_delete(known_staging_dirs);

	known_staging_dirs = NULL;
	pthread_mutex_unlock(&known_staging_dirs_mutex);
}

/* Register the staging directory of a new manager. Return 0 when another manager of this process registered it
 * already, as two managers created in the same second with the same template do. */
static int register_staging_dir(const char *path)
{
	pthread_mutex_lock(&known_staging_dirs_mutex);
	if (!known_staging_dirs) {
		known_staging_dirs = list_create();
		atexit(cleanup_staging_dirs);
	}

	char *known;
	LIST_ITERATE(known_staging_dirs, known)
	{
		if (!strcmp(known, path)) {
			pthread_mutex_unlock(&known_staging_dirs_mutex);
			return 0;
		}
	}

	list_push_head(known_staging_dirs, xxstrdup(path));
	pthread_mutex_unlock(&known_staging_dirs_mutex);
	return 1;
}

char *vine_runtime_directory_create()
{
	/* runtime directories are created at vine_runtime_info_path, which defaults
	 * to "vine-run-info" of the current working directory.
	 * Each workflow run has its own directory of the form: %Y-%m-%dT%H%M%S,
	 * but this can be changed with vine_set_runtime_info_template(...).
	 *
	 * If the value set by vine_runtime_info_template(...) is not an absolute path, then it is
	 * interpreted as a suffix to vine_set_runtime_info_path.
	 *
	 * The value of the directory created is setenv to VINE_RUNTIME_INFO_DIR.
	 *
	 * VINE_RUNTIME_INFO_DIR has the subdirectories: logs and staging
	 *
	 * A cache directory is also created as a sibling of VINE_RUNTIME_INFO_DIR.
	 * The intention is that cache is shared between subsequent runs.
	 */

	char *runtime_dir = NULL;
	int symlink_most_recent = 0;

	char buf[PATH_MAX];
	time_t now = time(NULL);
	struct tm tm_info;
	localtime_r(&now, &tm_info);
	strftime(buf, sizeof(buf), vine_runtime_info_template, &tm_info);
	runtime_dir = xxstrdup(buf);

	symlink_most_recent = 1;

	if (strncmp(runtime_dir, "/", 1)) {
		char *tmp = path_concat(vine_runtime_info_path, runtime_dir);
		free(runtime_dir);
		runtime_dir = tmp;
	}

	setenv("VINE_RUNTIME_INFO_DIR", runtime_dir, 1);
	if (!create_dir(runtime_dir, 0755)) {
		free(runtime_dir);
		return NULL;
	}

	char pabs[PATH_MAX];
	path_absolute(runtime_dir, pabs, 0);
	free(runtime_dir);
	runtime_dir = xxstrdup(pabs);

	/* Another manager of this process uses this directory, so this one takes the first free suffix. */
	char *staging = string_format("%s/staging", runtime_dir);
	int suffix = 0;
	while (!register_staging_dir(staging)) {
		suffix++;
		free(staging);
		staging = string_format("%s.%d/staging", pabs, suffix);
	}
	free(staging);
	if (suffix > 0) {
		free(runtime_dir);
		runtime_dir = string_format("%s.%d", pabs, suffix);
		if (!create_dir(runtime_dir, 0755)) {
			free(runtime_dir);
			return NULL;
		}
		setenv("VINE_RUNTIME_INFO_DIR", runtime_dir, 1);
	}

	char *tmp = string_format("%s/vine-logs", runtime_dir);
	if (!create_dir(tmp, 0755)) {
		free(tmp);
		free(runtime_dir);
		return NULL;
	}
	free(tmp);

	tmp = string_format("%s/staging", runtime_dir);
	if (!create_dir(tmp, 0755)) {
		free(tmp);
		free(runtime_dir);
		return NULL;
	}
	free(tmp);

	tmp = string_format("%s/../vine-cache", runtime_dir);
	if (!create_dir(tmp, 0755)) {
		free(tmp);
		free(runtime_dir);
		return NULL;
	}
	free(tmp);

	tmp = string_format("%s/library-logs", runtime_dir);
	if (!create_dir(tmp, 0755)) {
		free(tmp);
		free(runtime_dir);
		return NULL;
	}
	free(tmp);

	if (symlink_most_recent) {
		char *tmp = path_concat(vine_runtime_info_path, "most-recent");
		unlink(tmp);
		symlink(runtime_dir, tmp);
		free(tmp);
	}

	return runtime_dir;
}

const char *vine_get_runtime_directory(struct vine_manager *m)
{
	if (!m || !m->runtime_directory) {
		return NULL;
	}
	return m->runtime_directory;
}

char *vine_get_path_log(struct vine_manager *m, const char *path)
{
	return string_format("%s/vine-logs%s%s", m->runtime_directory, path ? "/" : "", path ? path : "");
}

char *vine_get_path_staging(struct vine_manager *m, const char *path)
{
	return string_format("%s/staging%s%s", m->runtime_directory, path ? "/" : "", path ? path : "");
}

char *vine_get_path_library_log(struct vine_manager *m, const char *path)
{
	return string_format("%s/library-logs%s%s", m->runtime_directory, path ? "/" : "", path ? path : "");
}

char *vine_get_path_cache(struct vine_manager *m, const char *path)
{
	char abs[PATH_MAX];
	char *tmp = string_format("%s/../vine-cache%s%s", m->runtime_directory, path ? "/" : "", path ? path : "");
	path_collapse(tmp, abs, 1);
	free(tmp);
	return xxstrdup(abs);
}

void vine_set_runtime_info_path(const char *path)
{
	assert(path);
	vine_runtime_info_path = xxstrdup(path);
}

void vine_set_runtime_info_template(const char *template)
{
	assert(template);
	vine_runtime_info_template = xxstrdup(template);
}
