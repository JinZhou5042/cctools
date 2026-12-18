/*
Copyright (C) 2022- The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

#ifndef VINE_MANAGER_GET_H
#define VINE_MANAGER_GET_H

/*
Provides the recursive transfer of files and directories
from the worker back to the manager at task completion.
This is the counterpart of worker/vine_transfer.c on the worker side.
This module is private to the manager and should not be invoked by the end user.
*/

#include "vine_manager.h"
#include "vine_task.h"
#include "vine_file.h"
#include "vine_mount.h"

vine_result_code_t vine_manager_get_single_file( struct vine_manager *q, struct vine_worker_info *w, struct vine_file *f );

/* Ask a worker for the contents of a file, and go on without waiting. Return true if a worker was asked. */
int vine_manager_start_fetch( struct vine_manager *q, struct vine_file *f );
/* Handle a message that may be the reply to the oldest fetch of this worker. */
vine_msg_code_t vine_manager_handle_fetch_reply( struct vine_manager *q, struct vine_worker_info *w, const char *line );
/* Return true if the next bytes from this worker are contents of a file being fetched. */
int vine_manager_is_receiving_fetch( struct vine_worker_info *w );
/* Receive such contents, all of them, or with LINK_NOWAIT those that have arrived. */
vine_msg_code_t vine_manager_receive_fetch( struct vine_manager *q, struct vine_worker_info *w, time_t stoptime );

vine_result_code_t vine_manager_get_output_file( struct vine_manager *q, struct vine_worker_info *w, struct vine_task *t, struct vine_mount *m, struct vine_file *f );
vine_result_code_t vine_manager_get_output_files( struct vine_manager *q, struct vine_worker_info *w, struct vine_task *t );
vine_result_code_t vine_manager_get_stdout(struct vine_manager *q, struct vine_worker_info *w, struct vine_task *t);
vine_result_code_t vine_manager_get_monitor_output_file( struct vine_manager *q, struct vine_worker_info *w, struct vine_task *t );

#endif

