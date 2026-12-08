/*
Copyright (C) 2022- The University of Notre Dame
This software is distributed under the GNU General Public License.
See the file COPYING for details.
*/

#ifndef VINE_SCHEDULE_H
#define VINE_SCHEDULE_H

/*
Implementation of the manager's scheduling algorithm.
A single entry point maps a given task to the best available
worker, taking into account all scheduling priorities and constraints.
This module is private to the manager and should not be invoked by the end user.
*/

#include "vine_manager.h"
#include "vine_task.h"
#include "vine_worker_info.h"

struct vine_worker_info *vine_schedule_task_to_worker( struct vine_manager *q, struct vine_task *t );
void vine_schedule_check_for_large_tasks( struct vine_manager *q );
int vine_schedule_check_fixed_location(struct vine_manager *q, struct vine_task *t);
int vine_schedule_in_ramp_down(struct vine_manager *q);
struct vine_task *vine_schedule_find_library(struct vine_manager *q, struct vine_worker_info *w, const char *library_name);
/* Return non-zero if some worker has room for a task now, see vine_schedule.c. */
int vine_schedule_any_worker_accepts_tasks(struct vine_manager *q);
int check_worker_against_task(struct vine_manager *q, struct vine_worker_info *w, struct vine_task *t);
/* Keep the capacity index, which orders the workers of worker_table by their free cores and function slots so that
 * VINE_SCHEDULE_FILES finds the best worker without a pass over all workers. A worker is added when it enters
 * worker_table and removed when it leaves it. An update moves the worker to its place after its committed resources,
 * its libraries, their slots, or its reported resources changed, and does nothing for a worker outside the index.
 * Updating all workers follows a change of the resource submit multiplier. */
void vine_schedule_capacity_index_add(struct vine_manager *q, struct vine_worker_info *w);
void vine_schedule_capacity_index_remove(struct vine_manager *q, struct vine_worker_info *w);
void vine_schedule_capacity_index_update(struct vine_manager *q, struct vine_worker_info *w);
void vine_schedule_capacity_index_update_all(struct vine_manager *q);
/* Quarantine of tasks charged unexpected losses of workers (t->worker_losses_charged). The charging rule cannot tell a
 * task that makes its worker exit from a task that shared the worker with it, so after its second charged loss a task
 * runs only on a worker that runs no other task, and that worker takes no other task while it runs. The first charged
 * loss is a plain retry: an isolated loss charges every task of its worker, and quarantining them all would leave as
 * many workers running one task each, which costs more than the loss. A task that kills its workers takes one more
 * worker before it is isolated, and its later losses are then its own, while a task that shared a worker with it runs
 * alone and completes. When no worker is free, the task reserves one, which takes no new task until its tasks end, so
 * a quarantined task never waits for a worker to become free by chance. The reservation ends when the task is
 * committed to a worker, when it leaves the ready state, or when its worker is removed. The checks cost O(1) per
 * worker tried, and finding a worker to reserve walks the capacity index once per task. */
void vine_schedule_quarantine_commit(struct vine_manager *q, struct vine_worker_info *w, struct vine_task *t);
void vine_schedule_quarantine_reap(struct vine_manager *q, struct vine_worker_info *w, struct vine_task *t);
void vine_schedule_quarantine_release(struct vine_task *t);
void vine_schedule_quarantine_remove_worker(struct vine_manager *q, struct vine_worker_info *w);
#endif
