#!/bin/sh

# work_queue_factory runs the worker as "./work_queue_worker" when it transfers the binary with the job, and as
# "work_queue_worker" from the job's PATH with --runos. The dryrun batch queue logs the command of each job without
# running it, so the test needs no manager and no runos.

. ../../dttools/test/test_runner_common.sh

FACTORY=../../batch_job/src/work_queue_factory

prepare()
{
	rm -rf factory_worker_path
	mkdir factory_worker_path
	return 0
}

# Run the factory for a few seconds with the given options and print the command of its first job.
job_command()
{
	scratch=factory_worker_path/scratch.$1
	shift
	PATH=$(pwd)/../src:$PATH timeout 5 ${FACTORY} -T dryrun -w 1 -W 1 -S ${scratch} -d batch -o ${scratch}.debug "$@" localhost 9599 > /dev/null 2>&1 || true
	sed -n 's/.*started dry run of job [0-9]*: //p' ${scratch}.debug | head -1
}

run()
{
	transferred=$(job_command transferred)
	echo "transferred binary: ${transferred}"
	case "${transferred}" in
		"./work_queue_worker localhost 9599"*) ;;
		*) echo "the transferred worker is not run as ./work_queue_worker"; return 1;;
	esac

	runos=$(job_command runos --runos rhel7)
	echo "runos: ${runos}"
	case "${runos}" in
		*" rhel7 work_queue_worker localhost 9599"*) ;;
		*) echo "the worker from runos is not run as work_queue_worker"; return 1;;
	esac

	return 0
}

clean()
{
	rm -rf factory_worker_path
	return 0
}

dispatch "$@"

# vim: set noexpandtab tabstop=4:
