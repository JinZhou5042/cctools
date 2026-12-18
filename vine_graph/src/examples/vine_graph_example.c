/* A workflow frontend in plain C. The program is the Manager, and started as "program --task spec" on a Worker it runs
 * one of its own functions there. It runs a fan of commands and a diamond of functions, shows a failure and a cancelled
 * node, and has a node that decides at run time which nodes come next. Start it with a port and a Worker with
 * "vine_worker localhost port". */

#include <inttypes.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "vine_graph_executor.h"

#define MAX_INPUTS 16

/*************************************************************/
/* On a Worker */
/*************************************************************/

static int add(const double *x, int count, double *y)
{
	for (int i = 0; i < count; i++) {
		*y += x[i];
	}
	return 0;
}

static int invert(const double *x, int count, double *y)
{
	if (count != 1 || x[0] == 0) {
		fprintf(stderr, "cannot invert zero\n");
		return 1;
	}
	*y = 1 / x[0];
	return 0;
}

/* The functions that nodes may name. Each makes one number of several. */
static const struct {
	const char *name;
	int (*run)(const double *x, int count, double *y);
} functions[] = {{"add", add}, {"invert", invert}};

/* Run the function that the spec names, as in "add 2", with the numbers in the files in0, in1, and so on, and write the
 * file out. Return the exit status of the runner. */
static int run_task(const char *spec)
{
	char name[32];
	int count;
	FILE *f = fopen(spec, "r");
	if (!f || fscanf(f, "%31s %d", name, &count) != 2 || count > MAX_INPUTS) {
		fprintf(stderr, "cannot read the spec\n");
		return 1;
	}
	fclose(f);
	double x[MAX_INPUTS];
	for (int i = 0; i < count; i++) {
		char path[32];
		snprintf(path, sizeof(path), "in%d", i);
		f = fopen(path, "r");
		if (!f || fscanf(f, "%lf", &x[i]) != 1) {
			fprintf(stderr, "input %d holds no number\n", i);
			return 1;
		}
		fclose(f);
	}
	for (size_t i = 0; i < sizeof(functions) / sizeof(functions[0]); i++) {
		if (!strcmp(functions[i].name, name)) {
			double y = 0;
			if (functions[i].run(x, count, &y)) {
				return 1;
			}
			f = fopen("out", "w");
			return !f || fprintf(f, "%.17g\n", y) < 0 || fclose(f) != 0;
		}
	}
	fprintf(stderr, "there is no function %s\n", name);
	return 1;
}

/*************************************************************/
/* At the Manager */
/*************************************************************/

/* The path of this program, which goes to Workers as an input. */
static const char *program;

/* Submit a node that reads the outputs of others as in0, in1, and so on. It runs a command, whose output is what it
 * prints, or without one the function of this program that name says. */
static void submit(struct vine_graph_executor *e, uint64_t node, const char *name, const char *command, const uint64_t *parents, int count)
{
	const char *output = "out";
	char spec[64], names[MAX_INPUTS][8];
	struct vine_graph_input inputs[MAX_INPUTS + 2] = {0};
	for (int i = 0; i < count; i++) {
		snprintf(names[i], sizeof(names[i]), "in%d", i);
		inputs[i].node = parents[i];
		inputs[i].task_path = names[i];
	}
	struct vine_graph_task task = {.name = name, .command = command, .outputs = &output, .output_count = 1, .inputs = inputs, .input_count = count};
	if (!command) {
		snprintf(spec, sizeof(spec), "%s %d", name, count);
		inputs[count] = (struct vine_graph_input){.data = spec, .length = strlen(spec), .task_path = "spec"};
		inputs[count + 1] = (struct vine_graph_input){.path = program, .task_path = "program"};
		task.input_count = count + 2;
		task.command = "./program --task spec";
		task.flags = VINE_GRAPH_TASK_RUNNER;
	}
	if (vine_graph_executor_submit(e, node, &task) != 0) {
		fprintf(stderr, "%s cannot be submitted\n", name);
	}
}

static uint64_t add_node(struct vine_graph_executor *e, const char *name, const char *command, const uint64_t *parents, int count)
{
	uint64_t node = vine_graph_executor_new_node(e);
	submit(e, node, name, command, parents, count);
	return node;
}

/* Read the first output of a node, however long it takes. */
static vine_graph_wait_t read_output(struct vine_graph_executor *e, uint64_t node, struct vine_graph_data *data)
{
	vine_graph_wait_t how;
	do {
		how = vine_graph_executor_read(e, node, 0, VINE_GRAPH_READ_KEEP | VINE_GRAPH_READ_BYTES, 1000, data);
	} while (how == VINE_GRAPH_WAIT_TIMEOUT);
	return how;
}

/* Print what a node wrote, or why it wrote nothing. */
static void show(struct vine_graph_executor *e, const char *what, uint64_t node)
{
	struct vine_graph_data data;
	struct vine_graph_failure failure;
	vine_graph_wait_t how = read_output(e, node, &data);
	if (how == VINE_GRAPH_WAIT_DONE) {
		printf("%s is %s", what, data.bytes);
		vine_graph_data_free(&data);
	} else if (how == VINE_GRAPH_WAIT_FAILED && vine_graph_executor_get_failure(e, node, &failure) == 0) {
		printf("%s has no value, because %s failed: %s\n", what, failure.name, failure.message);
	} else {
		const char *error = vine_graph_executor_get_error(e);
		printf("%s has no value, because the run is over: %s\n", what, error ? error : "it was stopped");
	}
}

/* Submit a node that adds up as many fives as another node says. Its step reads that number, submits the fives, and
 * submits the node again as the sum of them. */
static uint64_t add_fives(struct vine_graph_executor *e, uint64_t number)
{
	const char *output = "out";
	struct vine_graph_input input = {.node = number};
	struct vine_graph_task task = {.name = "fives", .flags = VINE_GRAPH_TASK_CLIENT, .outputs = &output, .output_count = 1, .inputs = &input, .input_count = 1};
	uint64_t node = vine_graph_executor_new_node(e);
	vine_graph_executor_submit(e, node, &task);

	/* A real frontend has a thread for the steps of all its client nodes. */
	uint64_t ready;
	int ended;
	vine_graph_wait_t how;
	do {
		how = vine_graph_executor_next_step(e, 1000, &ready, &ended);
	} while (how == VINE_GRAPH_WAIT_TIMEOUT);
	struct vine_graph_data data;
	if (how != VINE_GRAPH_WAIT_DONE || ended) {
		return node;
	}
	if (read_output(e, number, &data) != VINE_GRAPH_WAIT_DONE) {
		vine_graph_executor_end_step(e, node, VINE_GRAPH_FAILURE_STEP, 0, "it cannot read how many");
		return node;
	}
	int count = atoi(data.bytes);
	vine_graph_data_free(&data);
	uint64_t fives[MAX_INPUTS];
	for (int i = 0; i < count && i < MAX_INPUTS; i++) {
		fives[i] = add_node(e, "five", "echo 5", NULL, 0);
	}
	submit(e, node, "add", NULL, fives, count < MAX_INPUTS ? count : MAX_INPUTS);
	return node;
}

static void *run(void *e)
{
	vine_graph_executor_run(e);
	return NULL;
}

int main(int argc, char **argv)
{
	if (argc == 3 && !strcmp(argv[1], "--task")) {
		return run_task(argv[2]);
	}
	program = argv[0];
	struct vine_graph_options options = {0};
	options.low_port = options.high_port = argc > 1 ? atoi(argv[1]) : VINE_GRAPH_DEFAULT_PORT;
	struct vine_graph_executor *e = vine_graph_executor_open(&options);
	if (!e) {
		fprintf(stderr, "%s\n", options.error);
		return 1;
	}
	pthread_t thread;
	if (pthread_create(&thread, NULL, run, e) != 0) {
		vine_graph_executor_delete(e);
		return 1;
	}
	printf("waiting for Workers on port %d\n", vine_graph_executor_get_port(e));

	/* Sixteen commands, their sum, and a diamond below it. */
	uint64_t fan[16];
	for (int i = 0; i < 16; i++) {
		char command[32];
		snprintf(command, sizeof(command), "echo %d", i);
		fan[i] = add_node(e, "number", command, NULL, 0);
	}
	uint64_t sum = add_node(e, "add", NULL, fan, 16);
	uint64_t sides[] = {add_node(e, "invert", NULL, &sum, 1), add_node(e, "sort", "sort -n in0", &sum, 1)};
	uint64_t bottom = add_node(e, "add", NULL, sides, 2);

	/* Nothing names these anymore, so what they wrote goes once the sum is safe. */
	for (int i = 0; i < 16; i++) {
		vine_graph_executor_drop(e, fan[i]);
	}
	show(e, "the sum", sum);
	show(e, "the bottom of the diamond", bottom);

	/* A failure reaches every node below it, and so does a cancelled node. */
	uint64_t zero = add_node(e, "zero", "echo 0", NULL, 0);
	uint64_t wrong = add_node(e, "invert", NULL, &zero, 1);
	show(e, "the node after the wrong one", add_node(e, "add", NULL, &wrong, 1));
	uint64_t slow = add_node(e, "sleep", "sleep 1000", NULL, 0);
	vine_graph_executor_cancel(e, slow);
	show(e, "the cancelled node", slow);

	show(e, "the sum of three fives", add_fives(e, add_node(e, "three", "echo 3", NULL, 0)));

	vine_graph_executor_stop(e);
	pthread_join(thread, NULL);
	struct vine_graph_progress p = vine_graph_executor_get_progress(e);
	printf("of %" PRIu64 " nodes %" PRIu64 " completed, %" PRIu64 " failed, and %" PRIu64 " was cancelled\n", p.total, p.completed, p.failed, p.cancelled);
	vine_graph_executor_delete(e);
	return 0;
}
