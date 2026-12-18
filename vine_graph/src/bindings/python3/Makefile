include ../../../../config.mk
include ../../../../rules.mk

# Python always uses 'so' for its modules (even on Darwin)
CCTOOLS_DYNAMIC_SUFFIX = so
# SWIG produces code that causes a lot of warnings, so use -w to turn those off.
LOCAL_CCFLAGS = -w -fPIC -DNDEBUG $(CCTOOLS_PYTHON3_CCFLAGS) -I ../../core
# The module takes TaskVine and dttools from _cvine.so, the module of the TaskVine Python API, so that a process has one
# copy of them. That API does not use the progress bar, so its module lacks it.
LOCAL_LINKAGE = $(CCTOOLS_HOME)/dttools/src/progress_bar.o $(CCTOOLS_PYTHON3_LDFLAGS)

CCTOOLS_FLAKE8_IGNORE_FILES = "vine_graph_capi.py"

CORE = ../../core/libvine_graph.a
DSPYTHONSO = ndcctools/vine_graph/_vine_graph_capi.$(CCTOOLS_DYNAMIC_SUFFIX)
MODULE_DIR = $(CCTOOLS_PYTHON3_PATH)/ndcctools/vine_graph
OBJECTS = vine_graph_wrap.o
TARGETS = $(DSPYTHONSO)

all: $(TARGETS)

vine_graph_wrap.c: vine_graph.i ../../core/vine_graph_executor.h
	@echo "SWIG vine_graph.i (python)"
	@$(CCTOOLS_SWIG) -o $@ -outdir ndcctools/vine_graph -python -threads -relativeimport -I../../core vine_graph.i

$(CORE):
	$(MAKE) -C ../../core

$(DSPYTHONSO): $(OBJECTS) $(CORE)

test:

lint:
	flake8 --ignore=$(CCTOOLS_FLAKE8_IGNORE_ERRORS) --exclude=$(CCTOOLS_FLAKE8_IGNORE_FILES) ndcctools/vine_graph/

clean:
	rm -f $(OBJECTS) $(TARGETS) vine_graph_wrap.c ndcctools/vine_graph/vine_graph_capi.py
	rm -rf ndcctools/vine_graph/__pycache__ ndcctools/vine_graph/adaptors/__pycache__

# A process that uses the module keeps the old file, because the new one does not overwrite it.
install: all
	mkdir -p $(MODULE_DIR)/adaptors
	rm -f $(MODULE_DIR)/*.py $(MODULE_DIR)/adaptors/*.py $(MODULE_DIR)/_vine_graph_capi.$(CCTOOLS_DYNAMIC_SUFFIX)
	cp ndcctools/vine_graph/*.py $(DSPYTHONSO) $(MODULE_DIR)
	cp ndcctools/vine_graph/adaptors/*.py $(MODULE_DIR)/adaptors

.PHONY: all clean install test lint
