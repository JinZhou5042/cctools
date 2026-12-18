include ../../../config.mk
include ../../../rules.mk

SOURCE_DIR := $(CCTOOLS_HOME)/taskvine/src/vine_graph

# The executor is a C library like that of TaskVine, which a frontend links with libtaskvine.a and libdttools.a.
SOURCES := vine_graph.c vine_graph_executor.c vine_graph_files.c vine_graph_journal.c vine_graph_vault.c
PUBLIC_HEADERS := vine_graph_executor.h
HEADERS := vine_graph.h vine_graph_journal.h vine_graph_vault.h $(PUBLIC_HEADERS)
OBJECTS := $(SOURCES:%.c=%.o)
LIBRARIES := libvine_graph.a

LOCAL_CCFLAGS += -I $(CCTOOLS_HOME)/taskvine/src/manager -I $(SOURCE_DIR)

.PHONY: all install clean lint format test library library-install python python-install

all: library python

library: $(LIBRARIES)

libvine_graph.a: $(OBJECTS)

$(OBJECTS): %.o: %.c $(HEADERS)
	$(CCTOOLS_CC) -o $@ -c $(CCTOOLS_INTERNAL_CCFLAGS) $(LOCAL_CCFLAGS) -fPIC -DNDEBUG $<

library-install: library
	mkdir -p $(CCTOOLS_INSTALL_DIR)/lib
	cp $(LIBRARIES) $(CCTOOLS_INSTALL_DIR)/lib/
	mkdir -p $(CCTOOLS_INSTALL_DIR)/include/cctools
	cp $(PUBLIC_HEADERS) $(CCTOOLS_INSTALL_DIR)/include/cctools/

# The Python package takes the executor as a module, which uses the TaskVine in the module of the TaskVine Python API.
CCTOOLS_DYNAMIC_SUFFIX = so
PY_MODULE_DIR := $(CCTOOLS_HOME)/taskvine/src/bindings/python3/ndcctools/taskvine/vine_graph
MODULE_DIR   := $(CCTOOLS_PYTHON3_PATH)/ndcctools/taskvine/vine_graph
TEST_MODULE_DIR := $(CCTOOLS_HOME)/test_support/python_modules/$(CCTOOLS_PYTHON_TEST_DIR)/ndcctools/taskvine/vine_graph
MODULE_NAME  := vine_graph_capi
SWIG_WRAP := vine_graph_wrap.c
WRAP_OBJ  := vine_graph_wrap.o
PYMODULE  := _$(MODULE_NAME).$(CCTOOLS_DYNAMIC_SUFFIX)
PYMODULE_BINDING := $(PY_MODULE_DIR)/$(PYMODULE)
# The TaskVine Python API does not use the progress bar, so its module lacks it.
PYTHON_LINKAGE := $(CCTOOLS_HOME)/dttools/src/progress_bar.o

python: $(PYMODULE_BINDING)

$(PYMODULE_BINDING): $(PYMODULE)
	cp $(PYMODULE) $(PYMODULE_BINDING)
	cp $(MODULE_NAME).py $(PY_MODULE_DIR)/$(MODULE_NAME).py

$(SWIG_WRAP): vine_graph.i $(PUBLIC_HEADERS)
	$(CCTOOLS_SWIG) -python -threads -relativeimport -I$(SOURCE_DIR) -outdir $(SOURCE_DIR) -o $@ $<

$(WRAP_OBJ): $(SWIG_WRAP)
	$(CCTOOLS_CC) -o $@ -c $(CCTOOLS_INTERNAL_CCFLAGS) $(LOCAL_CCFLAGS) $(CCTOOLS_PYTHON3_CCFLAGS) -w -fPIC -DNDEBUG $<

$(PYMODULE): $(WRAP_OBJ) $(OBJECTS)
	$(CCTOOLS_LD) -o $@ $(CCTOOLS_DYNAMIC_FLAG) $(CCTOOLS_INTERNAL_LDFLAGS) $(LOCAL_LDFLAGS) $^ $(PYTHON_LINKAGE) $(CCTOOLS_PYTHON3_LDFLAGS) $(CCTOOLS_EXTERNAL_LINKAGE)

python-install: python
	mkdir -p $(MODULE_DIR)
	rm -f $(MODULE_DIR)/vine_graph_capi.py $(MODULE_DIR)/_vine_graph_capi.$(CCTOOLS_DYNAMIC_SUFFIX)
	cp $(PYMODULE) $(MODULE_DIR)
	cp $(MODULE_NAME).py $(MODULE_DIR)
	mkdir -p $(TEST_MODULE_DIR)
	rm -f $(TEST_MODULE_DIR)/vine_graph_capi.py $(TEST_MODULE_DIR)/_vine_graph_capi.$(CCTOOLS_DYNAMIC_SUFFIX)
	cp $(PYMODULE) $(TEST_MODULE_DIR)
	cp $(MODULE_NAME).py $(TEST_MODULE_DIR)

install: library-install python-install

clean:
	rm -f *.o $(LIBRARIES)
	rm -rf __pycache__
	rm -f $(SWIG_WRAP) $(WRAP_OBJ) $(PYMODULE) $(PYMODULE_BINDING) $(MODULE_NAME).py

lint:
	clang-format -Werror --dry-run --style='file:$(CCTOOLS_HOME)/.clang-format' $(SOURCE_DIR)/*.[ch]

format:
	clang-format -i $(SOURCE_DIR)/*.[ch]

test:
