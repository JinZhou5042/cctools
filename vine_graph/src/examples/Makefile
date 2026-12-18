include ../../../config.mk
include ../../../rules.mk

LOCAL_CCFLAGS = -I ../core
LOCAL_LINKAGE = ../core/libvine_graph.a $(CCTOOLS_HOME)/taskvine/src/manager/libtaskvine.a $(CCTOOLS_HOME)/dttools/src/libdttools.a

PROGRAMS = vine_graph_example
SOURCES = $(PROGRAMS:%=%.c)
TARGETS = $(PROGRAMS)

all: $(TARGETS)

$(PROGRAMS): $(LOCAL_LINKAGE)

$(PROGRAMS:%=%.o): ../core/vine_graph_executor.h

install: all
	mkdir -p $(CCTOOLS_INSTALL_DIR)/doc/cctools/examples/vine_graph/C
	mkdir -p $(CCTOOLS_INSTALL_DIR)/doc/cctools/examples/vine_graph/python
	cp $(PROGRAMS) $(SOURCES) $(CCTOOLS_INSTALL_DIR)/doc/cctools/examples/vine_graph/C
	cp vine_example_graph.py $(CCTOOLS_INSTALL_DIR)/doc/cctools/examples/vine_graph/python

clean:
	rm -f $(PROGRAMS) *.o

test: all

lint:
	clang-format -Werror --dry-run --style='file:$(CCTOOLS_HOME)/.clang-format' $(SOURCES)

format:
	clang-format -i $(SOURCES)

.PHONY: all clean install test lint format
