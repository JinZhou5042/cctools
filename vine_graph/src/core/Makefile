include ../../../config.mk
include ../../../rules.mk

# The executor is a C library like that of TaskVine, which a frontend links with libtaskvine.a and libdttools.a.
SOURCES = vine_graph.c vine_graph_executor.c vine_graph_frontend.c vine_graph_recovery.c vine_graph_output.c vine_graph_files.c vine_graph_key.c vine_graph_vault.c vine_graph_journal.c vine_graph_store.c
PUBLIC_HEADERS = vine_graph_executor.h
HEADERS = vine_graph.h vine_graph_internal.h vine_graph_journal.h vine_graph_output.h vine_graph_store.h vine_graph_vault.h $(PUBLIC_HEADERS)
OBJECTS = $(SOURCES:%.c=%.o)
LIBRARIES = libvine_graph.a
TARGETS = $(LIBRARIES)

# The modules of the language bindings are shared libraries, which hold these objects.
LOCAL_CCFLAGS = -I $(CCTOOLS_HOME)/taskvine/src/manager -fPIC -DNDEBUG

all: $(TARGETS)

libvine_graph.a: $(OBJECTS)

$(OBJECTS): $(HEADERS)

install: all
	mkdir -p $(CCTOOLS_INSTALL_DIR)/lib
	cp $(LIBRARIES) $(CCTOOLS_INSTALL_DIR)/lib/
	mkdir -p $(CCTOOLS_INSTALL_DIR)/include/cctools
	cp $(PUBLIC_HEADERS) $(CCTOOLS_INSTALL_DIR)/include/cctools/

clean:
	rm -f $(OBJECTS) $(TARGETS)

lint:
	clang-format -Werror --dry-run --style='file:$(CCTOOLS_HOME)/.clang-format' $(SOURCES) $(HEADERS)

format:
	clang-format -i $(SOURCES) $(HEADERS)

test:

.PHONY: all clean install test lint format
