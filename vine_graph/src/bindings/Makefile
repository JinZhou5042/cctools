include ../../../config.mk
include ../../../rules.mk

all clean install test: $(CCTOOLS_SWIG_VINE_GRAPH_BINDINGS)

$(CCTOOLS_SWIG_VINE_GRAPH_BINDINGS):
	@$(MAKE) -C $@ $(MAKECMDGOALS)

test: all

lint:
	@$(MAKE) -C python3 lint

format:

.PHONY: all install clean test lint format $(CCTOOLS_SWIG_VINE_GRAPH_BINDINGS)
