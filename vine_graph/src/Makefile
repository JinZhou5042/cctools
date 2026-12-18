include ../../config.mk
include ../../rules.mk

TARGETS=core bindings examples

all: $(TARGETS)

bindings examples: core

$(TARGETS): %:
	$(MAKE) -C $@ $(MAKECMDGOALS)

install:
	for d in $(TARGETS); do $(MAKE) -C $$d install; done

clean:
	for d in $(TARGETS); do $(MAKE) -C $$d clean; done

lint: $(TARGETS)

format: $(TARGETS)

test: $(TARGETS)

.PHONY: all clean install test lint format $(TARGETS)
