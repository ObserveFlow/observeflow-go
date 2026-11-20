# Tool versions are pinned so results are the same on every machine.
STATICCHECK_VERSION := v0.8.2

GO  ?= go
BIN := $(CURDIR)/bin
# The race detector needs cgo and a C compiler; run `make test TESTFLAGS=` without one.
TESTFLAGS ?= -race

export PATH := $(BIN):$(PATH)

.PHONY: tools lint test clean

## tools: install staticcheck into ./bin
tools:
	GOBIN=$(BIN) $(GO) install honnef.co/go/tools/cmd/staticcheck@$(STATICCHECK_VERSION)

## lint: vet and staticcheck
lint:
	$(GO) vet ./...
	staticcheck ./...

## test: run the tests
test:
	$(GO) test $(TESTFLAGS) -count=1 ./...

clean:
	rm -rf $(BIN)
