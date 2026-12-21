GO ?= go
BIN_DIR ?= bin
BENCH_COUNT ?= 3

.PHONY: build build-notikv vet test test-int test-tikv bench clean

build:
	mkdir -p $(BIN_DIR)
	$(GO) build -o $(BIN_DIR)/jcellar-mds  ./cmd/jcellar-mds
	$(GO) build -o $(BIN_DIR)/jcellar-node ./cmd/jcellar-node
	$(GO) build -o $(BIN_DIR)/jcellar-ctl  ./cmd/jcellar-ctl

build-notikv:
	$(GO) build -tags notikv ./...

vet:
	$(GO) vet ./...

test:
	$(GO) test -race -shuffle=on -count=1 ./...

test-int:
	@command -v redis-server >/dev/null 2>&1 || (echo "redis-server not found in PATH" && exit 1)
	$(GO) test -race -shuffle=on -count=1 -v ./pkg/cachegroup/mds ./pkg/cachegroup/runtime

test-tikv:
	@test -n "$(JUICEFS_T09_PD)" || (echo "set JUICEFS_T09_PD to disposable PD endpoints" && exit 1)
	$(GO) test -race -count=1 -v ./pkg/cachegroup/mds -run TiKV

bench:
	$(GO) test -run='^$$' -bench=. -benchmem -count=$(BENCH_COUNT) ./pkg/cachegroup/node

clean:
	rm -rf $(BIN_DIR)
