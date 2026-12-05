TREEDB_DIR := TreeDB
UNIFIED_BENCH_DIR := cmd/unified_bench
BENCHPROF_DIR := cmd/benchprof
DEEP_BENCHMARK_DIR := cmd/benchmark_run_report
COLLECTION_LOAD_FIXTURE_DIR := cmd/collection_load_fixture
COLLECTION_BENCH_MATRIX_DIR := cmd/collection_bench_matrix
COLLECTION_CANONICAL_BENCH_DIR := cmd/collection_canonical_bench
TREEDB_OUT_OF_CORE_SMOKE_DIR := cmd/treedb_out_of_core_smoke
MONGO_GATEWAY_SERVER := TreeDB/mongo_gateway/server.go
BIN_DIR := bin

BENCH_KEYCOUNTS ?= 1,10,100,1000,10000,100000,1000000
BENCH_VALSIZE ?= 128
BENCH_BATCHSIZE ?= 1000
BENCH_RANGE_QUERIES ?= 200
BENCH_RANGE_SPAN ?= 100
BENCH_OUTDIR ?= docs/images
MONGO_GATEWAY_ADDR ?= 127.0.0.1:27017
MONGO_GATEWAY_DIR ?= /tmp/treedb-mongo-gateway
MONGO_GATEWAY_PROFILE ?= command_wal_durable
MONGO_GATEWAY_DOCUMENT_FORMAT ?= bson
MONGO_GATEWAY_GO_ENV ?= GOWORK=off

.PHONY: help
help:
	@echo "Common targets:"
	@echo "  make fmt            - gofmt all tracked .go files"
# actual 'canonical benchmark'
	@echo "  make deep-benchmark - run TreeDB Canonical Benchmark Report"
# actual 'canonical benchmark'
	@echo "  make test           - run go test in root + key dirs"
	@echo "  make hooks          - install local git hooks (gofmt on commit)"
	@echo "  make vet            - run go vet in root + key dirs"
	@echo "  make tidy           - go mod tidy (repo root)"
	@echo "  make deps           - download deps (repo root)"
	@echo "  make docs-check     - validate docs invariants"
	@echo "  make build          - build useful binaries into ./$(BIN_DIR)"
	@echo "  make build-mongo-gateway - build TreeDB MongoDB gateway server"
	@echo "  make run-mongo-gateway - run TreeDB MongoDB gateway server"
	@echo "  make bench          - run unified bench"
	@echo "  make unified-bench  - build unified bench binary"
	@echo "  make benchprof      - build profile analyzer binary"
	@echo "  make collection-load-fixture - build kept TreeDB collection load fixture"
	@echo "  make collection-bench-matrix - build collection benchmark matrix runner"
# incorrectly named 'canonical benchmark'
	@echo "  make collection-canonical-bench-bin - build canonical collection benchmark runner"
	@echo "  make bench-collections-canonical - run canonical TreeDB collections vs SQLite benchmark"
# incorrectly named 'canonical benchmark'
	@echo "  make bench-out-of-core-smoke - run CI-sized TreeDB out-of-core guardrail smoke"
	@echo "  make clean          - remove ./$(BIN_DIR) and temp dirs"

.PHONY: fmt
fmt:
	gofmt -w $$(git ls-files '*.go')

.PHONY: deep-benchmark
deep-benchmark:
	bash ./scripts/treedb_benchmark_run_report.sh

.PHONY: hooks
hooks:
	git config core.hooksPath .githooks
	chmod +x .githooks/pre-commit

.PHONY: test test-root test-treedb test-unified-bench
test: test-root test-treedb test-unified-bench

test-root:
	go test ./...

test-treedb:
	cd $(TREEDB_DIR) && go test ./...

test-unified-bench:
	cd $(UNIFIED_BENCH_DIR) && go test ./...

.PHONY: test-race
test-race:
	go test -race ./TreeDB/db ./TreeDB/caching ./TreeDB/internal/merging

.PHONY: vet vet-root vet-treedb vet-unified-bench
vet: vet-root vet-treedb vet-unified-bench

vet-root:
	go vet ./...

vet-treedb:
	cd $(TREEDB_DIR) && go vet ./...

vet-unified-bench:
	cd $(UNIFIED_BENCH_DIR) && go vet ./...

.PHONY: tidy
tidy:
	go mod tidy

.PHONY: deps
deps:
	go mod download

.PHONY: docs-check
docs-check:
	bash ./scripts/docs_check.sh

.PHONY: build build-treedb build-mongo-gateway treemap treemap-bin unified-bench benchprof collection-load-fixture collection-bench-matrix collection-canonical-bench-bin collection-canonical-bench treedb-out-of-core-smoke-bin treedb-out-of-core-smoke
build: build-treedb build-mongo-gateway unified-bench benchprof collection-load-fixture collection-bench-matrix collection-canonical-bench-bin treedb-out-of-core-smoke-bin

build-treedb:
	mkdir -p $(BIN_DIR)
	cd $(TREEDB_DIR) && go build -o ../$(BIN_DIR)/treedb-stress ./cmd/stress
	cd $(TREEDB_DIR) && go build -o ../$(BIN_DIR)/treedb-verify ./cmd/verify
	cd $(TREEDB_DIR) && go build -o ../$(BIN_DIR)/treemap ./cmd/treemap


build-native-server:
	mkdir -p $(BIN_DIR)
	go build -o $(BIN_DIR)/treedb-native-server ./cmd/treedb-native-server/main.go

build-mongo-gateway:
	mkdir -p $(BIN_DIR)
	$(MONGO_GATEWAY_GO_ENV) go build -o $(BIN_DIR)/treedb-mongo-gateway ./$(MONGO_GATEWAY_SERVER)

treemap:
	go build -o treemap ./TreeDB/cmd/treemap

treemap-bin:
	mkdir -p $(BIN_DIR)
	cd $(TREEDB_DIR) && go build -o ../$(BIN_DIR)/treemap ./cmd/treemap

unified-bench:
	mkdir -p $(BIN_DIR)
	cd $(UNIFIED_BENCH_DIR) && go build -o ../../$(BIN_DIR)/unified-bench .

benchprof:
	mkdir -p $(BIN_DIR)
	cd $(BENCHPROF_DIR) && go build -o ../../$(BIN_DIR)/benchprof .

collection-load-fixture:
	mkdir -p $(BIN_DIR)
	cd $(COLLECTION_LOAD_FIXTURE_DIR) && go build -o ../../$(BIN_DIR)/collection-load-fixture .

collection-bench-matrix:
	mkdir -p $(BIN_DIR)
	cd $(COLLECTION_BENCH_MATRIX_DIR) && go build -o ../../$(BIN_DIR)/collection-bench-matrix .

collection-canonical-bench-bin:
	mkdir -p $(BIN_DIR)
	cd $(COLLECTION_CANONICAL_BENCH_DIR) && go build -o ../../$(BIN_DIR)/collection-canonical-bench .

collection-canonical-bench: collection-canonical-bench-bin

treedb-out-of-core-smoke-bin:
	mkdir -p $(BIN_DIR)
	cd $(TREEDB_OUT_OF_CORE_SMOKE_DIR) && go build -o ../../$(BIN_DIR)/treedb-out-of-core-smoke .

treedb-out-of-core-smoke: treedb-out-of-core-smoke-bin

.PHONY: bench
bench: unified-bench
	./$(BIN_DIR)/unified-bench

.PHONY: bench-collections-canonical
bench-collections-canonical:
	./scripts/bench_collections_canonical.sh

.PHONY: bench-out-of-core-smoke
bench-out-of-core-smoke:
	./scripts/bench_out_of_core_smoke.sh

.PHONY: run-mongo-gateway

run-mongo-gateway:
	$(MONGO_GATEWAY_GO_ENV) go run ./$(MONGO_GATEWAY_SERVER) -addr "$(MONGO_GATEWAY_ADDR)" -dir "$(MONGO_GATEWAY_DIR)" -profile "$(MONGO_GATEWAY_PROFILE)" -document-format "$(MONGO_GATEWAY_DOCUMENT_FORMAT)"

.PHONY: clean
clean:
	rm -rf $(BIN_DIR)/
