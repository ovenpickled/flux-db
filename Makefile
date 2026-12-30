# Build everything -> make all
# Build only the server -> make server
# Build only avl tests -> make test_avl
# Run all tests -> make test
# Build the container image -> make docker
# Build with sanitizers (for testing) -> make debug
# Build clean artifacts -> make clean

CXX = g++
VERSION ?= dev
CXXFLAGS = -std=c++17 -Wall -Wextra -Wpedantic -O2 -g -Iinclude -DFLUX_VERSION=\"$(VERSION)\"
SANFLAGS = -fsanitize=address,undefined

# Sources
SERVER_SRC = server.cpp hashtable.cpp avl.cpp zset.cpp heap.cpp thread_pool.cpp wal.cpp metrics.cpp raft.cpp raft_io.cpp
CLIENT_SRC = client.cpp
TEST_AVL_SRC = tests/test_avl.cpp avl.cpp
TEST_OFFSET_SRC = tests/test_offset.cpp avl.cpp
TEST_HEAP_SRC = tests/test_heap.cpp heap.cpp
TEST_WAL_SRC = tests/test_wal.cpp wal.cpp metrics.cpp
TEST_METRICS_SRC = tests/test_metrics.cpp metrics.cpp
BENCHMARK_SRC = tests/benchmark.cpp

# Commands, not files. Without this, `make jepsen` can silently do nothing
# because a directory named jepsen/ exists.
.PHONY: all test debug clean docker jepsen jepsen-test raft-mutants

# Default target
all: server client test_avl test_offset test_heap test_wal test_metrics benchmark raft_sim

# Server
server: $(SERVER_SRC) $(wildcard include/*.h)
	$(CXX) $(CXXFLAGS) $(SERVER_SRC) -o $@ -lpthread

# Client
client: $(CLIENT_SRC)
	$(CXX) $(CXXFLAGS) $^ -o $@

# AVL tests
test_avl: $(TEST_AVL_SRC)
	$(CXX) $(CXXFLAGS) $^ -o $@

# Offset tests
test_offset: $(TEST_OFFSET_SRC)
	$(CXX) $(CXXFLAGS) $^ -o $@

# Heap tests
test_heap: $(TEST_HEAP_SRC)
	$(CXX) $(CXXFLAGS) $^ -o $@

# WAL tests
test_wal: $(TEST_WAL_SRC)
	$(CXX) $(CXXFLAGS) $^ -o $@

# Metrics tests
test_metrics: $(TEST_METRICS_SRC)
	$(CXX) $(CXXFLAGS) $^ -o $@

# Run every test: unit tests + integration tests (each spawns its own server)
test: server client test_avl test_offset test_heap test_wal test_metrics benchmark raft_sim
	./test_avl && ./test_offset && ./test_heap && ./test_wal && ./test_metrics
	./raft_sim
	python3 tests/test_cmds.py
	python3 tests/test_client.py
	python3 tests/test_persistence.py
	python3 tests/test_metrics.py
	python3 tests/test_replication.py
	python3 tests/test_raft.py
	python3 tools/run_benchmarks.py --runs 1 --requests 3000 --no-follower --data-root /tmp/flux-bench-smoke > /dev/null

# Benchmark
benchmark: $(BENCHMARK_SRC)
	$(CXX) $(CXXFLAGS) $^ -o $@ -pthread

# Raft core under the deterministic simulator (see include/raft.h)
RAFT_SRC = tests/raft_sim.cpp raft.cpp
RAFT_MUTANTS = SMALL_QUORUM VOTE_ANY_LOG FORGET_VOTE SEND_BEFORE_FSYNC STALE_READ ALWAYS_TRUNCATE COMMIT_OLD_TERM SNAPSHOT_REWINDS WRONG_SNAPSHOT_TERM

raft_sim: $(RAFT_SRC) include/raft.h
	$(CXX) $(CXXFLAGS) $(RAFT_SRC) -o $@

# Plant each known bug in turn: the simulator must catch every one of them
raft-mutants: $(RAFT_SRC) include/raft.h
	@for m in $(RAFT_MUTANTS); do \
	  $(CXX) $(CXXFLAGS) -DRAFT_MUTANT_$$m $(RAFT_SRC) -o raft_mutant || exit 1; \
	  if out=$$(./raft_mutant --seeds 20000 2>&1); then echo "NOT CAUGHT  $$m"; exit 1; fi; \
	  printf 'caught  %-18s %s\n' $$m "$$(echo "$$out" | head -n1)"; \
	done; rm -f raft_mutant

# Debug build with sanitizers
debug: CXXFLAGS += $(SANFLAGS)
debug: clean all

# Clean
clean:
	rm -f server client test_avl test_offset test_heap test_wal test_metrics benchmark raft_sim raft_mutant

# Container image (VERSION is stamped into fluxdb_build_info)
docker:
	docker build --build-arg VERSION=$(VERSION) -t fluxdb:$(VERSION) .

# Jepsen-style fault injection + linearizability checking (needs Go; see jepsen/README.md)
jepsen-test:
	cd jepsen && go vet ./... && go test -count=1 ./...

jepsen: server
	cd jepsen && go run . -scenario all -server ../server
