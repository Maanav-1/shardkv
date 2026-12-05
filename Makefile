# ShardKV - build with GNU make. Requires only g++ with C++11 support and pthreads.
#   make          builds bin/shardkv_server, bin/shardkv_ctl, bin/shardkv_bench, bin/shardkv_check
#   make clean
CXX      ?= g++
CXXFLAGS ?= -std=c++11 -O2 -g -Wall -Wextra -Wno-unused-parameter -pthread
LDFLAGS  ?= -pthread

LIB_SRCS := src/common.cpp src/config.cpp src/net.cpp src/protocol.cpp src/fault.cpp \
            src/storage.cpp src/raft.cpp src/kv.cpp src/server.cpp src/client.cpp
LIB_OBJS := $(LIB_SRCS:src/%.cpp=build/%.o)

BINS := bin/shardkv_server bin/shardkv_ctl bin/shardkv_bench bin/shardkv_check

all: $(BINS)

build/%.o: src/%.cpp src/*.h
	@mkdir -p $(dir $@)
	$(CXX) $(CXXFLAGS) -Isrc -c $< -o $@

build/libshardkv.a: $(LIB_OBJS)
	ar rcs $@ $^

bin/shardkv_server: build/server_main.o build/libshardkv.a
	@mkdir -p bin
	$(CXX) $(CXXFLAGS) $^ -o $@ $(LDFLAGS)

bin/shardkv_ctl: build/tools/ctl.o build/libshardkv.a
	@mkdir -p bin
	$(CXX) $(CXXFLAGS) $^ -o $@ $(LDFLAGS)

bin/shardkv_bench: build/tools/bench.o build/libshardkv.a
	@mkdir -p bin
	$(CXX) $(CXXFLAGS) $^ -o $@ $(LDFLAGS)

bin/shardkv_check: build/tools/check.o build/libshardkv.a
	@mkdir -p bin
	$(CXX) $(CXXFLAGS) $^ -o $@ $(LDFLAGS)

clean:
	rm -rf build bin

.PHONY: all clean
