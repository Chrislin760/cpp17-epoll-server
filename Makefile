CXXFLAGS ?= -O2 -g
FLAGS = -std=c++17 -pthread -Wall -Wextra -Wpedantic
.PHONY: all test clean
all: server
server: src/main.cpp src/service.hpp
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) $(FLAGS) $< -o $@
test: server
	python3 tests/integration.py
clean:
	rm -f server
