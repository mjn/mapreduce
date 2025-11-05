# MapReduce Makefile

# Directories
BUILD_DIR = build
APPS_DIR = src/apps
MAIN_DIR = src/main
MAPREDUCE_DIR = src/mapreduce

# Plugin source files
PLUGINS = wc crash nocrash mtiming rtiming indexer

# Binaries
BINARIES = master worker sequential

# MapReduce package source files
MAPREDUCE_SOURCES = $(wildcard $(MAPREDUCE_DIR)/*.go)

# Default target
.PHONY: all
all: $(BUILD_DIR) $(addprefix $(BUILD_DIR)/, $(addsuffix .so, $(PLUGINS))) $(addprefix $(BUILD_DIR)/, $(BINARIES))

# Create build directory
$(BUILD_DIR):
	mkdir -p $(BUILD_DIR)

# Build individual plugins
$(BUILD_DIR)/%.so: $(APPS_DIR)/%.go $(MAPREDUCE_SOURCES)
	@echo "Building $@..."
	cd $(APPS_DIR) && go build -buildmode=plugin -o ../../$@ $*.go

# Build master binary
$(BUILD_DIR)/master: $(MAIN_DIR)/master.go $(MAPREDUCE_SOURCES)
	@echo "Building master..."
	go build -o $(BUILD_DIR)/master $(MAIN_DIR)/master.go

# Build worker binary
$(BUILD_DIR)/worker: $(MAIN_DIR)/worker.go $(MAPREDUCE_SOURCES)
	@echo "Building worker..."
	go build -o $(BUILD_DIR)/worker $(MAIN_DIR)/worker.go

# Build sequential binary
$(BUILD_DIR)/sequential: $(MAIN_DIR)/sequential.go $(MAPREDUCE_SOURCES)
	@echo "Building sequential..."
	go build -o $(BUILD_DIR)/sequential $(MAIN_DIR)/sequential.go

# Clean build artifacts
.PHONY: clean
clean:
	rm -rf $(BUILD_DIR)
	@echo "Cleaned build directory"

# Build specific plugin (usage: make plugin PLUGIN=wc)
.PHONY: plugin
plugin: $(BUILD_DIR)
	@if [ -z "$(PLUGIN)" ]; then \
		echo "Usage: make plugin PLUGIN=<name>"; \
		exit 1; \
	fi
	cd $(APPS_DIR) && go build -buildmode=plugin -o ../../$(BUILD_DIR)/$(PLUGIN).so $(PLUGIN).go
	@echo "Built $(PLUGIN).so"

# Help target
.PHONY: help
help:
	@echo "MapReduce Build System"
	@echo ""
	@echo "Targets:"
	@echo "  all          - Build all plugins and binaries (default)"
	@echo "  clean        - Remove build directory"
	@echo "  plugin       - Build specific plugin (usage: make plugin PLUGIN=wc)"
	@echo "  help         - Show this help message"
	@echo ""
	@echo "Available plugins: $(PLUGINS)"
	@echo "Available binaries: $(BINARIES)"
	@echo ""
	@echo "Usage:"
	@echo "  Sequential: ./build/sequential plugin.so input_files..."
	@echo "  Master:     ./build/master input_files..."
	@echo "  Worker:     ./build/worker plugin.so"
