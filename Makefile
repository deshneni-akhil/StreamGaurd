# Event Processing Platform Makefile

.PHONY: build run test clean local-infra-up local-infra-down generate-load

# Variables
GO=go
DOCKER_COMPOSE=docker-compose
BIN_DIR=./bin
GATEWAY_BIN=$(BIN_DIR)/gateway
PROCESSOR_BIN=$(BIN_DIR)/processor
LOAD_GEN_BIN=$(BIN_DIR)/loadgen

# Build all binaries
build: $(BIN_DIR)
	$(GO) build -o $(GATEWAY_BIN) ./cmd/gateway
	$(GO) build -o $(PROCESSOR_BIN) ./cmd/processor
	$(GO) build -o $(LOAD_GEN_BIN) ./cmd/tools/loadgen

$(BIN_DIR):
	mkdir -p $(BIN_DIR)

# Run services
run: build
	./scripts/run_services.sh

# Run tests
test:
	$(GO) test -v ./...

# Clean build artifacts
clean:
	rm -rf $(BIN_DIR)

# Start local infrastructure
local-infra-up:
	$(DOCKER_COMPOSE) -f deployments/docker/docker-compose.yml up -d

# Stop local infrastructure
local-infra-down:
	$(DOCKER_COMPOSE) -f deployments/docker/docker-compose.yml down

# Generate sample load
generate-load: build
	$(LOAD_GEN_BIN) --rate=1000 --duration=60s

# Run with profiling enabled
run-profile: build
	GATEWAY_ENABLE_PPROF=true ./scripts/run_services.sh

# Show component status
status:
	./scripts/status.sh
