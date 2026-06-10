.PHONY: all build broker test clean deps fmt lint proto run-broker help

# Build variables
BINARY_DIR=build
BROKER_BINARY=$(BINARY_DIR)/gofka-broker

# Version (override with: make build VERSION=x.y.z)
VERSION ?= 1.0.0-rc1

# Go variables
GO=go
GOFLAGS=-trimpath
LDFLAGS=-ldflags "-X main.version=$(VERSION)"

# Default target
all: build

# Build broker
# (mkdir is inlined rather than a "$(BINARY_DIR)" prerequisite: the build/
# directory shares its name with the phony "build" target, which used to
# produce a "Circular broker <- build dependency dropped" warning.)
broker:
	mkdir -p $(BINARY_DIR)
	$(GO) build $(GOFLAGS) $(LDFLAGS) -o $(BROKER_BINARY) ./cmd/gofka-broker

# Build all binaries
build: broker

# Run tests
test:
	$(GO) test ./...

# Clean build artifacts
clean:
	rm -rf $(BINARY_DIR)

# Install dependencies
deps:
	$(GO) mod download
	$(GO) mod tidy

# Format code
fmt:
	$(GO) fmt ./...

# Run linter
lint:
	$(GO) vet ./...

# Generate protobuf code
proto:
	protoc --go_out=. --go_opt=paths=source_relative api/v1/gofka.proto

# Run broker
run-broker: broker
	./$(BROKER_BINARY)

# Help target
help:
	@echo "Available targets:"
	@echo "  build        - Build all binaries"
	@echo "  broker       - Build broker binary (VERSION=$(VERSION))"
	@echo "  test         - Run tests"
	@echo "  clean        - Clean build artifacts"
	@echo "  deps         - Install dependencies"
	@echo "  fmt          - Format code"
	@echo "  lint         - Run linter"
	@echo "  proto        - Generate protobuf code"
	@echo "  run-broker   - Build and run broker"
