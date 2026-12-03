.PHONY: build vet test lint gosec ci tidy

GO ?= go
GOLANGCI_LINT_VERSION ?= v2.12.2
GOSEC_VERSION ?= v2.27.1
BIN_DIR ?= $(CURDIR)/bin

export PATH := $(BIN_DIR):$(PATH)

build:
	$(GO) build ./...

vet:
	$(GO) vet ./...

test:
	$(GO) test -race ./...

lint: $(BIN_DIR)/golangci-lint
	$(BIN_DIR)/golangci-lint run ./... --timeout=10m

gosec: $(BIN_DIR)/gosec
	$(BIN_DIR)/gosec -exclude-generated ./...

ci: build vet test lint gosec

tidy:
	$(GO) mod tidy

$(BIN_DIR)/golangci-lint:
	mkdir -p $(BIN_DIR)
	curl -sSfL https://golangci-lint.run/install.sh | sh -s -- -b $(BIN_DIR) $(GOLANGCI_LINT_VERSION)

$(BIN_DIR)/gosec:
	mkdir -p $(BIN_DIR)
	curl -sSfL https://raw.githubusercontent.com/securego/gosec/master/install.sh | sh -s -- -b $(BIN_DIR) $(GOSEC_VERSION)
