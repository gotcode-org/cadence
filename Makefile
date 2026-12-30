.PHONY: fmt-check vet test race build-nocgo cross mod-verify header-check check \
	precommit-setup precommit security-tools security security-clean help

CROSS_TARGETS := linux/amd64 linux/arm64 darwin/arm64 windows/amd64

VENV_DIR := .venv
PRECOMMIT_CACHE := $(abspath .pre-commit-cache)
PRECOMMIT := GIT_PAGER=cat PRE_COMMIT_HOME=$(PRECOMMIT_CACHE) $(VENV_DIR)/bin/pre-commit
TOOLS_BIN := $(abspath .tools/go-bin)

REQUIRED_GO_TOOLCHAIN := go1.27.5
GOLANGCI_LINT_PKG := github.com/golangci/golangci-lint/v2/cmd/golangci-lint
GOLANGCI_LINT_MOD := github.com/golangci/golangci-lint/v2
GOLANGCI_LINT_VERSION := v2.16.0

GOSEC_PKG := github.com/securego/gosec/v2/cmd/gosec
GOSEC_MOD := github.com/securego/gosec/v2
GOSEC_VERSION := v2.31.0

GOVULNCHECK_PKG := golang.org/x/vuln/cmd/govulncheck
GOVULNCHECK_MOD := golang.org/x/vuln
GOVULNCHECK_VERSION := v1.11.0

fmt-check:
	@unformatted="$$(gofmt -l cmd internal)"; \
	if [ -n "$$unformatted" ]; then \
		echo "Unformatted Go files:"; \
		echo "$$unformatted"; \
		exit 1; \
	fi

vet:
	go vet ./...

test:
	go test -count=1 ./...

race:
	go test -race -count=1 ./...

build-nocgo:
	CGO_ENABLED=0 go build ./...

cross:
	@set -e; for target in $(CROSS_TARGETS); do \
		os=$${target%/*}; \
		arch=$${target#*/}; \
		echo "Building $$os/$$arch (CGO_ENABLED=0)..."; \
		CGO_ENABLED=0 GOOS=$$os GOARCH=$$arch go build ./...; \
	done

mod-verify:
	go mod verify

header-check:
	@set -e; header_lines=$$(wc -l < HEADER); \
	for f in $$(find cmd internal -name '*.go' | sort); do \
		if ! head -n "$$header_lines" "$$f" | cmp -s - HEADER; then \
			echo "Missing or non-verbatim HEADER in $$f"; \
			exit 1; \
		fi; \
	done

check: fmt-check header-check vet test race build-nocgo mod-verify

precommit-setup:
	@if [ ! -x "$(VENV_DIR)/bin/python3" ]; then \
		python3 -m venv "$(VENV_DIR)"; \
	fi
	@$(VENV_DIR)/bin/pip install --no-cache-dir -r requirements-precommit.txt

precommit: precommit-setup
	@$(PRECOMMIT) run --all-files

security-tools:
	@set -e; \
	mkdir -p "$(TOOLS_BIN)"; \
	go_ver="$$(go env GOVERSION)"; \
	if [ "$$go_ver" != "$(REQUIRED_GO_TOOLCHAIN)" ]; then \
		echo "Expected Go toolchain $(REQUIRED_GO_TOOLCHAIN), got $$go_ver"; \
		exit 1; \
	fi; \
	install_if_mismatch() { \
		bin_path="$(TOOLS_BIN)/$$1"; \
		pkg="$$2"; \
		mod="$$3"; \
		ver="$$4"; \
		need_install=0; \
		if [ ! -x "$$bin_path" ]; then \
			need_install=1; \
		else \
			meta="$$(go version -m "$$bin_path" 2>/dev/null || true)"; \
			if ! echo "$$meta" | head -n 1 | grep -Fq "$$bin_path: $(REQUIRED_GO_TOOLCHAIN)"; then \
				need_install=1; \
			fi; \
			if ! echo "$$meta" | grep -Eq "^[[:space:]]*mod[[:space:]]+$${mod}[[:space:]]+$${ver}([[:space:]]|$$)"; then \
				need_install=1; \
			fi; \
		fi; \
		if [ "$$need_install" -eq 1 ]; then \
			echo "Installing $$1@$$ver with $(REQUIRED_GO_TOOLCHAIN) into $(TOOLS_BIN)..."; \
			GOTOOLCHAIN=$(REQUIRED_GO_TOOLCHAIN) GOBIN="$(TOOLS_BIN)" go install "$$pkg@$$ver"; \
		fi; \
		meta="$$(go version -m "$$bin_path")"; \
		echo "$$meta" | head -n 1 | grep -Fq "$$bin_path: $(REQUIRED_GO_TOOLCHAIN)" || { echo "Toolchain verification failed for $$1"; exit 1; }; \
		echo "$$meta" | grep -Eq "^[[:space:]]*mod[[:space:]]+$${mod}[[:space:]]+$${ver}([[:space:]]|$$)" || { echo "Version verification failed for $$1"; exit 1; }; \
	}; \
	install_if_mismatch golangci-lint "$(GOLANGCI_LINT_PKG)" "$(GOLANGCI_LINT_MOD)" "$(GOLANGCI_LINT_VERSION)"; \
	install_if_mismatch gosec "$(GOSEC_PKG)" "$(GOSEC_MOD)" "$(GOSEC_VERSION)"; \
	install_if_mismatch govulncheck "$(GOVULNCHECK_PKG)" "$(GOVULNCHECK_MOD)" "$(GOVULNCHECK_VERSION)"

security: precommit security-tools
	PATH="$$(go env GOROOT)/bin:$$PATH" $(TOOLS_BIN)/golangci-lint run ./...
	PATH="$$(go env GOROOT)/bin:$$PATH" $(TOOLS_BIN)/gosec -exclude-dir=.venv -exclude-dir=.tools -exclude-dir=.pre-commit-cache ./...
	$(MAKE) test
	$(MAKE) race
	$(MAKE) build-nocgo
	$(MAKE) cross
	PATH="$$(go env GOROOT)/bin:$$PATH" $(TOOLS_BIN)/govulncheck ./...

security-clean:
	rm -rf "$(VENV_DIR)" "$(PRECOMMIT_CACHE)" .tools

help:
	@echo "Cadence Makefile targets:"
	@echo "  fmt-check        Verify Go formatting with gofmt"
	@echo "  header-check     Verify license headers on all Go files"
	@echo "  vet              Run go vet ./..."
	@echo "  test             Run unit tests (go test -count=1 ./...)"
	@echo "  race             Run race-enabled tests (go test -race -count=1 ./...)"
	@echo "  build-nocgo      Verify CGO_ENABLED=0 build"
	@echo "  cross            Cross-build CGO_ENABLED=0 for $(CROSS_TARGETS)"
	@echo "  mod-verify       Run go mod verify"
	@echo "  check            Run fast offline Go verification suite"
	@echo "  precommit-setup  Create .venv/ and install pinned pre-commit dependencies (no git hooks)"
	@echo "  precommit        Run manual non-mutating pre-commit suite across all files"
	@echo "  security-tools   Install and verify Go $(REQUIRED_GO_TOOLCHAIN) security binaries in .tools/go-bin/"
	@echo "  security         Run precommit + golangci-lint + gosec + test/race/cross + govulncheck (network)"
	@echo "  security-clean   Remove .venv/, .pre-commit-cache/, and .tools/"
	@echo "  help             Show this help message"
