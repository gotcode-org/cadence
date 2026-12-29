.PHONY: fmt-check vet test race build-nocgo cross mod-verify header-check check

CROSS_TARGETS := linux/amd64 linux/arm64 darwin/arm64 windows/amd64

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
