.PHONY: test race vet build-nocgo cross live

CROSS_TARGETS := linux/amd64 linux/arm64 darwin/arm64 windows/amd64

test:
	go test ./...

race:
	go test -race ./...

vet:
	go vet ./...

build-nocgo:
	CGO_ENABLED=0 go build ./...

cross:
	@set -e; for target in $(CROSS_TARGETS); do \
		os=$${target%/*}; \
		arch=$${target#*/}; \
		echo "Building $$os/$$arch (CGO_ENABLED=0)..."; \
		CGO_ENABLED=0 GOOS=$$os GOARCH=$$arch go build ./...; \
	done

live:
	go test -v -race -tags live ./...
