.PHONY: build test bench lint run

build:
	mkdir -p bin
	go build -o bin/dedup ./cmd/dedup

test:
	go test -race ./...

bench:
	go test -bench=. -benchmem ./...

lint:
	golangci-lint run

run:
	go run ./cmd/dedup