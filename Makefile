.PHONY: build test bench lint

build:
	go build ./...

test:
	go test -race ./...

bench:
	go test -bench=. -benchmem ./...

lint:
	golangci-lint run

run:
	go run ./cmd/dedup