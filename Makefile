.PHONY: build test bench lint run proto test-full

build:
	mkdir -p bin
	go build -o bin/dedup ./cmd/dedup

test:
	go test -short -race ./...

bench:
	go test -bench=. -benchmem ./...

lint:
	golangci-lint run

run:
	go run ./cmd/dedup

proto:
	protoc --go_out=. --go_opt=paths=source_relative --go-grpc_out=. --go-grpc_opt=paths=source_relative internal/nodeproto/chunknode.proto

test-full:
	go test -race -timeout 60m ./...
