.PHONY: test build demo

test:
	go test ./...

build:
	go build ./cmd/numaweft

demo:
	go run ./cmd/numaweft < examples/session.jsonl
