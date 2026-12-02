.PHONY: test build demo policy-demo

test:
	go test ./...

build:
	go build ./cmd/numaweft

demo:
	go run ./cmd/numaweft < examples/session.jsonl

policy-demo:
	go run ./cmd/numaweft < examples/policy-session.jsonl
