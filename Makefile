.PHONY: build run test

build:
	go build -o bin/minimq .

run: build
	./bin/minimq

test:
	go test -race ./...
	./testing/test.sh
