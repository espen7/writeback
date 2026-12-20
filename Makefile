.PHONY: fmt vet test bench build tidy generate

fmt:
	gofmt -s -w .

vet:
	go vet ./...

test:
	go test -race -count=1 ./...

bench:
	go test -run=^$$ -bench=. -benchmem ./pkg/...

build:
	go build ./...

tidy:
	go mod tidy

generate:
	go generate ./...
