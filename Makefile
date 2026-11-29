GO ?= go
BINARY := bin/hookrelay
DATABASE_URL ?= postgres://hookrelay:hookrelay@localhost:5432/hookrelay?sslmode=disable

.PHONY: build test test-integration lint fmt tidy run bench docker-up docker-down clean

build:
	mkdir -p bin
	$(GO) build -trimpath -o $(BINARY) ./cmd/hookrelay

test:
	CGO_ENABLED=1 $(GO) test -race ./...

test-integration:
	DATABASE_URL='$(DATABASE_URL)' CGO_ENABLED=1 $(GO) test -race -count=1 ./...

lint:
	$(GO) vet ./...
	golangci-lint run --timeout=5m

fmt:
	gofmt -w $$(find . -name '*.go' -not -path './.git/*')

tidy:
	$(GO) mod tidy

run:
	$(GO) run ./cmd/hookrelay

bench:
	$(GO) run ./cmd/bench -database-url '$(DATABASE_URL)'

docker-up:
	docker compose up --build -d

docker-down:
	docker compose down

clean:
	rm -rf bin
