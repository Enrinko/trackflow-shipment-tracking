COMPOSE := docker compose
TOOLS   := $(COMPOSE) run --rm tools

.PHONY: up down logs ps build test test-integration test-e2e test-all lint vet fmt tidy cover loadgen psql proto

up: ## Build and start the full stack
	$(COMPOSE) up -d --build

down: ## Stop and remove containers (volumes preserved)
	$(COMPOSE) down

logs: ## Tail service logs
	$(COMPOSE) logs -f ingest tracker

ps: ## Show service status
	$(COMPOSE) ps

build: ## Build service images
	$(COMPOSE) build

test: ## Unit tests with race detector
	$(TOOLS) go test -race -count=1 ./...

test-integration: ## Integration tests (need postgres/redis/nats up)
	$(COMPOSE) up -d postgres redis nats
	$(TOOLS) go test -race -count=1 -tags=integration ./internal/...

test-e2e: ## End-to-end test against the running stack
	$(COMPOSE) up -d --build
	$(TOOLS) go test -race -count=1 -tags=e2e ./test/e2e/...

test-all: test test-integration test-e2e ## Everything

cover: ## Unit + integration coverage report
	$(COMPOSE) up -d postgres redis nats
	$(TOOLS) go test -race -count=1 -tags=integration -coverprofile=coverage.out -covermode=atomic ./...
	$(TOOLS) go tool cover -func=coverage.out

lint: ## golangci-lint (own image, config committed)
	docker run --rm -v "$(CURDIR)":/src -w /src -e GOFLAGS=-buildvcs=false golangci/golangci-lint:v2.12.2-alpine golangci-lint run

vet: ## go vet
	$(TOOLS) go vet ./...

fmt: ## gofmt check (fails on diff)
	$(TOOLS) sh -c 'test -z "$$(gofmt -l .)" || (gofmt -l . && exit 1)'

tidy: ## go mod tidy
	$(TOOLS) go mod tidy

loadgen: ## Send synthetic load through gRPC ingest (EVENTS=N SHIPMENTS=M)
	$(COMPOSE) run --rm tools go run ./cmd/loadgen -target ingest:9090 -events $${EVENTS:-5000} -shipments $${SHIPMENTS:-200}

psql: ## psql into the dev database
	$(COMPOSE) exec postgres psql -U trackflow trackflow

proto: ## Regenerate gRPC code from api/proto (buf + local plugins, in container)
	$(TOOLS) sh -c 'go install google.golang.org/protobuf/cmd/protoc-gen-go@latest \
		&& go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest \
		&& go install github.com/bufbuild/buf/cmd/buf@v1.71.0 \
		&& buf lint && buf generate'
