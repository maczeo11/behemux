.PHONY: help up down nuke logs migrate migrate-down run-api run-agent run-dispatcher run-transcoder test test-race test-int lint sample

COMPOSE := docker compose -f deploy/docker-compose.yml

help:           ## show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

up:             ## start all infrastructure
	$(COMPOSE) up -d

down:           ## stop infrastructure, keep volumes
	$(COMPOSE) down

nuke:           ## stop infrastructure and delete volumes
	$(COMPOSE) down -v

logs:           ## tail infrastructure logs
	$(COMPOSE) logs -f

migrate:        ## apply schema migrations
	go run ./cmd/migrate up

migrate-down:   ## roll back the most recent migration
	go run ./cmd/migrate down

run-api:        ## run the HTTP API
	go run ./cmd/api

run-agent:      ## run the decoupled BYO worker agent
	go run ./cmd/agent

run-dispatcher: ## run the outbox -> NATS JetStream dispatcher
	go run ./cmd/dispatcher

run-transcoder: ## run the NATS JetStream -> FFmpeg worker pool
	go run ./cmd/transcoder

test:           ## unit tests, no docker (no race detector - see test-race)
	go test ./... -short

# The race detector needs cgo with a 64-bit C toolchain. On Windows hosts without
# 64-bit gcc, run concurrency tests inside the Linux Go container.
test-race:      ## unit tests WITH the race detector, via docker
	docker run --rm -v "$(CURDIR):/src" -w /src golang:1.26 go test ./... -short -race -count=1

.PHONY: vuln
vuln:           ## check reachable vulnerabilities in production and integration code
	go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 -test -tags=integration ./...

test-int:       ## requires migrated test PostgreSQL and nats-server on PATH
	go test -tags=integration -count=1 ./...

.PHONY: bench-pipeline bench-recovery bench-dispatch
bench-pipeline: ## six four-video bursts at each of 1, 2 and 4 agents
	go test -tags=integration -run='^$$' -bench='^BenchmarkPipeline$$' -benchtime=1x -count=6 -timeout=10m -v ./cmd/agent

bench-recovery: ## abandon one rendition and wait for real lease expiry
	go test -tags=integration -run='^$$' -bench='^BenchmarkRecovery$$' -benchtime=1x -count=1 -timeout=4m -v ./cmd/agent

bench-dispatch: ## two agents with a 250 ms dispatcher interval
	go test -tags=integration -run='^$$' -bench='^BenchmarkFastDispatch$$' -benchtime=1x -count=6 -timeout=10m -v ./cmd/agent

lint:           ## golangci-lint
	golangci-lint run

sample:         ## run a real ABR transcode on the sample video
	bash scripts/test-transcode.sh
