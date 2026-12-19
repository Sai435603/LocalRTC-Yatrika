.PHONY: build test test-integration sqlc migrate-up migrate-down frontend-build compose-up compose-down demo-seed

DATABASE_URL ?= postgres://yatrika:yatrika_dev_change_me@localhost:5432/yatrika?sslmode=disable

build:
	go build -o bin/api ./cmd/api
	go build -o bin/worker ./cmd/worker
	go build -o bin/websocket ./cmd/websocket
	go build -o bin/importer ./cmd/importer
	go build -o bin/simulator ./cmd/simulator

test:
	go test -race -v ./...

test-integration:
	go test -tags=integration -v ./test/integration/...

sqlc:
	sqlc generate

migrate-up:
	migrate -path db/migrations -database "$(DATABASE_URL)" up

migrate-down:
	migrate -path db/migrations -database "$(DATABASE_URL)" down 1

frontend-build:
	cd frontend && npm install && npm run build

compose-up:
	docker compose up --build

compose-down:
	docker compose down -v

demo-seed:
	./scripts/demo-seed.sh
