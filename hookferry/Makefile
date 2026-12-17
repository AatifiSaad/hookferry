COMPOSE_DB = TEST_DATABASE_URL=postgres://hookferry:hookferry@localhost:5432/hookferry \
             TEST_REDIS_URL=redis://localhost:6379/1 \
             TEST_MONGO_URL=mongodb://localhost:27017

.PHONY: up down logs test test-all loadtest proto

up: ## Start everything
	docker compose up --build -d

down: ## Stop everything (add -v to the command to delete the data too)
	docker compose down

logs: ## Follow the logs of our services
	docker compose logs -f api worker logs

test: ## Tests that need no database
	go test -race ./...

test-all: ## All tests, using the databases from docker compose
	docker compose up -d --wait postgres redis mongo
	$(COMPOSE_DB) go test -race -count=1 ./...

loadtest: ## Check that every webhook arrives, e.g. make loadtest ARGS="-events 5000"
	docker compose run --rm --use-aliases loadtest $(ARGS)

proto: ## Regenerate gRPC code after changing the .proto file
	protoc -I proto --go_out=. --go_opt=module=hookferry \
		--go-grpc_out=. --go-grpc_opt=module=hookferry proto/logs/v1/logs.proto
