.PHONY: test test-images test-race vet lint cover cover-check migrate producer consumer lambda-zip tf-fmt tf-validate up down

# Floor for statement coverage of ./internal (cmd/ is excluded, matching Sonar).
COVER_MIN ?= 70
COVERPROFILE ?= coverage.out

# Images the integration tests start. testcontainers-go v0.34.0 ignores an error
# reported while a pull is streaming, so CI pulls them first and retries.
TEST_IMAGES := \
	testcontainers/ryuk:0.10.2 \
	postgres:16-alpine \
	confluentinc/confluent-local:7.5.0 \
	localstack/localstack:4.4
PULL_RETRY_DELAY ?= 10

test:
	go test -count=1 ./...

test-images:
	@for image in $(TEST_IMAGES); do \
		attempt=1; \
		until docker pull --quiet "$$image"; do \
			if [ $$attempt -ge 4 ]; then \
				echo "could not pull $$image after $$attempt attempts"; \
				exit 1; \
			fi; \
			sleep $$(($(PULL_RETRY_DELAY) * attempt)); \
			attempt=$$((attempt + 1)); \
		done; \
	done

test-race:
	go test -race -count=1 -timeout 25m ./...

vet:
	go vet ./...

lint:
	golangci-lint run

cover:
	go test -count=1 -timeout 25m -covermode=atomic -coverpkg=./internal/... -coverprofile=$(COVERPROFILE) ./...

cover-check: cover
	@total=$$(go tool cover -func=$(COVERPROFILE) | awk '/^total:/ { gsub(/%/, "", $$3); print $$3 }'); \
	echo "coverage $${total}% (floor $(COVER_MIN)%)"; \
	awk -v total="$$total" -v min="$(COVER_MIN)" 'BEGIN { \
		if (total + 0 < min + 0) { \
			printf "coverage %.1f%% is below the %s%% floor\n", total, min; \
			exit 1; \
		} \
	}'

migrate:
	go run ./cmd/migrate

producer:
	go run ./cmd/producer

consumer:
	go run ./cmd/consumer

lambda-zip:
	rm -rf build
	mkdir -p build
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -o build/bootstrap ./cmd/summary-lambda
	zip -j build/summary-lambda.zip build/bootstrap

tf-fmt:
	terraform fmt -recursive terraform

tf-validate:
	terraform -chdir=terraform init -backend=false -input=false
	terraform -chdir=terraform validate

up:
	docker compose up -d

down:
	docker compose down -v
