.PHONY: test test-race vet lint cover cover-check migrate producer consumer lambda-zip tf-fmt tf-validate up down

# Floor for statement coverage of ./internal (cmd/ is excluded, matching Sonar).
COVER_MIN ?= 70
COVERPROFILE ?= coverage.out

test:
	go test -count=1 ./...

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
