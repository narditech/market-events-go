.PHONY: test test-race vet lint migrate producer consumer lambda-zip tf-fmt tf-validate up down

test:
	go test -count=1 ./...

test-race:
	go test -race -count=1 -timeout 25m ./...

vet:
	go vet ./...

lint:
	golangci-lint run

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
