# market-events-go

Portfolio lab by Francisco Nardi Filho (Nardi Tech).

This is a learning project. It moves **fictional** market and position events through a small Go pipeline. The instruments (`NRD-ALPHA`, `NRD-BETA`, `NRD-GAMMA`) and books (`BOOK-NORTH`, `BOOK-SOUTH`) are made up. Nothing here is connected to an exchange, broker, bank, or client, and nothing here is financial advice or a production trading system.

> **Article series.** A 6-part technical series on this lab is on Nardi Tech: [series index](https://narditech.com/articles/#market-events-go). Start with [part 1: positions that do not double count](https://narditech.com/articles/market-events-go-1-duplicates-and-positions/).

[![CI](https://github.com/narditech/market-events-go/actions/workflows/ci.yml/badge.svg)](https://github.com/narditech/market-events-go/actions/workflows/ci.yml)

## What it does

1. A producer writes simulated price ticks, trade fills, and position updates to Kafka.
2. A consumer checks each message, ignores duplicates by event id, and applies average-cost position math.
3. Accepted events are appended to PostgreSQL. A separate `positions` table holds the running projection used to compute the next ledger row.
4. The same database transaction stores an outbox row. A flusher claims pending rows and uploads them to S3 as newline-delimited JSON.
5. An S3 notification starts a Go Lambda that writes a per-object summary and rebuilds a daily JSON file. The daily file counts each `event_id` once, even when two archive objects overlap.

Kafka offsets are committed after the database transaction. A repeated event id does not change the position. If the process stops after the database commit and before the offset commit, the next start sees the duplicate and skips it. Archive uploads that fail stay in the outbox and are tried again on a later flush. A retry after new rows have arrived can write a second object that repeats earlier events; the daily summary still counts each event once.

## Architecture

```mermaid
flowchart TB
  Producer["Producer<br/>fictional events"]
  Kafka["Kafka KRaft<br/>topic market.events"]
  Consumer["Consumer<br/>validate, dedup, positions"]
  Postgres["PostgreSQL<br/>audit trail and outbox"]
  S3["S3 archive<br/>JSONL batches"]
  Lambda["Summary Lambda"]
  Metrics["Prometheus /metrics"]

  Producer --> Kafka --> Consumer
  Consumer --> Postgres
  Consumer --> S3
  S3 -->|"ObjectCreated archives/*.jsonl"| Lambda
  Lambda -->|"summaries/daily/YYYY-MM-DD.json"| S3
  Producer --> Metrics
  Consumer --> Metrics
```

## Tech

- Go 1.22
- [segmentio/kafka-go](https://github.com/segmentio/kafka-go)
- PostgreSQL 16, [pgx](https://github.com/jackc/pgx), and [golang-migrate](https://github.com/golang-migrate/migrate)
- [aws-sdk-go-v2](https://github.com/aws/aws-sdk-go-v2) S3 and a `provided.al2023` Lambda
- Terraform (AWS provider, with a LocalStack endpoint file)
- Docker Compose: Kafka in KRaft mode, PostgreSQL, LocalStack
- `log/slog` JSON logs
- Prometheus client on `/metrics`
- [testcontainers-go](https://golang.testcontainers.org/) for Postgres, Kafka, and LocalStack
- GitHub Actions: `go vet`, golangci-lint, `go test -race`, Terraform fmt/validate, gosec, CodeQL, and an optional SonarCloud step

## Layout

```text
cmd/producer          simulated events
cmd/consumer          validate, positions, audit, archive
cmd/migrate           apply SQL migrations
cmd/summary-lambda    daily summary from an archive object
internal/event        event shape and validation
internal/position     average-cost position changes
internal/store        PostgreSQL audit, ledger, and outbox
internal/archive      JSONL batches and S3 upload
internal/summary      Lambda aggregation
internal/dbschema     embedded migrations
terraform/            bucket, Lambda, S3 notification
```

## Run the lab

Requirements: Go 1.22 or newer, Docker with Compose, and Terraform 1.5 or newer if you apply the stack.

```bash
docker compose up -d
docker compose ps
```

The Go programs read the process environment. They do not load a dotenv file. The defaults match Compose: Kafka on `localhost:9092`, Postgres at `postgres://nardi:nardi@localhost:5432/market?sslmode=disable`, and S3 at `http://localhost:4566`. Copy `.env.example` if you want to override them:

```bash
set -a
source .env.example
set +a
```

Start the consumer. It applies migrations, creates the Kafka topic and the archive bucket when they are missing, and serves metrics on `:8080`. The producer also creates the topic, because a brand-new broker can reject the first write while auto-creation is still catching up.

```bash
go run ./cmd/consumer
```

In another shell, publish 20 events and exit. The producer serves metrics on `:8081`.

```bash
PRODUCER_COUNT=20 go run ./cmd/producer
```

`PRODUCE_DUPLICATES=true` republishes every 5th event id so the consumer log shows a duplicate being ignored.

```bash
curl -s localhost:8080/healthz
curl -s localhost:8080/metrics
```

`go run ./cmd/migrate` applies the same migrations without starting the consumer.

To build and apply the bucket, Lambda, and notification against LocalStack:

```bash
make lambda-zip
cp terraform/localstack.tfvars.example terraform/localstack.tfvars
terraform -chdir=terraform init
terraform -chdir=terraform apply -var-file=localstack.tfvars
```

The Lambda reads the bucket and key from the S3 event. Summary parts are written to `summaries/parts/YYYY-MM-DD/` and the combined file to `summaries/daily/YYYY-MM-DD.json`. Set `S3_ENDPOINT` empty in the process environment when you point the consumer at real AWS. The Terraform default is also real AWS until you pass the LocalStack var file. Change `bucket_name` before any apply outside this lab. Bucket names in AWS are global.

Stop the lab and delete the Postgres volume with:

```bash
docker compose down -v
```

## Event rules

| Type | Required fields | Effect |
| --- | --- | --- |
| `price_tick` | instrument, price | Append a price row. No position change. |
| `trade_fill` | book, side, quantity, price | Average-cost position update. |
| `position_update` | book, side, quantity, price, reason | Same position math, with `transfer_in`, `transfer_out`, or `correction`. |

Books must look like `BOOK-NORTH`. `transfer_in` is a buy and `transfer_out` is a sell. Prices and quantities are decimal strings with at most 8 fractional digits. Event ids are 8 to 64 characters and are the idempotency key.

Example fill:

```json
{
  "id": "fill-0001",
  "type": "trade_fill",
  "occurred_at": "2024-06-01T15:00:00Z",
  "instrument": "NRD-ALPHA",
  "account_id": "BOOK-NORTH",
  "side": "buy",
  "quantity": "10",
  "price": "100"
}
```

Position quantity is signed. A sell larger than a long flips the book short and opens the remainder at the fill price. Average price and realized PnL are rounded to 8 decimal places, half away from zero. The next change uses that stored average.

## Tables

Append-only:

- `audit_trail` — one accepted event, unique on `event_id`
- `price_ticks`
- `position_ledger` — position after each fill or update
- `archive_outbox` and `archive_deliveries`

Mutable:

- `positions` — current quantity, average price, and realized PnL for each book and instrument
- `archive_claims` — a short lease that reserves undelivered outbox rows for one flusher

Invalid JSON and events that fail validation are counted on `market_events_consumed_total{result="invalid"}` and the offset is committed. A database error leaves the offset uncommitted and the consumer exits, so a restart reads that message again.

## Tests

Unit tests cover validation, position sequences, archive batching, the summary math, overlapping archive objects, and the outbox path where S3 upload succeeds and recording delivery fails. Integration tests use testcontainers-go for PostgreSQL, Kafka, and LocalStack. They need a working Docker daemon. One integration test publishes an event once, stops the consumer after `Store.Record` and before the Kafka offset commit, then restarts the same consumer group and checks that redelivery leaves a single audit, ledger, position, and archive record. Other integration tests run two flushers against the same outbox, pause one of them between its snapshot and its row locks while the other claims or delivers the same rows, and check lease expiry after a claim is left behind.

```bash
go test -race -count=1 -timeout 25m ./...
make cover-check
```

`make cover-check` runs `go test` with `-coverpkg=./internal/...` and fails if statement coverage is below 70%. `cmd/` is excluded, matching `sonar-project.properties`.

## CI

`.github/workflows/ci.yml` runs:

- `go vet`, golangci-lint, and `go test -race`
- a coverage gate (`make cover-check`) that fails below 70% statement coverage of `./internal`
- `terraform fmt -check` and `terraform validate`
- gosec
- CodeQL
- SonarCloud only when the `SONAR_TOKEN` repository secret is set

Without that secret the SonarCloud job skips the scan and stays green. Before adding a token, set `sonar.organization` and `sonar.projectKey` in `sonar-project.properties` to the SonarCloud organization and project you create. The values in the file are placeholders.

## Configuration

| Variable | Default | Purpose |
| --- | --- | --- |
| `KAFKA_BROKERS` | `localhost:9092` | Broker list |
| `KAFKA_TOPIC` | `market.events` | Topic |
| `KAFKA_GROUP` | `nardi-position-consumer` | Consumer group |
| `DATABASE_URL` | local Compose DSN | Postgres |
| `S3_BUCKET` | `nardi-tech-lab-archive` | Archive bucket |
| `S3_ENDPOINT` | `http://localhost:4566` if unset | Empty value keeps the AWS endpoint |
| `AWS_REGION` | `us-east-1` | Region |
| `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` | `test` / `test` when using LocalStack | Credentials |
| `METRICS_ADDR` | `:8080` consumer, `:8081` producer | Prometheus and `/healthz` |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, or `error` |
| `BATCH_SIZE` | `50` | Outbox rows per flush |
| `BATCH_INTERVAL` | `5s` | Flush interval |
| `PRODUCER_INTERVAL` | `250ms` | Pause between events |
| `PRODUCER_COUNT` | `0` | Stop after N events. `0` runs until interrupted |
| `PRODUCER_SEED` | current time | Simulator seed. Logged at startup |
| `PRODUCE_DUPLICATES` | `false` | Republish every 5th id |

The `test` / `test` keys and the `nardi` database password are the local lab defaults from Compose and LocalStack. They are not cloud secrets.

## Limits

- One consumer loop handles a single message at a time.
- The metrics port has no authentication.
- The daily summary object is rewritten from the part files. Overlapping Lambda runs can overwrite that combined object. Each archive object still has its own part file. The daily totals count each `event_id` once. A part file written before parts listed their events is rebuilt from its archive object the next time that day is summarized.
- S3 list-after-write is assumed to see the part that was just stored.
- Archive batch counters count successful flushes in that process, including a retry after a delivery-mark failure.
- A flusher claims undelivered outbox rows with `FOR UPDATE SKIP LOCKED` and a 30-second lease in `archive_claims`, then uploads to S3 outside that transaction. The lease is written by a second statement that skips rows another flusher has claimed or delivered in the meantime, because the locking query can read a snapshot taken just before that commit. A crash leaves the claim until the lease expires. If a lease expires while an upload is still running, another flusher can upload the same rows again. The object key is still built from the first and last outbox ids, so a retry after new rows arrive can leave overlapping archive objects. The daily summary deduplicates those objects by `event_id`.
- Delivered outbox rows are kept. This lab does not delete them.
- This lab does not claim throughput, latency, or production readiness.

## License

MIT. See [LICENSE](LICENSE).

---
Built by [Nardi Tech](https://narditech.com).
