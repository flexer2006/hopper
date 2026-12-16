# Hopper

<p align="center">
  <img src="logo.png" alt="Hopper" width="256">
</p>

Hopper is an outbound HTTP worker. You enqueue a URL and a JSON body. The API stores the job in MongoDB, publishes `{ "job_id" }` to RabbitMQ, and a worker POSTs until the target accepts. Exhausted jobs become `dead` and can be replayed.

One binary, two commands: `hopper api` and `hopper worker`. Job type: `http_post`.

Delivery is at-least-once. If the worker dies after a 2xx from the target and before Mongo records the outcome, the next delivery POSTs again. The queue is acked only after that Mongo write (and after the next dispatch intent, when there is one).

## Run

Copy [`deploy/hopper.example.yaml`](deploy/hopper.example.yaml) to gitignored `deploy/hopper.yaml`. [`deploy/rabbitmq-definitions.example.json`](deploy/rabbitmq-definitions.example.json) templates the broker user (`hopper` without `management` tags or `guest`).

The Compose stack runs MongoDB 9.0, RabbitMQ 4.4, `api`, `worker`, and `nginx`, reading credentials from Docker Compose secret files in `deploy/secrets/` (`./secrets/hopper_*` relative to [`deploy/compose.yaml`](deploy/compose.yaml)):

- `./secrets/hopper_api_token` (at least 32 bytes; mounted via `HOPPER_API_TOKEN_FILE`)
- `./secrets/hopper_mongo_uri` (`HOPPER_MONGO_URI_FILE`)
- `./secrets/hopper_amqp_uri` (`HOPPER_AMQP_URI_FILE`)
- `./secrets/hopper_mongo_root_password` (`MONGO_INITDB_ROOT_PASSWORD_FILE`)
- `./secrets/hopper_mongo_password` (`HOPPER_MONGO_PASSWORD_FILE`)
- `./secrets/hopper_mongo_keyfile`
- `./secrets/hopper_amqp_password`

```bash
docker compose -f deploy/compose.yaml up -d
```

Listen address: `http://127.0.0.1:8080` (nginx in front of the API). `GET /healthz` is unauthenticated and returns 200 only when Mongo and RabbitMQ are up.

### Host process

`HOPPER_CONFIG_FILE` is required. The example YAML uses Compose hostnames `mongo` and `rabbitmq`. For local execution against a MongoDB 9.0 replica set and RabbitMQ 4.4, point `deploy/hopper.yaml` to the reachable endpoints and pass secrets via `*_FILE` environment variables (`HOPPER_API_TOKEN_FILE`, `HOPPER_MONGO_URI_FILE`, `HOPPER_AMQP_URI_FILE`):

```bash
go build -o hopper ./cmd/hopper
HOPPER_CONFIG_FILE=deploy/hopper.yaml \
  HOPPER_API_TOKEN_FILE=deploy/secrets/hopper_api_token \
  HOPPER_MONGO_URI_FILE=deploy/secrets/hopper_mongo_uri \
  HOPPER_AMQP_URI_FILE=deploy/secrets/hopper_amqp_uri \
  ./hopper api
HOPPER_CONFIG_FILE=deploy/hopper.yaml \
  HOPPER_API_TOKEN_FILE=deploy/secrets/hopper_api_token \
  HOPPER_MONGO_URI_FILE=deploy/secrets/hopper_mongo_uri \
  HOPPER_AMQP_URI_FILE=deploy/secrets/hopper_amqp_uri \
  ./hopper worker
```

Any `HOPPER_*` or `HOPPER_*_FILE` environment variable overrides the corresponding key from `HOPPER_CONFIG_FILE`.

### Checks

Run the local quality gate (`deps:check`, `fmt:check`, `vet`, `lint`, `deadcode`, `vuln`, `test`):

```bash
task check
```

## HTTP API

`/v1` requires `Authorization: Bearer <token>`. The per-IP rate limit runs before Bearer. `POST /v1/jobs` requires `Idempotency-Key`.

| Method | Path                     |
| ------ | ------------------------ |
| `POST` | `/v1/jobs`               |
| `GET`  | `/v1/jobs/{id}`          |
| `GET`  | `/v1/jobs?status=dead`   |
| `POST` | `/v1/jobs/{id}/replay`   |
| `GET`  | `/healthz`               |

```http
POST /v1/jobs
Authorization: Bearer <token>
Idempotency-Key: order-42
Content-Type: application/json

{
  "type": "http_post",
  "target": "https://hooks.example.com/notify",
  "payload": { "order_id": 42 },
  "max_attempts": 8
}
```

Outbound `Idempotency-Key` is `hopper/{job_id}/{cycle}/{attempt}`.

Full contract: [`api/openapi.yaml`](api/openapi.yaml).

## Flow

```mermaid
flowchart LR
  C[Client] -->|Bearer| A[hopper api]
  A -->|job doc| M[(MongoDB)]
  A -->|job_id| R[[RabbitMQ]]
  R --> W[hopper worker]
  W --> M
  W -->|HTTP POST| T[Target]
  W -->|delay / DLQ| R
```

## License

[MIT](LICENSE)
