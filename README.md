# HookFerry

A webhook delivery platform written in Go. Applications send it an event, and it delivers that event to every subscribed URL, even when those servers are slow, broken, or offline for a while.

This is the same job that Stripe and GitHub do when they notify your server that something happened.

```mermaid
flowchart LR
    app([Your app]) -- "POST /v1/events" --> api[API]
    api -- "event + deliveries<br/>in one transaction" --> pg[(PostgreSQL)]
    api -. rate limits .-> redis[(Redis)]
    pg -- "due deliveries" --> worker[Workers]
    worker <-- "queue" --> redis
    worker -- "signed request" --> cust([Customer endpoints])
    worker -- gRPC --> logs[Logs service]
    api -- gRPC --> logs
    logs --> mongo[(MongoDB)]
```

## Features

- **At-least-once delivery.** An accepted event survives a crash of any worker and the loss of all data in Redis.
- **Retries** with exponential backoff and jitter, then a dead-letter state that you can retry by hand.
- **Idempotency keys**, so a client can safely send the same event twice.
- **Signed requests** in the [Standard Webhooks](https://www.standardwebhooks.com) format.
- **Fairness.** A limit on open requests per endpoint stops one slow customer from delaying the rest.
- **SSRF protection.** Customer URLs cannot reach private networks or cloud metadata services.
- **Production basics.** Health checks, Prometheus metrics, JSON logs, graceful shutdown, and autoscaling.

## Quick start

You need Docker.

```sh
docker compose up --build -d
docker compose run --rm --use-aliases loadtest
```

The load test sends events, receives the webhooks itself, and checks that every one arrived with a valid signature.

**See it survive a crash.** Start a longer run, and kill a worker from a second terminal while it is going:

```sh
docker compose run --rm --use-aliases loadtest -events 10000 -fail-rate 0.1
```

```sh
docker kill hookferry-worker-1
```

The run still ends with every webhook delivered. A few may be reported as "received twice", which is what at-least-once delivery means.

## Load test results

<!-- Run the load test on your own machine and fill this in. -->

| Setup | Events accepted | Deliveries | p99 accept latency |
|---|---|---|---|
| Windows, Docker Desktop, 2 workers, Intel(R) Core(TM) Ultra 7 155H, 16 GB RAM | 977/s | 1,924/s | 128.5 ms |

## Using the API

```sh
# 1. Create an account. Save the api_key from the answer.
curl -X POST localhost:8080/v1/accounts \
  -H "Authorization: Bearer dev-admin-token" \
  -d '{"name": "Acme"}'

export KEY=hf_...

# 2. Register an endpoint. Save the secret, because it is shown only once.
curl -X POST localhost:8080/v1/endpoints \
  -H "Authorization: Bearer $KEY" \
  -d '{"url": "https://example.com/webhooks", "event_types": ["order.created"]}'

# 3. Send an event.
curl -X POST localhost:8080/v1/events \
  -H "Authorization: Bearer $KEY" \
  -H "Idempotency-Key: order-1001" \
  -d '{"type": "order.created", "data": {"order_id": 1001}}'

# 4. See what happened to it.
curl -H "Authorization: Bearer $KEY" localhost:8080/v1/deliveries
```

| Method and path | Purpose |
|---|---|
| `POST /v1/accounts` | Create an account (needs the admin token) |
| `POST /v1/endpoints` | Register a URL. Leave out `event_types` to receive everything |
| `GET /v1/endpoints` | List endpoints |
| `DELETE /v1/endpoints/{id}` | Stop sending to an endpoint |
| `POST /v1/events` | Send an event. Optional header: `Idempotency-Key` |
| `GET /v1/events/{id}` | Read an event |
| `GET /v1/deliveries` | List deliveries. Filters: `status`, `event_id`, `limit`, `cursor` |
| `GET /v1/deliveries/{id}` | Read one delivery |
| `GET /v1/deliveries/{id}/attempts` | See every attempt, with the response |
| `POST /v1/deliveries/{id}/retry` | Retry a dead delivery |

## How a delivery works

```mermaid
stateDiagram-v2
    [*] --> pending: event accepted
    pending --> queued: put on the Redis stream
    queued --> sending: picked up by a worker
    sending --> delivered: 2xx answer
    sending --> pending: failed, wait and retry
    sending --> dead: out of attempts
    queued --> queued: lease ran out
    sending --> queued: lease ran out
    dead --> pending: manual retry
```

1. The API saves the event and one delivery per matching endpoint in **one PostgreSQL transaction**, then answers `202 Accepted`.
2. Each worker looks for due deliveries using `FOR UPDATE SKIP LOCKED`, gives them a **lease**, and adds them to a **Redis stream**.
3. A pool of goroutines reads the stream and sends the signed requests.
4. The result is saved in PostgreSQL first. Only then is the message acknowledged in Redis.

If a worker dies, two things can recover its work. Another worker takes over its unacknowledged messages after 30 seconds. If the message itself was lost, the lease in PostgreSQL runs out after two minutes and the delivery is queued again.

## Design decisions

**Three databases.** PostgreSQL alone could run a small version of this. Each of the others does one job better:

- **PostgreSQL** is the source of truth, because events and deliveries must be saved together or not at all.
- **Redis** hands out work without every worker polling the database, and holds short-lived counters for limits. Nothing in it is irreplaceable.
- **MongoDB** stores the attempt logs. They are written often, differ in shape, and expire after 30 days through a TTL index.

**At-least-once, not exactly-once.** If a worker crashes after the customer received the request but before the result was saved, nobody can know whether it arrived. Sending again is the safe choice, so every request carries a `Webhook-Id` that stays the same across retries and lets receivers ignore repeats.

**Logs are optional at run time.** If the logs service is down, deliveries continue and only the history has gaps.

**Redis is optional for accepting events.** If it is down, the API stops rate limiting but still accepts events, and workers catch up later.

## Project layout

```
cmd/            one small main.go per program: api, worker, logs, loadtest
internal/api        REST handlers, authentication, rate limiting
internal/store      every PostgreSQL query
internal/queue      Redis stream and limits
internal/worker     dispatching, sending, retries, recovery
internal/logs       gRPC service and MongoDB
internal/safehttp   HTTP client that refuses private addresses
internal/signing    request signatures
proto/          gRPC contract        gen/        code generated from it
migrations/     database schema      deploy/     Kubernetes and Prometheus
```

## Tests

```sh
go test ./...    # fast tests; the ones that need a database are skipped
make test-all    # everything, against real databases in Docker
```

The tests cover a crashed worker, a lost queue message, duplicate messages, a slow endpoint, and a shutdown in the middle of a request.

## Kubernetes

With [kind](https://kind.sigs.k8s.io):

```sh
kind create cluster --name hookferry
for s in api worker logs loadtest; do
  docker build --build-arg SERVICE=$s -t hookferry-$s:local .
  kind load docker-image hookferry-$s:local --name hookferry
done
kubectl apply -k deploy/k8s
kubectl -n hookferry get pods --watch
```

Run the load test inside the cluster:

```sh
kubectl -n hookferry run loadtest --image=hookferry-loadtest:local --restart=Never \
  --port=9999 --expose --env=ADMIN_TOKEN=dev-admin-token \
  -- -api http://api -public-url http://loadtest:9999
kubectl -n hookferry logs -f loadtest
kubectl -n hookferry delete pod,service loadtest
```

Autoscaling needs metrics-server, which kind does not include:

```sh
kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/latest/download/components.yaml
kubectl -n kube-system patch deployment metrics-server --type=json \
  -p '[{"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--kubelet-insecure-tls"}]'
```

## Metrics

Prometheus runs at [localhost:9091](http://localhost:9091). The most useful metrics:

| Metric | Meaning |
|---|---|
| `hookferry_oldest_due_seconds` | How far behind the workers are. Alert on this one |
| `hookferry_deliveries_total` | Outcomes: delivered, retry, dead, postponed, duplicate_skipped |
| `hookferry_request_seconds` | How fast customer endpoints answer |
| `hookferry_http_seconds` | API response time by route |

## Settings

The main ones. Each `cmd/*/main.go` lists them all.

| Variable | Default | Service |
|---|---|---|
| `CONCURRENCY` | 50 | worker |
| `MAX_ATTEMPTS` | 8 | worker |
| `BACKOFF_BASE`, `BACKOFF_MAX` | 5s, 1h | worker |
| `REQUEST_TIMEOUT` | 10s | worker |
| `MAX_IN_FLIGHT_PER_ENDPOINT` | 20 | worker |
| `RATE_LIMIT_PER_SECOND`, `RATE_LIMIT_BURST` | 100, 200 | api |
| `KEEP_LOGS_FOR` | 720h | logs |
| `ALLOW_PRIVATE_TARGETS` | false | api, worker. Local development only |

## Known limits

- Deliveries are not ordered. Two events can arrive in either order.
- Signing secrets are stored unencrypted. Production use should encrypt them with a key from a key management service.
- Traffic between services is not encrypted. Use TLS or a service mesh outside a private network.
- Old events are never deleted from PostgreSQL. Partitioning the tables by month would make that cheap.
- Workers scale on CPU. Scaling on `hookferry_oldest_due_seconds` would react to a backlog sooner.
