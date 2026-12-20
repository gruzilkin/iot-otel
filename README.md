# iot-otel

A single Go service that ingests high-resolution sensor data from devices over
gRPC, persists it to PostgreSQL, serves realtime + historical charts directly to
the browser, and exports low-resolution OpenTelemetry metrics. It replaces a
Kotlin/Spring + RabbitMQ backend; the Postgres schema and the Python
`db_optimizer` (Douglas–Peucker visual downsampling + 1-week retention) are
reused unchanged.

**Design split:** Postgres is the high-resolution, lossless local store powering
zoomable charts (the weighting already preserves the exact moment conditions
change); OTel metrics are the low-resolution envelope for automation/alerting.

## Architecture

```
Pi device (Python: Adafruit SCD30/SGP40 + device-side timestamps)
   │  gRPC client-stream, Bearer device-token in metadata
   ▼
┌──────────────── iotd (single Go binary) ────────────────┐
│ gRPC ingest ─► auth interceptor ─► batch writer ─► Postgres
│      └─► in-memory hub ─┬─► browser SSE stream (/charts/{id}/realtime)
│                         └─► OTel aggregator ─► OTLP (metrics)
│ HTTP: OAuth2 + sessions; charts (ECharts) + /partial; devices HTMX CRUD
└──────────────────────────────────────────────────────────┘
        ▲                                   ▲
   Postgres  ◄── db_optimizer (Python: RDP weights + retention)
```

The in-process hub replaces RabbitMQ's fan-out. Single instance; in-flight data
is lost on crash (accepted trade-off — Postgres is the source of truth).

## Components

| Path | What |
|---|---|
| `server/cmd/iotd` | the server binary (gRPC + HTTP) |
| `proto/` | gRPC contract (single source of truth; `buf.yaml`/`buf.gen.yaml` at repo root) |
| `server/api/gen` | generated Go stubs (committed; regenerate with `buf generate`) |
| `server/internal/{config,storage,auth,ingest,hub,sensors,charts,devices,realtime,metrics,web}` | server packages |
| `device/` | Python device client (gRPC stubs generated, not committed) |
| `db_optimizer/` | Python downsampling/retention worker (reused unchanged) |
| `db/*.sql` | schema (applied on first boot) |

## Configuration

See `.env.example`. Key variables:

| Var | Default | Purpose |
|---|---|---|
| `GRPC_ADDR` / `HTTP_ADDR` | `:50051` / `:8080` | listen addresses |
| `DB_HOST`/`DB_PORT`/`DB_USER`/`DB_PASSWORD`/`DB_NAME` | localhost/5432/user/secret/fileserver | DB (or set `DATABASE_URL`) |
| `BATCH_MAX_SIZE` / `BATCH_MAX_LATENCY` / `BATCH_QUEUE_CAP` | 500 / 500ms / 4096 | write batching + backpressure |
| `OAUTH_GITHUB_CLIENT_ID` / `_SECRET` / `OAUTH_REDIRECT_URL` | — | GitHub login |
| `OTEL_EXPORTER_OTLP_ENDPOINT` + standard `OTEL_*` | unset = metrics, traces & logs off | metrics + traces + logs destination (URL with scheme, e.g. `http://collector:4317`) |

## Build & test

```sh
cd server
go build ./...
go test ./...        # unit + in-process gRPC e2e + httptest handlers (no Docker)
```

The contract lives in `proto/` and is the single source of truth for both services.

- **Go** stubs (`server/api/gen`) are committed — Go has no build-time codegen hook,
  so `go build`/`go test` work on a fresh checkout. After editing the proto, regenerate
  (`buf` + `protoc-gen-go*` on PATH) and commit the result:

  ```sh
  buf generate            # run from repo root
  ```

- **Device** stubs are generated, not committed: the image builds them at `docker build`
  time (see `device/Dockerfile`). To generate them locally (e.g. for IDE tooling):

  ```sh
  device/gen-proto.sh
  ```

## Run

**Server stack** (Postgres + iotd + db_optimizer):

```sh
docker compose up --build -d
```

The service must run behind an HTTPS-terminating reverse proxy (e.g. nginx): session
cookies are `Secure`-only (login does not work over plain HTTP), and that same proxy
terminates TLS for the device gRPC stream.

**Device** (on the Pi): set `TARGET` + `BEARER` (a token created in the web UI), then

```sh
docker compose -f docker-compose.device.yml up --build -d
```

## Verification notes

- Data path verified end-to-end against Postgres: device client → gRPC → rows with
  device timestamps and ascending ids; `db_optimizer` populates
  `sensor_data_weights`.
- Web path verified: authed `/devices`, `/charts/{id}` + `/partial` (ownership
  enforced; 401 without a session), realtime SSE stream, static assets.
- Metrics: enable by pointing `OTEL_EXPORTER_OTLP_ENDPOINT` at a collector /
  Grafana Alloy / Grafana Cloud; `sensor.*` and `iot.*` series will appear.
- Logs: the same endpoint also exports application logs (stdlib `slog` bridged
  via `otelslog`, still an OTel beta signal). Logs fan out to **both** stdout and
  OTLP, so `docker logs` keeps working; when the endpoint is unset, logs stay
  stdout-only. Request handlers log with the request context, so their records
  carry the trace id.
- Traces: the same endpoint also receives spans (sampler defaults to
  `parentbased_always_on`; tune with `OTEL_TRACES_SAMPLER`/`_ARG`). Each HTTP
  request is a server span named by route (`GET /charts/{deviceId}`); under it,
  chart reads show `sensors.ReadData` → one `SmartFind` span per sensor →
  pgx pool acquire + SQL spans, and login shows the GitHub calls. Health probes,
  static assets and the long-lived realtime SSE stream are not traced. Background work (batch
  writer, device token lookup) gets no spans, only metrics.
- Request/DB metrics: `http.server.request.duration` (by `http.route`),
  `http.client.request.duration` (GitHub), `db.client.operation.duration` (by
  `db.operation.name`, plus `error.type` on failure), and `pgxpool.*` pool
  gauges. Each repository call names itself with `storage.StartQuery(ctx,
  "SmartFind", attrs...)`: the name becomes the span name and the metric's
  `db.operation.name`, and `attrs` go on both (keep them low-cardinality).
