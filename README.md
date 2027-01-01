# Server Monitoring with Anomaly Detection

[![CI](https://github.com/chaiwat123431/monitoring-failure-prediction/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/chaiwat123431/monitoring-failure-prediction/actions/workflows/ci.yml)

This project replays recorded server CPU data through a streaming pipeline, marks unusual values with
a machine learning model, and shows them on a web dashboard. It is a portfolio demo for developers who
want to see how such a pipeline fits together, not a tool for monitoring real servers. Despite the
repository name, it detects anomalies in the data it receives; it does not predict future failures.

## Live demo

**[https://89.167.113.165.sslip.io](https://89.167.113.165.sslip.io)**

![Dashboard screenshot: EC2 CPU utilization series with normal points in blue, detected anomalies in red, the NAB ground-truth anomaly window as a grey band, and a populated alerts panel](./docs/screenshot.jpg)

The chart shows a **static, already-completed replay of 14 days of real NAB CPU-utilization data**
(both series, run once) — not a continuous live feed. The producer that replays NAB into Kafka is a
manual, one-shot job by design (`PLANNING.md` AD-35), so no new points arrive after that single replay
finishes. **The "Live" badge stays green regardless** — it reflects the WebSocket connection being
open, not whether new data is currently flowing — so don't read a static chart as evidence the
pipeline has stalled; it's the expected, deliberate state until the producer is re-run by hand.

See [PLANNING.md](./PLANNING.md) for architecture decisions and rationale.

## Run

```bash
cp .env.example .env
./scripts/fetch_nab_data.sh   # downloads the 2 NAB CSVs this project ingests, into data/ (gitignored)
docker compose up --build
```

- Backend: http://localhost:8000 (`/health`, `/health/ready`)
- Frontend: http://localhost:3000
- `migrate` creates the schema and seeds NAB's anomaly windows, then exits.
- `producer` replays the 2 NAB CSVs into Kafka (real per-row timestamps, not wall-clock time) and
  exits. Set `REPLAY_SPEED` in `.env` to pace it in simulated time (e.g. `60` = 1 simulated hour
  per real minute); default `0` sends rows as fast as Kafka accepts them.
- `consumer` runs continuously, upserting into TimescaleDB's `raw_metrics` hypertable.

## Train the model

Once `raw_metrics` is populated (the ingestion steps above):

```bash
cd backend
uv sync
export DATABASE_URL=postgresql://app:app@localhost:${POSTGRES_PORT:-5432}/monitoring
export KAFKA_BOOTSTRAP_SERVERS=localhost:${REDPANDA_EXTERNAL_PORT:-19092}
uv run python scripts/train.py
```

Trains one `IsolationForest` on both series, evaluates against `nab_anomaly_windows`, prints
precision/recall/F1, and saves `models/isolation_forest.joblib` (gitignored, regenerable). See
`PLANNING.md` §4 AD-15..AD-19 and §6 for the real measured metrics.

## Smoke test

```bash
./scripts/smoke.sh
```

## Tests

```bash
cd backend
uv sync --group dev
uv run pytest                 # unit tests, no real dependencies
uv run pytest -m integration  # needs the running stack, all rows ingested, and a trained model
```

The integration tests use the default ports from `.env.example`. If you changed them, set
`DATABASE_URL` and `KAFKA_BOOTSTRAP_SERVERS` in your shell.

```bash
cd frontend
npm run lint
npm run typecheck
npm run build
```

CI runs all of this on every pull request and every push to `main`. For the integration tests it
starts the database, Kafka broker, producer and consumer from `docker-compose.yml`, waits for the data
and trains the model. It does not test the dashboard in a browser, the production Docker images or
the VPS deployment.

## Deploy

See [`deploy/vps/README.md`](./deploy/vps/README.md) for the VPS deployment steps (the same
`docker-compose.yml` stack this repo runs locally, on one host, via a small `docker-compose.prod.yml`
overlay — `PLANNING.md` §4 AD-30..AD-35).
