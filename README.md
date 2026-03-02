# Frigate GenAI Collector

A local-first Python collector for Frigate events/reviews with SQLite dedup + checkpoints.

## What it does

- Polls Frigate API (`/api/events`, `/api/review`)
- Optional MQTT ingest if `paho-mqtt` is installed
- Normalizes records and enriches with generic identity extraction and `litter_waste_status`
- Carries GenAI fields explicitly (`data.description`, `data.metadata`) for downstream analysis
- Dedups by `(source, raw_id, payload_hash)` so same ID updates are not dropped
- Writes to sinks:
  - stdout JSON
  - file JSONL
  - Loki push API
  - Influx line protocol HTTP

## Safety defaults

- `DRY_RUN=true` by default
- `LOKI_URL` and `INFLUX_URL` are unset by default
- Validation should use local/mock sinks first

## Files

- `collector.py` — main collector
- `Dockerfile` — container image build
- `DESIGN.md` — architecture/design notes
- `sample_data/` — sample payload fixtures (generic)
- `tests/test_collector_local.py` — mocked integration tests + parser tests
- `scripts/run_local_validation.sh` — one-command local validation

## Quick start (Python)

```bash
cd /Users/openclaw/.openclaw/workspace/frigate_genai_collector
python3 collector.py --once --dry-run
```

## Quick start (Docker)

```bash
cd /Users/openclaw/.openclaw/workspace/frigate_genai_collector
docker build -t frigate-genai-collector:local .

docker run --rm \
  --name frigate-genai-collector-local \
  -e FRIGATE_URL=http://127.0.0.1:5000 \
  -e DRY_RUN=true \
  -e OUTPUT_STDOUT=true \
  -e OUTPUT_FILE_PATH=/data/output/collector.jsonl \
  -v "$PWD/state:/data/state" \
  -v "$PWD/state:/data/output" \
  frigate-genai-collector:local --once --log-level INFO
```

## Two-phase deployment pattern (recommended)

### Phase A: pre-validation (safe)

- Keep `DRY_RUN=true`
- Keep `OUTPUT_STDOUT=true`
- Set `OUTPUT_FILE_PATH` for evidence (JSONL)
- Do **not** set production Loki/Influx yet

### Phase B: production sinks

After logs confirm polling + ingestion in Phase A:

- Set `DRY_RUN=false`
- Recommended: set `RECONCILE_WINDOW_SEC=3600` to catch late-arriving GenAI description/metadata updates
- Configure:
  - `LOKI_URL` (e.g. `http://192.168.2.3:3100/loki/api/v1/push`)
  - `INFLUX_URL` (e.g. `http://192.168.2.3:8086/api/v2/write?org=main&bucket=frigate&precision=ns`)
  - optional `INFLUX_TOKEN`, `LOKI_AUTH_HEADER`, `LOKI_TENANT_ID`

## Environment variables

### Core

- `FRIGATE_URL` (default `http://127.0.0.1:5000`)
- `DRY_RUN` (default `true`)
- `ENABLE_API_POLL` (default `true`)
- `POLL_INTERVAL_SEC` (default `30`)
- `LOOKBACK_SEC` (default `600`)
- `API_LIMIT` (default `200`)
- `RECONCILE_WINDOW_SEC` (default `0`; set e.g. `3600` to re-scan last hour and catch late GenAI updates)
- `SQLITE_PATH` (default `./state/collector_state.db`)

### Output sinks

- `OUTPUT_STDOUT` (default `true`)
- `OUTPUT_FILE_PATH` (optional JSONL path)
- `LOKI_URL` (optional)
- `LOKI_AUTH_HEADER` (optional `Header: value`)
- `LOKI_TENANT_ID` (optional)
- `INFLUX_URL` (optional)
- `INFLUX_TOKEN` (optional)

### MQTT (optional)

- `ENABLE_MQTT` (default `false`)
- `MQTT_HOST` / `MQTT_PORT` (default `1883`)
- `MQTT_USERNAME` / `MQTT_PASSWORD`
- `MQTT_TOPICS` (default `frigate/events,frigate/reviews`)

## Local validation (mocked)

```bash
./scripts/run_local_validation.sh
```

Validation covers:

- parser behavior (`litter_waste_status`, identity extraction)
- dedup + checkpoint behavior across repeated polls
- sink posting in non-dry-run mode to local mock endpoints
- dry-run suppression of sink posting even when URLs are set

## Production notes

- Keep `DRY_RUN=true` until payload shape is validated.
- Use separate SQLite DB per environment.
- Set sink URLs explicitly via environment in controlled deployment.
- Add TLS/auth/allowlisting hardening for real sink endpoints.
