# Frigate GenAI Collector — Local-First Design

## 1) Goals and guardrails

This collector is intentionally built for **safe local development**:

- ✅ Consume Frigate events/reviews via API polling (required baseline path)
- ✅ Optionally consume MQTT if `paho-mqtt` is available
- ✅ Backfill from API using persistent checkpoints
- ✅ Deduplicate records with SQLite
- ✅ Parse identity hints (generic, no hardcoded names) and `litter_waste_status`
- ✅ Fan-out to multiple sinks: stdout/file, Loki push, Influx line protocol
- ✅ Safety default: `DRY_RUN=true` and sink endpoints unset
- ❌ No real production Loki/Influx usage in validation

## 2) Data-flow architecture

```text
                    +-----------------------------+
                    |         Frigate API         |
                    | /api/events + /api/review   |
                    +--------------+--------------+
                                   |
                               poll loop
                                   |
+-----------------+     +----------v-----------+      +--------------------+
| Frigate MQTT    | --> | normalize + enrich   | ---> | dedup (SQLite)     |
| (optional)      |     | - cat identities     |      | processed keys      |
| paho if present |     | - litter status      |      | checkpoints         |
+-----------------+     +----------+-----------+      +----------+---------+
                                   |                             |
                                   +-------------+---------------+
                                                 |
                                          sink fan-out
                                                 |
                +---------------+----------------+----------------+
                |               |                                 |
         stdout/jsonl       Loki push API                  Influx line protocol
         (safe default)     (disabled by default)          (disabled by default)
```

## 3) Ingestion strategy: MQTT + API backfill

### API polling (minimum guaranteed)

- Polls:
  - `GET /api/events?after=<ts>&limit=<n>`
  - `GET /api/review?after=<ts>&limit=<n>` (fallback to `/api/reviews`)
- Optional reconciliation scan (`RECONCILE_WINDOW_SEC`) re-queries a recent sliding window
  (for example, last 1 hour) to capture late GenAI updates on already-seen IDs.
- Checkpoints (`api_events_after`, `api_reviews_after`) are stored in SQLite.
- Initial start uses `now - LOOKBACK_SEC`.
- After each cycle checkpoint advances to `(max_seen_ts - overlap)`.
  - overlap (`CHECKPOINT_OVERLAP_SEC`, default `2s`) prevents misses near boundaries.
  - dedup protects against re-emitted overlap data.

### Optional MQTT fast-path

- Enabled only when:
  - `ENABLE_MQTT=true`
  - `MQTT_HOST` set
  - `paho-mqtt` import succeeds
- Typical topics: `frigate/events`, `frigate/reviews`.
- MQTT data uses same normalize+dedup+sinks pipeline.

## 4) Dedup and checkpoint model (SQLite)

### Tables

1. `processed`
   - `dedup_key` (PK): stable key from `{source}:{raw_id}:{payload_hash}` (or hash-only fallback)
   - `source`, `raw_id`, `event_time`, `seen_at`

2. `checkpoints`
   - `name` (PK): e.g. `api_events_after`
   - `value` (float epoch seconds)
   - `updated_at`

### Why both are needed

- **Checkpoint** controls how far back the next API poll starts.
- **Dedup** prevents duplicates caused by overlap windows, restarts, or repeated upstream payloads.

## 5) Enrichment/parsing

Collector extracts:

- `cat_identities`: generic identities from payload fields/tokens (no hardcoded names)
- `cat_identity`: single value when exactly one identity is detected
- `litter_waste_status` from:
  - direct key `litter_waste_status`
  - token patterns `litter_waste_status=dirty`
  - compact token `litter_waste_status_dirty`
- explicit GenAI fields for downstream sinks:
  - `description` from `data.description`
  - `metadata` from `data.metadata`

## 6) Sink behavior and dry-run safety

### Safe defaults

- `DRY_RUN=true` by default.
- `LOKI_URL` and `INFLUX_URL` default unset.
- Therefore default behavior is local stdout/file only.

### Dry-run semantics

When `DRY_RUN=true`:

- stdout/file writes still happen (useful for local verification)
- Loki/Influx POSTs are **suppressed**, even if URLs are configured
- collector logs what would have been sent

## 7) Validation strategy (no production dependencies)

Validation uses only local resources:

- mocked Frigate API server (`/api/events`, `/api/review`)
- mocked sink endpoints (`/loki/api/v1/push`, `/api/v2/write`)
- sample JSON fixtures
- unit/integration tests assert:
  - parsing behavior
  - dedup/checkpoint correctness
  - dry-run suppression of sink HTTP calls

No real Loki/Influx endpoint is contacted.

## 8) Operational safety recommendations

- Keep `DRY_RUN=true` until sink payloads are verified.
- Use isolated `SQLITE_PATH` per environment (dev/stage/prod).
- Explicitly set sink URLs only in controlled environments.
- If moving to production, add TLS/auth verification and endpoint allowlists.
