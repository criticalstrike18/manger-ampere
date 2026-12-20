# Evinous Manager-Ampere

Central Go orchestration, semantic clustering, enrichment, and synthesis service for the **Evinous** distributed content intelligence pipeline. Designed to run continuously on a single **Oracle Cloud Infrastructure (OCI) Ampere A1** ARM64 instance (`2 OCPU, 12 GB RAM` active headroom) using PostgreSQL 16 + `pgvector` as both durable store and lock-free task queue — with no Redis, Kafka, or RabbitMQ required.

---

## System Architecture

![Evinous Animated 7-Phase Pipeline Architecture](./assets/evinous-architecture.svg)

```mermaid
flowchart LR
    subgraph Sources["510+ Cataloged Sources (4 Verticals)"]
        S1["X / Twitter (248)"]
        S2["Reddit (132)"]
        S3["RSS / Substack / Beehiiv (99)"]
        S4["Bluesky XRPC (31)"]
    end

    subgraph Edge["Edge Ingestion Tier"]
        SM["scraper-micro Fleet<br/>(OCI AMD Micro, 1 GB RAM)"]
        RX["RouteX / twitter-service<br/>(Android Cache + FxTwitter)"]
        HN["Algolia HN API"]
    end

    subgraph Ampere["Manager-Ampere (OCI ARM64)"]
        GRPC["gRPC Bi-Di Stream :50051"]
        HTTP["HTTP Server :8081<br/>OTA Binaries + Card APIs"]
        SCHED["Scheduler & Hot-Reload<br/>config/sources.json"]
        DISP["Push Dispatcher<br/>& Rate-Limit Registry"]
        PG[("PostgreSQL 16<br/>+ pgvector (3072d)<br/>SKIP LOCKED Queue")]

        JEV["Phase 4: Jev System One<br/>(Clef Fallback)"]
        EMB["Phase 5: Embeddings<br/>gemini-embedding-2 (3072d)"]
        CLU["Phase 6: Seeded Radial<br/>Anchor Clustering"]
        LINK["Arc Linker<br/>(30-day Sequel Tracking)"]
        ENR["Active Search Enrichment<br/>(Dual Gate + HN All-Time)"]
        COMP["Context Compressor<br/>(10-40 comments -> brief)"]
        SYN["Phase 7: Dual-Mode<br/>Card Synthesis Daemon"]
    end

    UI["Evinous Intelligence Cards<br/>(React + Cloudflare Pages / D1)"]

    Sources --> Edge
    SM <-->|"HTTP/2 gRPC"| GRPC
    RX -->|"RouteX Worker / Search"| ENR
    RX -->|"Direct Feed"| PG
    HN --> ENR
    GRPC --> PG
    SCHED --> PG
    PG --> DISP --> GRPC

    PG --> JEV --> PG
    PG --> EMB --> PG
    PG --> CLU --> LINK
    CLU --> ENR
    ENR -->|"Dynamic Reddit tasks"| PG
    CLU --> COMP --> SYN --> HTTP
    HTTP -->|"GET /api/v1/cards/preview"| UI
```

---

## Processing Pipeline (Phases 1–7)

```mermaid
flowchart TD
    P1["1. Ingestion & Hygiene<br/>UTF-8 null-byte scrub, URL tracking strip,<br/>watermark + ETag/304 dedup"]
    P2["2. Queue & Dispatch<br/>FOR UPDATE SKIP LOCKED leases,<br/>15s expiry reaper, max 4 retries"]
    P3["3. Active Window<br/>48-50h rolling cycle<br/>(filters historical backfill)"]
    P4["4. Epistemic Triage (Jev System One)<br/>signal_role, detected_archetype,<br/>audience_interest_pct (0-100%), story_gravity"]
    P5["5. Dense Vectorization<br/>gemini-embedding-2 -> vector(3072)<br/>batched pgvector persistence"]
    P6["6. Non-Transitive Radial Clustering<br/>Rule 1: cos >= 0.85<br/>Rule 2: wire news cos >= 0.77 + >=2 entities<br/>Rule 3: reaction/insider cos >= 0.74 + >=1 entity"]
    P6b{"Active Enrichment Dual Gate"}
    P6c["Historical HN Check (All-Time)<br/>Flags recycled news as STALE_DROPPED"]
    P7["7. Cultural Heat, Compression & Synthesis<br/>Dual-mode card JSON (Quick Read + Dossier)<br/>24h shelf life + delta re-synthesis"]

    P1 --> P2 --> P3 --> P4 --> P5 --> P6 --> P6b
    P6b -->|"Heat >= 80% & Interest >= 75%"| P6c
    P6b -->|"Solitary: N=1 & (Gravity >= 0.50 or Interest >= 75%)"| P6c
    P6c -->|"Fresh"| P7
```

### Core Components

| Package | Responsibility |
| :--- | :--- |
| `internal/db` | PostgreSQL 16 + `pgvector` store (`schema.sql` + migrations), `FOR UPDATE SKIP LOCKED` lease queue, startup queue reconciliation, articles/comments/dossiers/cards/lifecycle tables |
| `internal/scheduler` | Hot-reloads `config/sources.json` (510 targets across `ai`, `entertainment`, `software`, `startups`; 515 in `config/sources/main_sources.generated.json`) while preserving watermarks; adaptive Tier-1 RSS backfilling |
| `internal/registry` + `internal/dispatcher` | Tracks connected gRPC workers, per-IP rolling 1-hour rate limits, domain cooldowns, stale-lease watchdog, and OTA `system_update` dispatch |
| `internal/routex` | Manager-side X browsing governor (randomized 15–25 profiles per session across 5 daily human-like browsing windows with jitter pacing) |
| `internal/jev` | Calls Jev System One via AI Router for role/archetype/interest/gravity scoring with **two-tier Cloudflare Workers AI (`@cf/cloudflare/clef`) fallback** |
| `internal/embedding` | Batched 3,072-dimensional dense vectorization (`gemini-embedding-2`) persisted to `article_embeddings` |
| `internal/clustering` | Seeded radial non-transitive clustering, anchor provenance invariants (`reddit_*` and `bsky_*` cannot seed; `twitter_*` must be tier X1), Cultural Heat calculation, maturation gates, and 30-day `ArcLinker` sequel judge (`cmd/retro_linker`) |
| `internal/enrichment` | Dual Qualification Gate, outbound-link detection, all-time Algolia HN staleness check (`STALE_DROPPED`), live X search, dynamic Reddit task dispatch |
| `internal/compressor` | Collapses 10–40 comments into dialectical debate briefs (~70% token reduction before synthesis) |
| `internal/synthesis` | Autonomous multi-vertical round-robin synthesis daemon producing Dual-Mode Intelligence Cards with 12h precompute, material-delta re-synthesis, and 24h expiration |
| `internal/server` | gRPC stream (`:50051`) + HTTP server (`:8081`) serving worker OTA binaries (`/downloads/scraper-micro`, `.sha256`), `POST /api/v1/fleet/trigger-update`, `GET /api/v1/cards/preview`, `POST /api/v1/cards/publish`, and `/health` |

### Cultural Heat Formula

Implemented in `internal/clustering/engine.go` (`ComputeCulturalHeat`, clamped `0.0–100.0`):

```text
Base        = 0.7 * max_interest + 0.3 * avg_interest
ArticleMult = 1.0 + 0.2 * log2(1 + N_articles)
CommentMult = 0.5 + 0.15 * log2(2 + 0.1 * N_comments)
Heat        = clamp(Base * ArticleMult * CommentMult, 0, 100)
```

> Note: Early Python prototype notebooks logged uncapped heat scores (e.g., `307.36`, `238.08`, `217.85`) before clamping was introduced in Go.

---

## Engineering Lessons Learned from Production Logs

Every major bug and architectural shift documented in [`PRODUCTION_NOTES.md`](./PRODUCTION_NOTES.md) and [`ISSUES.md`](./ISSUES.md):

1. **The Solitary Post Mathematical Deadlock (Catch-22):**
   For a single breaking leak with no comments yet (`N=1, C=0`), `ArticleMult = 1.2` and `CommentMult = 0.65`, so `Max Heat = 100 × 1.2 × 0.65 = 78.0%`. Because the enrichment gate demanded `Heat >= 80.0%`, solo breaking tweets were mathematically barred from enrichment forever until expiring at 50h. **Fix:** Dual Qualification Gate adding `ArticleCount == 1 && (SeedGravity >= 0.50 || MaxInterest >= 75.0%)`.
2. **The Algolia 48-Hour Blind Spot:**
   Searching Algolia HN with `created_at_i >= cutoff48h` returned 0 hits for recycled 60-day-old stories, tricking the pipeline into treating them as breaking news. **Fix:** `CheckHistoricalHN` searches Algolia *all-time* by relevance; matches older than 48h with `>= 15` points and `>= 2` entity overlaps trigger `STALE_DROPPED`.
3. **Status Resurrection Overwrite:**
   The maturation loop originally skipped only `PUBLISHED` clusters, overwriting `STALE_DROPPED` back to `STAGED` on the next tick. **Fix:** Explicit guard skipping both `PUBLISHED` and `STALE_DROPPED`.
4. **PostgreSQL `FOR UPDATE SKIP LOCKED` with `LEFT JOIN`:**
   Postgres throws `SQLSTATE 0A000` if `FOR UPDATE` locks the nullable side of a join. **Fix:** `FOR UPDATE OF q SKIP LOCKED` (`0eaf094`).
5. **Nested Mutex Deadlocks & Shutdown Hangs:**
   Fixed a self-deadlock in `monitor.collectPayload` (`5a2384d`), added timeout fallback around `grpcServer.GracefulStop` (`2fb543c`), and ensured clean `os.Exit(0)` on `SIGTERM` (`c3a945f`).
6. **Model Routing & Outage Resilience:**
   Tiered LLM fallback chain with dynamic `/v1/models` resolution and Cloudflare Workers AI Clef fallback when primary Jev fails.

---

## Observed Production Snapshot

Recorded in `PRODUCTION_NOTES.md` (September 26, 2026):

| Metric | Observed Value |
| :--- | :--- |
| Master node (`ampere-master-01`) RAM | `847 MB / 11,927 MB` (`7.1%`) |
| Master node CPU | `2.7%` |
| Articles ingested in PostgreSQL | `4,245` |
| Dense vector embeddings (`3072d`) | `2,131` |
| Connected `scraper-micro` nodes | `4` (`ONLINE`) |
| RouteX cache (via tunnel) | `3,761` cached tweets, `1,607` users |
| Cataloged sources (`config/sources.json`) | `510` (`248` X, `132` Reddit, `99` RSS, `31` Bluesky) |

### Known Deferred Issues (`ISSUES.md`)

A live `GET /api/v1/cards/preview?limit=200` audit (September 30, 2026; 24 synthesized cards) identified follow-up items not yet resolved:
- **Flat ordering keys:** `rank` returned `1` on 24/24 cards, and `cultural_heat_score` saturated at `100` on 19/24 cards due to the `100.0` clamp.
- **Preview queue vs archive:** `/cards/preview` only serves unpublished `SYNTHESIZED` items without `total_count` or cursor pagination.
- **Multi-topic newsletters:** Digest newsletters (e.g., *TLDR AI*, *ByteByteGo*) are safely isolated from contaminating single-story clusters, but require an upstream section chunker to be retained.
- **Deferred daemons:** Weekly/monthly retrospective card synthesis from `story_lifecycles`, reducing `ArcLinker` primary timeout from `20s` to `3–4s`, and optional ONNX `bge-reranker-base` comment reranking (`< 4%` of 12 GB RAM, ~150–250 ms/batch).

---

## Self-Hosting Quick Start

### Prerequisites

- **Go 1.25+** (per `go.mod`)
- **PostgreSQL 16+** with the **`pgvector`** extension installed
- An OpenAI-compatible AI gateway (`AIROUTER_URL` + `AIROUTER_TOKEN`) and/or `GEMINI_API_KEYS`
- Optional: Cloudflare Workers AI credentials for Clef fallback, `TWITTER_SERVICE_URL` for live X search

### 1. Database Setup

```bash
createdb evinous
psql -d evinous -c 'CREATE EXTENSION IF NOT EXISTS "uuid-ossp"; CREATE EXTENSION IF NOT EXISTS vector;'
psql -d evinous -f internal/db/schema.sql
```

Apply subsequent migrations under `internal/db/migrations/` only if upgrading an older database.

### 2. Configure Environment (`.env` / systemd)

Copy `.env.example` to `.env` (never commit `.env`) and set **strong, unique values** for every secret — the service loads `.env` automatically without overriding existing environment variables and fails closed if `AUTH_TOKEN` or `DATABASE_URL` is unset:

```bash
cp .env.example .env
```

| Variable | Default / Example | Required | Purpose |
| :--- | :--- | :---: | :--- |
| `AMPERE_GRPC_PORT` | `50051` | No | gRPC worker streaming port |
| `AMPERE_HTTP_PORT` | `8081` | No | HTTP server port (OTA + cards API) |
| `AUTH_TOKEN` | `<random-32-byte-secret>` | **Yes** | Bearer auth for gRPC, OTA trigger, and cards API |
| `DATABASE_URL` | `postgres://<user>:<pass>@localhost:5432/evinous?sslmode=disable` | **Yes** | PostgreSQL DSN |
| `SOURCES_JSON_PATH` | `config/sources.json` | No | Hot-reloaded source catalog path |
| `DOWNLOADS_DIR` | `downloads` | No | Directory serving `scraper-micro` binaries |
| `NODE_ID` | `ampere-master-01` | No | Node identifier for telemetry |
| `MONITOR_HUB_URL` | `""` | No | Optional WebSocket monitoring hub URL |
| `AIROUTER_URL` | `https://your-gateway.example` | **Yes** (if AI stages enabled) | OpenAI-compatible gateway base URL |
| `AIROUTER_TOKEN` | `<your-gateway-key>` | **Yes** (if AI stages enabled) | Gateway bearer token |
| `GEMINI_API_KEYS` | `""` | No | Comma-separated fallback keys for `ArcLinker` |
| `API_KEYS_FILE` | `""` | No | Optional path to a local key file for `ArcLinker` |
| `CLEF_FALLBACK_ENABLED` | `true` | No | Toggle Cloudflare Workers AI Clef fallback for Jev |
| `CLOUDFLARE_ACCOUNT_ID` | `""` | If Clef direct enabled | Cloudflare account ID |
| `CLOUDFLARE_API_TOKEN` | `""` | If Clef direct enabled | Cloudflare Workers AI token |
| `CLOUDFLARE_CLEF_MODEL` | `clef` | No | Cloudflare Workers AI model name |
| `JEV_ENABLED` / `JEV_BATCH_SIZE` / `JEV_INTERVAL_SEC` | `true` / `10` / `30` | No | Phase 4 triage daemon |
| `EMBEDDING_ENABLED` / `EMBEDDING_MODEL` / `EMBEDDING_DIMENSIONS` | `true` / `gemini-embedding-2` / `3072` | No | Phase 5 vectorizer |
| `CLUSTERING_ENABLED` / `CLUSTERING_WINDOW_HOURS` / `CLUSTERING_MATURATION_HOURS` | `true` / `48` / `12` | No | Phase 6 clustering window and incubation |
| `CLUSTERING_HEAT_THRESHOLD` / `CLUSTERING_FALLBACK_HEAT_THRESHOLD` | `80.0` / `75.0` | No | Qualification heat thresholds |
| `ARC_LINKER_ENABLED` / `ARC_LINKER_MODEL` / `ARC_LINKER_FALLBACK_MODEL` | `true` / `gemini-3.5-flash-lite` / `gemini-3.1-flash-lite` | No | Sequel linking judge |
| `ENRICHMENT_ENABLED` / `TWITTER_SERVICE_URL` | `true` / `https://your-twitter-service.example` | No | Active search enrichment |
| `COMPRESSION_ENABLED` / `SYNTHESIS_ENABLED` | `true` / `true` | No | Comment compression & card synthesis daemons |
| `ROUTEX_ENABLED` / `ROUTEX_MIN_PROFILES` / `ROUTEX_MAX_PROFILES` | `true` / `15` / `25` | No | Optional RouteX X browsing governor |

### 3. Run Locally or Deploy on OCI ARM64

```bash
go test ./...
go build -ldflags="-s -w" -o bin/manger-ampere ./cmd/manager
./bin/manger-ampere
```

Or use `setup.sh` on Ubuntu ARM64 after exporting `DB_USER`, `DB_PASSWORD`, `AUTH_TOKEN`, and `MONITOR_HUB_URL` to install PostgreSQL 16 + `pgvector`, apply the schema, open ports `50051`/`8081`, and register the `systemd` unit.

### 4. Fleet OTA Rollouts

Place a compiled `linux/amd64` worker binary at `$DOWNLOADS_DIR/scraper-micro` and trigger a graceful rolling update (each worker updates only after finishing its active scrape):

```bash
curl -X POST http://<your-ampere-host>:8081/api/v1/fleet/trigger-update \
  -H "Authorization: Bearer $AUTH_TOKEN"
```

---

## Companion Repositories

- **Worker fleet:** [`criticalstrike18/scraper-micro`](https://github.com/criticalstrike18/scraper-micro) — lightweight 1 GB RAM AMD64 Go workers
- **Research, services & benchmarks:** [`criticalstrike18/evinous-core`](https://github.com/criticalstrike18/evinous-core) — `twitter-service`, `x_scraper`, `routex-agent`, `monitoring-dashboard-ai`, evaluation harness, and reranker/LLM benchmarks
- **Public web UI:** [`criticalstrike18/evinous-intelligence-cards`](https://github.com/criticalstrike18/evinous-intelligence-cards) ([live](https://evinous-cards.pages.dev))

## License

MIT — see [LICENSE](./LICENSE).
