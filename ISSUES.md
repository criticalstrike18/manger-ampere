# Evinous / Manger-Ampere: Deferred Issues & Engineering Backlog

This document tracks non-blocking, architectural refinements and backlog items identified during the Ampere-1 pipeline audit. These items are deferred while current development focuses on the **First Breaking Intelligence Card Production**.

---

## 1. Comment Reranking (BGE Cross-Encoder / Semantic Reranker)

### Context & Need
In high-velocity viral threads (e.g. 300+ comments on Hacker News or Reddit), ranking comments strictly by SQL `score DESC LIMIT 50` sometimes biases toward early witty one-liners rather than nuanced technical rebuttals or practitioner insights.

### Hardware Feasibility on Ampere-1
* **Available Specs**: 2 vCPU cores, 12 GB RAM.
* **Model Footprint (`bge-reranker-base`)**:
  * Weights: ~440 MB.
  * Runtime Memory: ~350 MB in ONNX Runtime (CPU) or PyTorch INT8.
  * Memory Utilization: **< 4% of the 12 GB RAM**.
  * Inference Latency: ~150–250ms on 2 CPU cores to score 30–50 comment snippets against the canonical headline.
* **Architecture Options**:
  1. **Python Sidecar**: Lightweight FastAPI service running `onnxruntime` + `bge-reranker-base`.
  2. **Go-Native ONNX**: Binding via `onnxruntime-go` directly inside `internal/compressor`.
  3. **AIRouter Endpoint**: Hosted reranker endpoint if zero local CPU load is preferred.

### Why Deferred
Currently, `internal/compressor/service.go` already pairs SQL-ranked comments with **Gemini 3.1 Pro / 3.8 Flash**, which acts as an effective semantic filter during context compression. This is sufficient for breaking card generation.

---

## 2. Multi-Topic Newsletter / Digest Micro-Item Splitting

### Context & Need
Monolithic curated newsletters (e.g., *TLDR AI*, *ByteByteGo*, *Import AI*) contain 5–10 distinct stories in a single publication.
* **Current Behavior**: Radial clustering enforces strict non-transitive binding and vertical isolation (`MatchesAnchor`). As a result, multi-topic newsletters are safely prevented from polluting single-topic breaking clusters. However, the newsletter itself cannot bind cleanly to a single story and is dropped.
* **Planned Solution**:
  * Implement an upstream chunker before Jev evaluation.
  * Split newsletters by Markdown H2/H3 headings or bullet blocks into atomic micro-articles (`source_code: "tldr_ai_section_1"`, etc.).
  * Each sub-item can then be independently embedded and clustered into its respective news event.

---

## 3. Retrospective Weekly & Monthly Card Synthesis Daemon

### Context & Need
* **Current Invariant**: Sequel clusters and narrative updates now successfully link via `ArcLinker` and are assigned `Status = "LINKED_ACCUMULATING"`. They are programmatically blocked from generating redundant breaking cards.
* **Deferred Daemon**:
  * Build a scheduled cron/service that evaluates `story_lifecycles` where `weekly_synthesis_eligible = true` or `monthly_synthesis_eligible = true`.
  * Bundle the initial breaking dossier together with all accumulated sequel clusters (`linked_cluster_ids`) to synthesize Mode 1 / Mode 2 Retrospective Horizon Cards (`horizon: "update1"`, `horizon: "update2"`).

---

## 4. ArcLinker Network Timeout Tuning

### Context & Need
* `TestLiveAIRouterArcLinker_Verification` revealed that when `airouter.skimdaily.com` experiences upstream latency, requests can hang until the 20-second context timeout before tripping the backup model.
* **Refinement**:
  * Reduce primary HTTP request timeout for `AIRouterArcLinker` from 20s to 3–4s.
  * Immediately fall back to the multi-key direct Gemini rotator (`gemini-3.5-flash-lite` / `gemini-3.1-flash-lite`) if AIRouter does not respond within 3 seconds.

---

## 5. Intelligence Card JSON issues (preview payload quality)

### Context & Need
Live `GET /cards/preview?limit=200` observed on 2026-09-30 returned
`{ cards: 24, count: 24, success: true }` (all `status: SYNTHESIZED`).
The payload shape matches the dual-mode contract, but several field-quality
problems break downstream consumers (every card renders `#1` on the dashboard).

### Issues
* **C1. `rank` is `1` on every card (critical).** All 24/24 cards carry
  `"rank": 1` — the field carries zero information and no consumer can sequence
  the queue. Fix: monotonically increasing global rank per synthesis batch
  (`1..N`), or omit the field if ranking is not computed upstream.
* **C2. `cultural_heat_score` is flat `100` on 19/24 cards (critical).**
  Observed values: `100 ×19, 99.78, 88.06, 84.61, 84.29, 80.17`. Combined with
  C1, no usable ordering key exists at all. Fix: heat scores with real variance,
  or a separate `queue_position` / `ordered_at` field defining display order.
* **C3. No stable ordering key exists.** Follows from C1 + C2. Ask: exactly one
  authoritative ordering field per response (server-side rank), stable across
  repeated fetches.
* **C4. `lead_author` missing on 3/24 cards.** Consumers fall back to a generic
  byline and lose attribution. Fix: always present; if truly unknown, send
  `"lead_author": null` explicitly so clients can distinguish "unknown" from
  "field dropped".
* **C5. No `keywords` / `tags` / `entities` on any card (0/24).** Consumers are
  forced to fabricate entity chips by parsing `story_id`, which degrades into
  junk on opaque ids (see C9). Fix: upstream `entities: string[]` (2–5 items).
* **C6. Root-level metric fields duplicate `frontend_serving_metrics`.**
  `cultural_heat_score`, `audience_interest_pct`, `consensus_delta`,
  `lifecycle_horizon` exist both at card root AND inside
  `frontend_serving_metrics` (same values today — silent divergence risk).
  Fix: single source of truth, documented.
* **C7. `mode_1_quick_read` is minimal** (`headline` + `key_takeaways` only).
  Matches current UI needs but differs from the baseline
  `dual_mode_intelligence_cards.json` shape — keep the contract explicit.
* **C8. Microsecond timestamps** (`...34.934139Z`). Harmless in modern parsers,
  but millisecond precision is sufficient and safer for strict ISO parsers.
* **C9. `story_id` format changed vs baseline.** Baseline:
  `evt_<vertical>_<slug>_2026` (human-readable, parseable). Live:
  `story_cluster_<date>_<hash>` / `cluster_<date>_<hash>` (opaque). Fix: keep a
  human-readable slug segment in the id, or ship C5 (`entities`) so nothing
  needs to parse ids.

### Quality gate suggestion
Serve-side assertion before responding: `unique ranks == count` and
`heat variance > 0`. A trivial check would have caught C1/C2 before any client
saw them.

---

## 6. Preview API (`GET /cards/preview`) gaps

### Context & Need
Same observation as §5: the route returns the current unpublished queue only.
Consumers (e.g. the intelligence-cards dashboard, which expects ~72 total cards)
cannot reconcile what they see with what the pipeline produced.

### Issues
* **P1. It's a queue, not an archive.** Returns only currently-unpublished
  `SYNTHESIZED` cards (24 at observation time vs ~72 total produced). Cards
  leave the queue on publish and become unreachable through this route — no
  `limit` value will ever return already-published cards. Ask: archive/history
  route, e.g. `GET /cards?status=any&since=<iso>&limit=&cursor=`, or an
  `include_published` flag on preview.
* **P2. No `total_count` in the envelope.** Envelope is
  `{ cards, count, success }` where `count == cards.length`, so a client cannot
  distinguish "24 is everything" from "24 of 72". Ask: `total_count` (matching
  the filter) alongside `count` (page size).
* **P3. No pagination/cursor — `limit` only.** If the queue ever exceeds the
  requested `limit`, cards are silently dropped with no way to fetch the
  remainder. Ask: cursor- or offset-based pagination
  (`cursor` + `next_cursor`).
