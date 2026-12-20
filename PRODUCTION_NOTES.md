# Evinous Processing Pipeline: Comprehensive Production Notes
**Author**: Antigravity Intelligence System  
**Updated**: September 26, 2026  
**Repositories Involved**: [`manger-ampere`](../evinous/CODE/manger-ampere), [`twitter-service`](../evinous/CODE/twitter-service), [`monitor-main-ai`](../evinous/CODE/monitor-main-ai)

---

## 1. Executive Summary & Architecture Overview

Over the past 48 hours, the Evinous ingestion, clustering, and intelligence pipeline underwent a complete architectural overhaul to eliminate deadlocks, fix classification blind spots, and guarantee ground-truth novelty verification for solitary and linkless stories.

```mermaid
flowchart TD
    RawArticles[Raw Scraped Articles: X, Reddit, RSS, HN, Bluesky] --> JEV[JEV Semantic Filter & Archetype Classifier]
    JEV --> PG[Postgres Vector Store pgvector]
    PG --> ClusterEngine[Seeded Radial Clustering Engine]
    
    subgraph ActiveEnrichment[Active Search Enrichment & Ground-Truth Verification]
        DualGate{Dual Qualification Gate}
        LinklessCheck{Has Outbound Link?}
        HNAllTime[Algolia HN All-Time Historical Check]
        XSearch[Twitter / X Live Search via route-x]
        RedditTask[Scrape Queue Dynamic Reddit Dispatch]
    end

    ClusterEngine --> DualGate
    DualGate -->|ArticleCount == 1 & High Interest| LinklessCheck
    DualGate -->|Heat >= 80% & Interest >= 75%| LinklessCheck
    LinklessCheck -->|Linkless / Aggregator| HNAllTime
    HNAllTime -->|Older Coverage Found > 48h| StaleDrop[Mark STALE_DROPPED & Alert]
    HNAllTime -->|Fresh News| XSearch
    LinklessCheck -->|Has Outbound Link| XSearch
    XSearch --> RedditTask
    RedditTask --> Dossier[Staged Dossier & Context Compressor]
    Dossier --> Synthesis[Step 2 Editorial Synthesis]
```

---

## 2. Issues Tackled & Root-Cause Analyses

### A. The Solitary Post Mathematical Deadlock (Catch-22)
* **The Problem**: Posts from solitary sources (e.g., a solo tweet from a niche company, an initial leak, or a standalone press announcement) could never trigger Active Search Enrichment, even if audience interest was 100%.
* **Mathematical Root Cause**: Cultural heat is computed with volume log-dampeners in [`internal/clustering/engine.go`](./internal/clustering/engine.go):
  $$\text{Multiplier} = (1.0 + 0.2 \log_2(1 + N_{\text{articles}})) \times (0.5 + 0.15 \log_2(2 + 0.1 N_{\text{comments}}))$$
  For a solitary item ($N=1, C=0$):
  $$\text{Multiplier} = (1.0 + 0.2(1)) \times (0.5 + 0.15(1)) = 1.2 \times 0.65 = 0.78$$
  $$\text{Max Heat} = 100.0 \times 0.78 = 78.0\%$$
  Because the active enrichment gate strictly demanded $\text{HeatScore} \ge 80.0\%$, solitary posts were mathematically barred from enrichment forever. They incubated until hitting 50 hours and were then dropped as stale.
* **The Solution**: Implemented a **Dual Qualification Gate** in [`internal/clustering/service.go`](./internal/clustering/service.go) and [`internal/enrichment/enricher.go`](./internal/enrichment/enricher.go):
  - **Gate 1**: $\text{HeatScore} \ge 80.0\%$ and $\text{Interest} \ge 75.0\%$ (standard multi-item clusters).
  - **Gate 2**: $\text{ArticleCount} = 1$ and ($\text{SeedGravity} \ge 0.50$ or $\text{MaxInterest} \ge 75.0\%$) (solitary candidate qualification bypass).

---

### B. The Algolia 48-Hour Filter Blind Spot
* **The Problem**: When a social account or news aggregator posted linkless commentary about an older story (e.g., a product release from 60 days ago), Evinous had no way of knowing it was recycled news.
* **Root Cause**: `FetchHackerNews` searched Algolia with `numericFilters=["created_at_i >= cutoff48h"]`. Algolia returned 0 hits for stories older than 48 hours. The system assumed "no previous discussion exists" and treated the recycled claim as breaking news!
* **The Solution**: Added [`CheckHistoricalHN`](./internal/enrichment/enricher.go#L278-L330):
  - Queries Algolia sorted by **relevance across all time** (`hitsPerPage=5`).
  - If a discussion item is found with creation age $> 48\text{h}$, $\ge 15$ community points, and $\ge 2$ named entity overlaps, the story is classified as old/recycled.
  - The cluster status is immediately updated to `STALE_DROPPED`, and a high-visibility warning is logged to telemetry.

---

### C. The Status Resurrecting Overwrite Regression
* **The Problem**: When a cluster was identified as stale during active enrichment and tagged `STALE_DROPPED`, subsequent cluster cycles resurrected it back to `STAGED`.
* **Root Cause**: In [`internal/clustering/engine.go`](./internal/clustering/engine.go), the maturation status loop only skipped `cl.Status == "PUBLISHED"`. Because the cluster age was $\le 50.0\text{h}$, the engine re-evaluated it and overwrote `Status = "STAGED"`.
* **The Solution**: Updated line 370 in `engine.go`:
  ```go
  if cl.Status == "PUBLISHED" || cl.Status == "STALE_DROPPED" {
      continue
  }
  ```
  `STALE_DROPPED` clusters are now permanently preserved and never resurrected.

---

### D. Missing Outbound Link Detection for Aggregator & Social Seed Posts
* **The Problem**: Social accounts on X, Reddit, or Bluesky often post short takes without outbound URLs. The system recorded `SeedExtractedAt` as the discovery timestamp, conflating the tweet's post time with the actual event's origin time.
* **The Solution**: Created [`HasOutboundLink(art *db.ClusterableArticleRecord) bool`](./internal/enrichment/enricher.go#L112-L142).
  - Inspects article URL, title, and raw text.
  - Strips internal social hosts (`x.com`, `twitter.com`, `reddit.com`, `bsky.app`).
  - Solitary items without outbound links automatically undergo mandatory external verification before qualification.

---

### E. Live Twitter / X Community Search Integration
* **The Problem**: Evinous scraped predetermined X profiles via RouteX, but had no dynamic search mechanism to query X for breaking keyword discussions during active enrichment.
* **The Solution**:
  - Integrated `FetchTwitterSearch` querying `twitter-service` (`/api/search?q=...&hours=48&limit=3&sort=best`).
  - Set default `TwitterServiceURL` to `https://route-x.skimdaily.com` backed by Cloudflare Tunnel.
  - Absorbed practitioner tweets into `cl.Partition.PublicReactions` and hydrated discussion comments.

---

### F. Mutual Lock Deadlock in Monitor Telemetry
* **The Problem**: Monitor telemetry thread intermittently froze during analytical cold metric pushes.
* **Root Cause**: A nested mutex acquisition inside `collectPayload` occurred while holding the parent telemetry lock.
* **The Solution**: Decoupled lock scopes, ensuring mutexes are never acquired concurrently in nested telemetry collection routines.

---

### G. Compression Model Hierarchy
* **The Problem**: Large comment volumes consumed excessive context window tokens in Step 2 Editorial Synthesis.
* **The Solution**: Integrated high-density context compression:
  - **Primary Model**: `gemini-4-hydrogen-medium`
  - **Fallback Model**: `gemini-4-hydrogen-low` (+ dynamic `/v1/models` available-model fallback)
  - Collapses 10–40 raw comments into dialetical debate points, preserving fringe nuances and technical rebuttals while cutting token consumption by ~70%.

---

## 3. Detailed Component State & Configuration

### A. Environment Configuration (`config.go`)
| Variable | Production Value | Purpose |
| :--- | :--- | :--- |
| `CLUSTERING_WINDOW_HOURS` | `50` | Dynamic active incubation window |
| `CLUSTERING_HEAT_THRESHOLD` | `80.0` | Default qualification threshold for multi-article clusters |
| `CLUSTERING_FALLBACK_HEAT_THRESHOLD` | `75.0` | Fallback threshold for high-volume cycles |
| `ENRICHMENT_ENABLED` | `true` | Active search enrichment toggle |
| `ENRICHMENT_MODEL` | `gemini-4-hydrogen-medium` | Query synthesis and entity extraction |
| `ENRICHMENT_FALLBACK_MODEL` | `gemini-4-hydrogen-low` | Fallback query synthesis |
| `TWITTER_SERVICE_URL` | `https://route-x.skimdaily.com` | X search endpoint via Cloudflare Tunnel |
| `COMPRESSION_MODEL` | `gemini-4-hydrogen-medium` | Comment compression model |
| `COMPRESSION_FALLBACK_MODEL` | `gemini-4-hydrogen-low` | Comment compression fallback |

### B. Fleet Status & Health
As of **September 26, 2026, 13:25 UTC+5:30**:
* **Ampere Master Node (`ampere-master-01`)**: `ONLINE`, `HEALTHY`
  * RAM: 847 MB / 11,927 MB (7.1%)
  * CPU: 2.7%
  * Total Articles Ingested: 4,245
  * Vector Embeddings: 2,131 (3,072 dimensions)
* **Micro Scraper Nodes**: `micro-sk1`, `micro-sk2`, `micro-ty-2`, `micro-ap1` all `ONLINE` and `FREE`
* **RouteX Tunnel (`routex-mobile-01`)**: `ONLINE`, 3,761 cached tweets, 1,607 users
* **Monitor Hub (`monitor-hub-01`)**: `ONLINE`, SQLite WAL active

---

## 4. Edge Cases Handled & Guardrails

1. **Recycled Press Releases / Viral Reposts**:
   - *Edge Case*: A user posts "Company X just raised $50M!" but the round was announced 4 months ago.
   - *Guardrail*: `CheckHistoricalHN` detects high-point HN threads created $>48\text{h}$ ago with matching entity overlap. Flags cluster as `STALE_DROPPED`.
2. **True Breaking Zero-Day Leaks**:
   - *Edge Case*: A lone engineer tweets about a zero-day exploit without an outbound link.
   - *Guardrail*: Qualifies via Gate 2 (`ArticleCount == 1 && MaxInterest >= 75%`). HN all-time returns 0 hits (fresh). Enqueues Reddit search and queries X to gather reactions, elevating cultural heat into `READY_TO_SYNTHESIZE`.
3. **Ambiguous Vertical Misclassification**:
   - *Edge Case*: An AI paper or agent release labeled as generic "software" or "startups".
   - *Guardrail*: `IsAITitle` heuristics scan for keywords (`agentic`, `claude`, `deepseek`, `llm`, etc.) and canonicalize the vertical to `ai` before clustering and prompt injection.
4. **Transient AI Router Outages**:
   - *Edge Case*: Primary or fallback models experience retirement, restricted access, 503s, or latency spikes.
   - *Guardrail*: Tiered model fallbacks (`gemini-4-hydrogen-medium` $\to$ `gemini-4-hydrogen-low` $\to$ dynamic `/v1/models` available-model fallback) plus local heuristic extraction if all LLMs fail.

---

## 5. Verification Checklist & Testing Summary

* [x] Unit tests in `internal/enrichment`:
  - `TestHasOutboundLink`: Validates external vs internal social domains.
  - `TestShouldEnrich`: Verifies dual qualification gate for both standard and solitary posts.
  - `TestCheckHistoricalHN_StaleStory`: Validates Algolia all-time staleness detection.
  - `TestEnrichClusterWithMocks`: Verifies end-to-end query generation and Reddit task queue dispatch.
  - `TestEnrichCluster_SolitaryLinkless_StaleDropped`: Verifies stale dropping logic.
* [x] Unit tests in `internal/clustering`:
  - `TestStrictNonTransitiveBinding`: Confirms $\ge 0.82$ cosine similarity and entity overlap binding.
  - `TestCulturalHeatAndMaturationGate`: Validates volume multipliers and 4h fast-track.
  - `TestIndependentAndLinkedClusters`: Confirms narrative sequel tracking.
* [x] Cross-platform builds:
  - Windows binary (`manager.exe`) compiled cleanly.
  - Linux ARM64 binary (`bin/manger-ampere`) compiled and deployed via GitLab CI runner.
* [x] Live search service:
  - `twitter-service.exe` active on port 7894.
  - Cloudflare tunnel active on `https://route-x.skimdaily.com`.
  - `/health` and `/api/search` verified responsive.
