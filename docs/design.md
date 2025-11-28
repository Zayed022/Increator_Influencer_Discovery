# InCreator Influencer Discovery – System Design

## 1. Goals & Product Requirements

We want to build a multi-platform influencer discovery system that:

- Indexes 250M+ creators across Instagram, YouTube, TikTok, and X
- Allows rich search: niche, audience, geo, language, reach, engagement, brand safety
- Supports embedding-based semantic discovery (“creators similar to X”, “fitness moms in India”)
- Updates data incrementally with platform rate limits
- Is safe for multi-tenancy (many brands/Agencies) and cost-aware

---

## 2. Data Model & Partitioning

### 2.1 Core Entities (Aurora Postgres)

**creators**

- `creator_id (UUID, PK)` – unified identity across platforms  
- `primary_handle` – canonical handle (typically Instagram or YouTube)  
- `display_name`  
- `primary_platform` (`enum('instagram','youtube','tiktok','x')`)  
- `country`, `city`, `language`  
- `niches (text[])` – from LLM classification  
- `audience_clusters (jsonb)` – coarse segments  
- `brand_safety_score (float)`  
- `fake_follower_risk_score (float)`  
- `created_at`, `updated_at`

Partitioning: hash partition on `creator_id` for write distribution. Indexes on `(country, niches)`, `(primary_platform)`.

**platform_profiles**

- `platform_profile_id (bigserial, PK)`  
- `creator_id (UUID, FK -> creators)`  
- `platform` (enum)  
- `platform_user_id` (string) – numeric ID / channel ID  
- `username`, `display_name`, `bio`  
- `followers_count`, `following_count`, `posts_count`, `avg_views`, `avg_engagement_rate`  
- `audience_geo (jsonb)` – {country -> %, city -> %}  
- `audience_gender (jsonb)`  
- `audience_age (jsonb)`  
- `last_synced_at`, `last_content_synced_at`

Index: `(platform, platform_user_id)` unique, `(creator_id)`.

**content_items** (minimal index; heavy payload goes to S3)

- `content_id (bigserial, PK)`  
- `creator_id`  
- `platform`  
- `platform_content_id`  
- `url`  
- `published_at`  
- `likes`, `comments`, `shares`, `views`  
- `short_caption` (truncated)  
- `embedding_id` (FK to vector index metadata if needed)

We do not store full media; raw JSON and text are in S3.

### 2.2 Vector Search (OpenSearch Serverless)

We use OpenSearch Serverless with:

- One index: `creator_index`
- Fields:
  - `creator_id` (keyword)
  - `platforms` (keyword[])
  - `niches` (keyword[])
  - `country`, `language`
  - `followers_bucket` (keyword: e.g. `10k-50k`)
  - `engagement_bucket` (keyword)
  - `profile_embedding` (knn_vector, dim=768)
  - `audience_embedding` (knn_vector, dim=256)

Primary partitioning done by OpenSearch; we keep the number of shards low initially, scale as we grow.

### 2.3 Operational Metadata (DynamoDB)

Dynamo tables:

- `rate_limits`  
  - PK: `platform_app` (e.g. `instagram:prod`), SK: `bucket_id` (minute)  
  - Attributes: `tokens_used`, `window_start`  
- `ingestion_jobs`
  - PK: `job_id`  
  - Attributes: `platform`, `status`, `cursor`, `last_error`, `attempts`

This isolates high-write operational workloads from Aurora.

---

## 3. Ingestion Cadence, Scaling, Retries & Backfills

### 3.1 Ingestion Flow

1. **Airflow** schedules DAGs per platform:
   - Discovery DAG (finding new creators)
   - Refresh DAG (refresh metrics for known creators)
2. Tasks call **ingestion connectors** running on ECS Fargate:
   - Use platform APIs / search endpoints / saved lists / platform exports
   - Each connector emits normalized events to **Kinesis Data Streams**
3. **Enrichment workers** consume from Kinesis:
   - Validate payload → write raw JSON to `s3://increator/raw/{platform}/...`
   - Transform to normalized creator/profile/content models
   - Upsert to Aurora (idempotent on platform_user_id)
   - Trigger LLM & embeddings enrichment asynchronously
   - Send failures to SQS DLQ

### 3.2 Cadence

- Hot creators (frequently searched or high value):
  - Refresh profile stats daily
  - Sample recent content (last 30 days) daily
- Long tail:
  - Refresh every 7–30 days depending on activity & follower size
- New discovery:
  - Continuous small jobs using seed accounts, hashtags, search terms
  - Platform-specific tuning

Cadence control is stored in Aurora (`creators.next_refresh_at`) and orchestrated in Airflow using SQL sensors.

### 3.3 Scaling & Rate Limits

Rate limits are enforced in **ingestion connectors**:

- For every outbound API call:
  - Check `rate_limits` in DynamoDB using a token-bucket algorithm
  - If token not available: backoff + requeue
- Airflow controls **global concurrency** per platform using pools and task-level concurrency limits.
- We horizontally scale connectors (ECS tasks) up/down based on Kinesis lag and schedule.

Retries:

- Transient errors: exponential backoff (e.g. 3–5 retries)
- Permanent errors (4xx): written to dead-letter table / SQS for later analysis
- Platform timeouts: connector writes job state to `ingestion_jobs` so Airflow can resume from cursor.

### 3.4 Backfills

For backfill (e.g., onboarding a new region/platform):

- Use dedicated Airflow backfill DAG with:
  - Higher concurrency but stricter rate-limit thresholds
  - Long-running Kinesis consumers
- Backfills are tagged so enrichment can be lower priority in the LLM/embedding queue when needed.

---

## 4. Identity Resolution Across Platforms

Goal: unify platform profiles into a single `creator_id`.

### 4.1 Deterministic Signals

- Exact match on:
  - Same external website URL (normalized) across profiles
  - Same email handle (when visible)
  - Cross-linked handles (bio contains “YouTube: @xyz”, etc.)

We maintain a **canonical identity graph** in Aurora:

- `identity_links` table:
  - `source_platform_profile_id`
  - `target_platform_profile_id`
  - `link_type` (`website`, `email`, `self_mention`, `llm_suggested`)
  - `confidence` (0–1)

A simple Union-Find (disjoint set) algorithm runs periodically in a service to collapse connected components into a single `creator_id`.

### 4.2 Probabilistic / AI Signals

We use a small ML/LLM pipeline:

- Features:
  - `display_name` similarity (fuzzy string)
  - `username` similarity (normalized handle)
  - Overlap in `bio` semantics (embedding cosine similarity)
  - Shared external links domain (even if path differs)
  - Geography & language consistency
- Model: start with rule-based + score threshold, evolve to a simple gradient boosted tree or LLM classification.
- For ambiguous matches:
  - Insert `identity_links` with lower confidence
  - Flag for manual review or wait for more signals

Identity resolution is run as a nightly batch job and also on-demand when new high-signal data arrives.

---

## 5. Retrieval & Ranking Flow

### 5.1 Retrieval

User query patterns:

- Faceted search:
  - “Fitness creators in India with 10k–100k followers and engagement > 3%”
- Semantic:
  - “Moms who make funny reels about toddler food”
- Similarity:
  - “Creators similar to @some_handle”

Flow:

1. **Query understanding (LLM)**:
   - Parse the query into:
     - Filters (country, language, follower band, platforms)
     - Semantic intent (topic embedding)
2. **Candidate retrieval**:
   - If `similar_to_handle`:
     - Fetch that creator’s `profile_embedding` from OpenSearch
     - kNN search on `creator_index` using that vector
   - Else:
     - Use query embedding (via the same encoder) for kNN search
   - Apply hard filters in OpenSearch (country, follower_bucket, etc.)
   - Return top N (e.g. 500–1,000 candidates)
3. **Feature augmentation**:
   - Pull richer metrics from Aurora for candidates:
     - Multi-platform reach
     - Trending score (recent growth)
     - Brand safety, risk flags
4. **Ranking**:
   - Start with a weighted score:
     - `score = w1 * vector_sim + w2 * engagement_score + w3 * recency_boost + w4 * brand_safety`
   - For top K (e.g. 50), optionally pass to an LLM re-ranker:
     - Input: query + structured creator card (bio, niches, summary stats)
     - Output: rerank order + optional explanations

### 5.2 Caching

- For common queries (e.g. preset filters), cache results in Redis or DynamoDB with TTL (5–15 minutes).
- We also cache embeddings for frequent queries to avoid recomputing.

---

## 6. How AI Fits In

### 6.1 Embeddings

We use embeddings for:

- Creator profile: embedding of normalized “profile text”
  - Combined from username, display_name, bio, top hashtags, sample captions
- Audience: aggregation of follower audience descriptors (where available)
- Query: embedding of free-text query

Model choices:

- Off-the-shelf text embedding model (e.g., 768-dim).  
- Stored in OpenSearch as `knn_vector`.

### 6.2 Metadata Extraction & Classification

From raw S3 payloads, an enrichment worker:

1. Extracts text features:
   - Captions, titles, hashtags, categories
2. Calls LLM to:
   - Infer `niches` (e.g., “fitness”, “yoga”, “mom lifestyle”)
   - Infer `content_tone` (serious, humorous, controversial)
   - Infer sensitive topics for brand safety (politics, hate, NSFW)
3. Creates structured metadata:
   - `niches (text[])`
   - `brand_safety_flags (jsonb)`

### 6.3 Scoring & Risk

LLM-based scoring:

- Input: recent posts, bio, brand brief (optional)
- Output:
  - `brand_fit_score` for a given brand brief
  - Explanation that can be surfaced in UI later

We run heavier LLM scoring only for top candidates or on demand, to control cost.

---

## 7. Monitoring, Observability & Cost Expectations

### 7.1 Monitoring & Observability

- Metrics (CloudWatch, Prometheus):
  - Ingestion:
    - events / minute per platform
    - Kinesis lag
    - connector error rates
  - Enrichment:
    - LLM requests, latency, error rate
    - embedding generation latency
  - Search:
    - p95 latency per endpoint
    - OpenSearch kNN latency
  - Data quality:
    - fraction of creators with missing niches / embeddings
- Tracing:
  - OpenTelemetry integrated into API, enrichment workers, and connectors.
- Alerts:
  - High ingestion failure % per platform
  - OpenSearch or Aurora CPU / storage thresholds
  - LLM error spike or cost spike

### 7.2 Cost Drivers (High-Level)

Major drivers:

- LLM & embedding inference
- OpenSearch (storage + throughput)
- Aurora storage & IO
- ECS Fargate compute for ingestion/enrichment
- Kinesis traffic, S3 storage (cheap relative to others)

We start lean:

- Keep content sampling small (e.g., last 20–50 posts per creator)
- Only compute expensive LLM scores for:
  - top tier creators
  - or per-request top K candidates

A more detailed cost model is in `cost/cost_model.md`.

---

## 8. Security & Multi-Tenancy

### 8.1 Security

- Network:
  - All services run in private subnets; public ALB for API, using HTTPS only.
- Data:
  - At rest encryption:
    - S3, Aurora, DynamoDB, OpenSearch with KMS-managed keys
  - In transit: TLS everywhere
- Secrets:
  - AWS Secrets Manager for API keys, DB creds, platform tokens.
- Access:
  - IAM roles per service (least privilege)
  - Platform connectors use dedicated app credentials and are isolated by IAM / security groups.

### 8.2 Multi-Tenancy

We have many customers (brands, agencies) over the same global creator graph:

- `tenants` table in Aurora:
  - `tenant_id`, `name`, `plan`, `settings`
- `tenant_creator_overrides`:
  - Per-tenant tags, notes, blocklists, custom scores
- Row-level isolation:
  - Discovery graph is global
  - Tenant-specific data (shortlists, campaigns, notes) is namespaced by `tenant_id`
- API keys:
  - Issued per tenant
  - Enforced scopes and rate limits (Dynamo-backed token bucket)

For stricter requirements (e.g., large enterprise):

- Optionally deploy logically separate OpenSearch collections or use per-tenant `tenant_id` filter enforced in the API.

---

## 9. Trade-Offs & 12-Month Scaling Roadmap

### 9.1 What to Ship Now (Pre-PMF)

**Optimize for speed & learning:**

- Keep storage and infra simple:
  - Aurora Postgres + S3 + OpenSearch
  - Single shared OpenSearch collection, no multi-cluster complexity
- Ingestion:
  - Use Airflow + ECS connectors + Kinesis
  - Start with a smaller subset of creators (e.g., 5–10M) focused on key verticals and regions
- AI:
  - Use one solid text embedding model
  - LLM for:
    - niche classification
    - brand safety tagging
  - No heavy LLM-based re-ranking in the critical path initially (optional)
- Identity resolution:
  - Start with deterministic plus simple rules
  - Manual correction UI later (out of scope for assignment)
- Monitoring:
  - Focus on the basics: ingestion volume, error rates, API latency

**Simplifications (intentional):**

- No complex feature store; compute candidate features on the fly from Aurora + OpenSearch
- No real-time streaming updates; near real-time (minutes) is ok
- Use a single region (e.g., `us-east-1`) initially

### 9.2 Next 6–12 Months (Scaling to 250M Creators)

As we approach 50M–250M creators:

- **OpenSearch / Vector Scaling**
  - Split into multiple collections (e.g., by region or follower band)
  - Consider dedicated vector DB if OpenSearch costs/latency become problematic
- **Ingestion & Infra**
  - Move connectors into their own repo/service with autoscaling tuned by Kinesis lag
  - Introduce backpressure control between Kinesis and enrichment to avoid LLM cost spikes
- **AI Improvements**
  - Train a lightweight ranking model using historical selection data
  - Add LLM re-ranking only for top K after a cheaper first stage
  - Explore cheaper open-source embedding models deployed on our own GPUs if usage is high
- **Data Architecture**
  - Introduce a lakehouse (Iceberg/Delta on S3) for analytical workloads
  - Add materialized views or a feature store for frequently used features
- **Multi-Tenancy**
  - Hard per-tenant usage limits and throttling
  - Org-level audit logging and SSO (SAML/OIDC) as needed

### 9.3 Where We Choose Simplicity / Cost Savings

- Avoid over-sharding early:
  - Single Aurora cluster, one OpenSearch collection; scale vertically first.
- AI:
  - Make LLM-based scoring an optional, value-added feature
  - Keep core search usable even without LLM (filters + embeddings)
- Ingestion:
  - No per-creator real-time updates; schedule-based refresh is enough for PMF
- Analytics:
  - BI runs off S3 exports + read replica, not a complex separate warehouse initially.

---

This design aims to be “AI-first” where it clearly adds value (discovery, classification, ranking), while keeping the backbone of the system straightforward, cost-aware, and incrementally scalable to 250M+ creators.
