# Cost Model (Order-of-Magnitude Estimates)

> These are **rough** directional numbers to reason about design trade-offs, not precise quotes.

## Key Drivers

- **Storage**
  - S3 for raw and curated data (cheap)
  - Aurora Postgres for structured metadata
  - OpenSearch for vectors + inverted index
- **Compute**
  - ECS Fargate for ingestion + enrichment
  - Airflow / orchestration overhead
- **AI**
  - Embedding + LLM calls

Assumptions:

- Average creator:
  - 30KB of structured metadata in Aurora
  - 10–20MB of raw content JSON/media references in S3 (sampling, not everything)
- Embeddings:
  - 1 profile embedding per creator
  - Occasional recomputation
- LLM:
  - Run niche classification and brand safety once at onboarding + periodic refresh

## 1M Creators (Early PMF)

- **S3**: ~10–20 TB raw → low hundreds of $/month
- **Aurora**: ~30GB data; small serverless cluster → few hundred $/month
- **OpenSearch**:
  - 1M vectors + text index → few hundred $/month
- **Compute (ECS, Airflow)**:
  - Light ingestion + enrichment → few hundred $/month
- **AI**:
  - 1M embedding calls + 1M small LLM classification calls over time
  - If ~$0.0001–0.0004 per embedding and ~$0.001–0.005 per classification:
    - Few thousand $ for initial backfill, then much lower monthly

Total: low to mid **single-digit $k/month** range.

## 50M Creators

- **S3**: 500–1000 TB → several thousand $/month
- **Aurora**: 1.5TB structured → larger serverless cluster or provisioned + read replicas
- **OpenSearch**:
  - 50M vectors + high query throughput → low to mid five figures $/month
- **Compute**:
  - Higher ingestion parallelism → several thousand $/month
- **AI**:
  - Embeddings + LLM at 50x scale; need:
    - Aggressive sampling
    - On-demand scoring
    - Possibly cheaper self-hosted models

Total: **tens of thousands $/month**, strongly dependent on AI usage patterns.

## 250M Creators

At this scale, AI and search dominate:

- Vector index likely split across multiple collections/regions
- Embeddings and LLM calls must be heavily optimized:
  - Tiered creators
  - Only top % get full AI treatment
- Expect **high five to low six figures $/month** depending on:
  - Refresh frequency
  - Query volume
  - Use of managed vs self-hosted models

Key takeaway: the architecture is designed so:
- We can be generous with AI at 1M creators
- We selectively dial it back or self-host as we approach 50M–250M
