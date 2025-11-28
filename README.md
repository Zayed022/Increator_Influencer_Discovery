# InCreator AI - Scalable Influencer Discovery System
## Founding Engineer Assignment

This repository contains the proposed architecture and supporting technical artifacts
for a multi-platform influencer discovery engine that scales to **250M+ creators**
across Instagram, YouTube, TikTok, and X.

---

##  Architecture Overview

Below is the high-level system architecture demonstrating:

- Multi-platform ingestion
- Rate-limited data collection
- Identity resolution and enrichment pipeline
- Vector-based search and ranking
- AWS cloud infrastructure
- Monitoring, security & multi-tenant isolation

###  System Architecture Diagram

> Full diagram located in `/architecture/architecture-diagram.png`

![System Architecture](./architecture/architecture-diagram.png)

---

##  Components

### 1. Ingestion Layer
- Airflow orchestrates ingestion and refresh schedules
- Platform connectors (IG / YT / TikTok / X) run on ECS
- Token-bucket rate limiting via DynamoDB
- Event stream via Kinesis/SQS

### 2. Enrichment & AI Pipeline
- ECS workers normalize and enrich data
- Embedding generation using Bedrock / OpenAI
- LLM-based niche & brand-safety classification
- Identity resolution via Neptune graph + Aurora metadata

### 3. Storage & Indexing
- Aurora Postgres = system of record
- S3 = raw + curated creator/content data
- OpenSearch Serverless = vector search (kNN)
- DynamoDB = job state, rate limiting

### 4. API & Search Layer
- API Gateway + ECS backend
- Search & ranking service
- Vector + metadata re-ranking flow

### 5. Monitoring & Security
- CloudWatch, Prometheus/Grafana, X-Ray, OTel traces
- IAM & Secrets Manager
- Terraform / CDK for IaC

---

##  Technical Artifacts

| Item | Location |
|-------|---------|
| Airflow DAG example | `/dags/creator_ingestion_dag.py` |
| Sample DB schemas | `/schemas/postgres.sql` |
| NoSQL tables | `/schemas/dynamodb.md` |
| OpenAPI spec | `/api/openapi.yaml` |
| Cost estimates | `/cost/cost_model.md` |

---

##  Scaling Roadmap (1M → 250M)
- Start with 5-10M creators for PMF experimentation
- Scale OpenSearch into multi-collection layout
- Introduce tiered AI processing for cost control
- Move to real-time stream enrichment where needed
- Explore self-hosted embeddings/LLM to reduce cost

---


Mohd Zayed Ansari

