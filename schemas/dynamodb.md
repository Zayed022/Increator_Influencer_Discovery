# DynamoDB Tables

## rate_limits

- **PK**: `platform_app` (string) – e.g. `instagram:prod`, `youtube:prod`
- **SK**: `bucket_id` (string) – e.g. `2025-11-28T15:30` (minute-level window)
- **Attributes**:
  - `tokens_used` (number)
  - `window_start` (ISO timestamp)
  - `limit_per_window` (number)

Used by connectors to enforce token-bucket style rate limiting.

## ingestion_jobs

- **PK**: `job_id` (string, UUID)
- **Attributes**:
  - `platform` (string)
  - `job_type` (string: `refresh` or `discovery`)
  - `status` (string: `pending`, `running`, `failed`, `completed`)
  - `cursor` (string, nullable)
  - `attempts` (number)
  - `last_error` (string, nullable)
  - `updated_at` (ISO timestamp)

Used by Airflow and connectors to coordinate long-running jobs and resume from cursors.
