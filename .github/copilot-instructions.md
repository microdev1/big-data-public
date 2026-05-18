# Copilot Instructions for IBD Codebase

## Overview
This repo contains data engineering assignments focused on GCP, Spark, Kafka, and real-time processing. Each assignment is in its own directory with a `README.md` describing the problem, approach, and implementation.

## Architecture & Structure
- **Component Isolation:** Each folder is a standalone project with its own data, scripts, and requirements.
- **Cloud Integration:** Most solutions use GCP services (GCS, Dataproc, Cloud Functions, Pub/Sub, Cloud Run). Data typically flows from GCS uploads to compute jobs, with results written to GCS or local `output/` folders.
- **Environment Detection:** Scripts adjust file paths based on local or cloud execution.

## Developer Workflow
- **Setup:** Review the assignment's `README.md` for setup and execution. Use `uv` for package management (`pyproject.toml` for dependencies).
- **Execution:**
  - For Spark/Dataproc: Upload scripts/data to GCS, submit jobs via GCP Console.
  - For Cloud Functions/Run: Deploy via GCP UI, upload code/requirements, trigger with GCS events.
  - For Kafka/Spark Streaming: Run producer/consumer scripts.
- **Testing & Output:** Outputs go to `output/` or GCS. Some scripts print to stdout; others write CSVs.

## Conventions & Tips
- **Region:** Use `us-east1` for GCP resources unless noted.
- **Cleanup:** Delete GCP resources after use to avoid costs.
- **No Monorepo Build:** Each assignment is managed independently.

---
For new agents:
- Always read the relevant assignment's `README.md` before making changes or running code.
- If a workflow is unclear, check for environment-specific logic in the main script(s).
- Terminal starts in the repo root; paths are relative.
