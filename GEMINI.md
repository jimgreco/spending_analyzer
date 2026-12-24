# Spending Dashboard — Gemini Guide

## Deployment (EC2 + Docker)
Migrated from Elastic Beanstalk to a consolidated EC2 instance (`18.219.163.101`).

### Infrastructure Details
- **Runtime**: Python 3.11-alpine Docker container.
- **Database**: Local Dockerized PostgreSQL (shared with Macros app).
- **CI/CD**: GitHub Actions auto-deploy on push to `main`.

### Auto-Deployment Workflow
Each push to `main` runs CI, then the pinned shared `jimgreco/release-tools`
server-release workflow: it pushes an exact-commit ARM64 image to GHCR and replaces
only the `spending` service on the host. See `docs/deploy.md`.

## Key Patches
- **Schema Initialization**: the server no longer creates or repairs tables on start; startup only checks the schema contract. `webapp/migrate.py` (with `MIGRATION_DATABASE_URL`) prepares the schema as a separate step.
- **Internal Networking**: Database URL is `postgresql://admin:${DB_PASSWORD}@db:5432/spending`.

## Environment Variables (Production)
Managed in `~/deploy/.env` on the EC2 instance:
- `SPENDING_ANTHROPIC_API_KEY` (optional `SPENDING_ANTHROPIC_MODEL`)
- `SPENDING_GOOGLE_CLIENT_ID / SECRET`
- `SPENDING_SECRET_KEY`
- `DB_PASSWORD`
- `INTERNAL_SYNC_SECRET`

## Performance Tuning
The database is performance-tuned for the `t4g.small` instance (2GB RAM). Ensure `postgresql.conf` in the `/deploy` folder is used.
