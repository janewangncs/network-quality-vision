# MOE NetVision — Streaming Network Quality Dashboard

End-to-end streaming school-network quality & application-usage correlation
dashboard for MOE Singapore, built entirely on Databricks:

- **Simulated sources** — network telemetry (SNMP/ICMP/gNMI), app flow analytics
  (NetFlow/IPFIX/DPI), school directory & geospatial metadata, ISP inventory,
  and incident/alerting logs (ITSM).
- **Ingestion** — Lakeflow Spark Declarative Pipeline (SDP) with Auto Loader
  streaming tables, medallion bronze → silver (with expectations) → gold MVs.
- **Serving** — Databricks App (Flask + Chart.js) rendering the live dashboard.

Everything is defined as one **Declarative Automation Bundle (DAB)** and
deployed through **GitHub Actions CI/CD**.

## Repository layout

```
├── databricks.yml                 # Bundle config: variables + dev/prod targets
├── resources/
│   ├── netvision_ingestion.pipeline.yml    # SDP medallion pipeline
│   ├── netvision_live_generator.job.yml     # */5 SGT source-simulator job
│   ├── netvision_pipeline_refresh.job.yml   # */5 SGT pipeline refresh job
│   └── netvision_dashboard.app.yml           # Dashboard app (per-dev namespaced)
├── src/
│   ├── pipelines/netvision_ingestion/transformations/{bronze,silver,gold}/
│   ├── notebooks/netvision_live_generator.py # source-format notebook
│   └── app/                                 # Flask app + templates + app.yaml
├── .github/workflows/
│   ├── validate.yml               # PRs: bundle validate (dev + prod)
│   └── deploy.yml                 # push to main: validate + deploy prod
└── README.md
```

## Environments (targets)

| Target | Mode | Purpose | Resource names |
| --- | --- | --- | --- |
| `dev` (default) | development | Personal iteration | Suffixed ` [dev]` / per-developer app name |
| `prod` | production | Live system | Stable names (`NetVision ...`, `netvision-dashboard`) |

Both targets currently share the `workspace.network_quality` catalog/schema and
SQL warehouse; override via variables when moving to real multi-env setups:

```bash
databricks bundle deploy --target dev --var catalog=dev_catalog --var schema=dev_network_quality
```

## CI/CD pipeline

1. **Pull request → `validate` workflow**: `databricks bundle validate` for
   both targets. A red check blocks merge.
2. **Push to `main` → `deploy` workflow**: validates, then
   `databricks bundle deploy --target prod`. Deploys are serialized
   (`concurrency: prod-deploy`) so rapid pushes don't race.
3. **Local development**: deploy the `dev` target from your workstation —
   it gets its own suffixed resources and can be safely destroyed
   (`databricks bundle destroy --target dev`).

### Required GitHub repository secrets

| Secret | Value |
| --- | --- |
| `DATABRICKS_HOST` | Workspace URL, e.g. `https://dbc-....cloud.databricks.com` |
| `DATABRICKS_TOKEN` | PAT or service-principal token with rights to create/update jobs, pipelines, apps, and UC objects |

Add them under **Settings → Secrets and variables → Actions**.

## Local commands

```bash
# Validate only (no changes)
databricks bundle validate --target dev

# Deploy your personal dev environment
databricks bundle deploy --target dev

# List deployed resources
databricks bundle summary --target dev

# Tear down your dev environment
databricks bundle destroy --target dev

# Production (normally done by CI, not by hand)
databricks bundle validate --target prod
databricks bundle deploy  --target prod
```

## How the live system works

1. `NetVision Live Data Generator` (job, every 5 min) writes idempotent
   telemetry/app-traffic/incident files into UC volume
   `workspace.network_quality.telemetry_stream` during 07:00–18:00 SGT.
2. `NetVision Pipeline Refresh` (job, every 5 min) triggers an incremental
   SDP update: new volume files flow bronze → silver → gold.
3. `netvision-dashboard` (app) serves the dashboard; the browser polls
   `/api/dashboard` every 30 s. Acknowledge/Escalate actions write back to the
   `incident_actions` table.

See [docs/architecture.md](docs/architecture.md) for rendered architecture diagrams
(end-to-end data flow, CI/CD pipeline, deployment targets, severity model).

## Notes

- Timestamps in the demo data are SGT (UTC+8) wall-clock school hours.
- The generator is idempotent (skips existing files), so schedule overlaps
  never duplicate data.
- App names are workspace-global; the dev target namespaces the app per
  developer via `${workspace.current_user.domain_friendly_name}`.
