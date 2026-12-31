# NetVision — Architecture Diagrams

## Client-facing overview

![Network Quality Visibility solution architecture](architecture-diagram.svg)

*(`architecture-diagram.svg` — a single self-contained image suitable for slides and documents)*

*(`architecture-onepager.pptx` — two editable PowerPoint slides: the architecture diagram and the architecture described in words)*

## Technical diagrams

Rendered automatically by GitHub (Mermaid). See the [README](../README.md) for the
CI/CD workflow and local commands.

## 1. End-to-end data flow

```mermaid
flowchart TB
    subgraph SRC["Simulated source systems (dataset.pdf)"]
        direction LR
        S1["1. Network telemetry<br/>SNMP / ICMP probes / gNMI"]
        S2["2. App flow analytics<br/>NetFlow / sFlow / IPFIX / DPI"]
        S3["3. School directory &amp;<br/>geospatial metadata"]
        S4["4. ISP &amp; infrastructure<br/>inventory"]
        S5["5. Incident &amp; alerting logs<br/>ITSM / ServiceNow"]
    end

    GEN["<b>NetVision Live Data Generator</b><br/>Job - cron */5 SGT - notebook task<br/>emits idempotent files, 07:00-18:00 SGT only"]

    VOL[("<b>UC Volume</b><br/>workspace.network_quality.telemetry_stream<br/>telemetry/ - app_traffic/ - incidents/<br/>schools/ - isp_inventory/")]

    subgraph PIPE["<b>NetVision Streaming Ingestion</b> - Lakeflow SDP (serverless, Photon)<br/>refreshed by NetVision Pipeline Refresh job - cron */5 SGT"]
        direction LR
        B["<b>BRONZE</b><br/>Auto Loader<br/>streaming tables"]
        SIL["<b>SILVER</b><br/>typed tables +<br/>@dp expectations"]
        G["<b>GOLD</b><br/>materialized views"]
        B --> SIL --> G
    end

    subgraph GOLD["Unity Catalog - workspace.network_quality"]
        T1[("school_status<br/>latest health + severity")]
        T2[("hourly_telemetry<br/>school x hour averages")]
        T3[("app_usage_hourly<br/>school x hour x app Mbps")]
        T4[("telemetry / app_traffic /<br/>incidents / schools / isp_inventory")]
        T5[("incident_actions<br/>Ack / Escalate write-back")]
    end

    WH["SQL Warehouse<br/>(Serverless Starter Warehouse)"]
    APP["<b>netvision-dashboard</b> - Databricks App<br/>Flask + databricks-sdk<br/>GET /api/dashboard (20 s cache)<br/>POST /api/incident"]
    UI["<b>Browser dashboard</b><br/>polls every 30 s while Live<br/>KPI cards - SG map - correlation chart<br/>heatmap - incident table - inspector drawer"]

    SRC --> GEN
    GEN --> VOL
    VOL --> B
    G --> T1 & T2 & T3
    SIL --> T4
    APP --> WH
    WH --> T1 & T2 & T3 & T4 & T5
    APP -->|JSON payload| UI
    UI -->|Acknowledge / Escalate| APP
    APP -->|INSERT action| T5
```

## 2. CI/CD pipeline

```mermaid
flowchart LR
    DEV["Developer<br/>local machine"] -->|"git push feature branch"| GH["GitHub repo<br/>janewangncs/network-quality-vision"]

    GH -->|"pull request"| VAL["<b>validate</b> workflow<br/>bundle validate --target dev + prod"]
    VAL -->|red check| GH

    GH -->|"merge / push to main"| DEP["<b>deploy</b> workflow<br/>validate then deploy --target prod<br/>serialized (concurrency: prod-deploy)"]

    subgraph WS["Databricks workspace - prod target"]
        PL["NetVision Streaming Ingestion<br/>SDP pipeline"]
        J1["NetVision Live Data Generator<br/>job */5 SGT"]
        J2["NetVision Pipeline Refresh<br/>job */5 SGT"]
        AP["netvision-dashboard<br/>app"]
    end

    DEP --> PL & J1 & J2 & AP

    DEV -->|"bundle deploy --target dev"| DEVWS["Databricks dev target<br/>[dev] -prefixed personal resources<br/>safe to destroy"]
```

## 3. Deployment targets

```mermaid
flowchart TB
    subgraph DEV["dev target - mode: development (default)"]
        D1["Jobs / pipeline names prefixed<br/>[dev user] - schedules PAUSED"]
        D2["App name<br/>netvision-dashboard-&lt;developer&gt;"]
        D3["Deploy / destroy freely<br/>bundle deploy / destroy --target dev"]
    end

    subgraph PROD["prod target - mode: production (CI only)"]
        P1["Stable names<br/>NetVision ... - schedules UNPAUSED"]
        P2["App name<br/>netvision-dashboard"]
        P3["Deployed by GitHub Actions<br/>on push to main"]
    end

    DEV -->|"merge + CI deploy"| PROD
```

## 4. Severity model

```mermaid
flowchart LR
    L["Latest telemetry tick<br/>per school"] --> C{"loss_pct >= 1.5%<br/>OR latency >= 55 ms?"}
    C -->|yes| CRIT["<b>Critical</b><br/>red pin - radar pulse"]
    C -->|no| D{"loss_pct >= 0.2%<br/>OR latency >= 25 ms?"}
    D -->|yes| DEG["<b>Degraded</b><br/>amber pin"]
    D -->|no| OK["<b>Healthy</b><br/>emerald pin"]
```
