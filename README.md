# Autonomous DataOps Engineer

A single modular **Spring Boot 4.2 (Java 25)** monolith that owns both a deterministic retail data pipeline and an autonomous **Spring AI (Google Gemini)** DataOps agent backed by **PostgreSQL 17** and **Flyway**.

It streams the **Online Retail II** dataset (`data/raw/online_retail_II.xlsx`), validates and promotes curated records while quarantining invalid ones, detects pipeline and quality anomalies as persistent incidents, investigates root causes using bounded read-only `@Tool` methods, generates typed remediation plans and dry-run previews, enforces human approval before execution, and independently verifies post-remediation recovery.

---

## High-Level Architecture

```mermaid
flowchart TB
    subgraph API["REST API Layer (api/)"]
        ING_API["/api/ingestion/runs"]
        TRF_API["/api/transformation/runs"]
        INC_API["/api/incidents/*"]
        AGT_API["/api/agent/*"]
    end

    subgraph PIPELINE["Deterministic Pipeline (pipeline/)"]
        SAX["1. Streaming XLSX Ingest (Apache POI SAX)"]
        VAL["2. Transform & Validate (Curated vs Quarantined)"]
        DET["3. Batch Quality Detector"]
        SAX --> VAL --> DET
    end

    subgraph INCIDENT["Incident Contract (incident/)"]
        FSM["Incident State Machine (OPEN -> PLANNED -> RESOLVED / ESCALATED)"]
        GATE["Human Approval Gate (/transition + Preview Binding)"]
    end

    subgraph AGENT["Autonomous AI Agent (agent/)"]
        INV["4. AI Investigation (Gemini / Mock + @Tool)"]
        PLAN["5. Typed Planning & Dry-Run Preview"]
        EXEC["6. Safe Executor (FOR UPDATE Lock + Guardrails)"]
        VER["7. Independent Verification"]
        INV --> PLAN
        EXEC --> VER
    end

    subgraph DB["PostgreSQL 17 + Flyway (V1-V5) + Spring JDBC"]
        DB_PIPE["pipeline_run, raw_retail_record, transformation_run, curated_retail_transaction, quarantined_retail_record, quality_check_result"]
        DB_INC["incident, incident_event"]
        DB_AGT["agent_investigation, remediation_plan, remediation_dedup_preview, remediation_execution, deduplicated_audit"]
    end

    ING_API --> SAX
    TRF_API --> VAL
    INC_API --> FSM
    INC_API --> GATE
    AGT_API --> INV

    DET -->|"Emits anomaly events"| FSM
    FSM -->|"OPEN incident"| INV
    PLAN -->|"PLANNED"| GATE
    GATE -->|"REMEDIATING (Approved)"| EXEC
    VER -->|"RESOLVED / ESCALATED"| FSM

    PIPELINE --- DB_PIPE
    INCIDENT --- DB_INC
    AGENT --- DB_AGT
```

---

## Tech Stack

| Layer | Technology |
|---|---|
| Language & Runtime | Java 25 LTS |
| Framework | Spring Boot `4.2.0` (Web MVC, JDBC, Actuator) |
| Build Tool | Apache Maven |
| Database & Migrations | PostgreSQL 17 (`postgres:17-alpine`) + Flyway (`V1`–`V5`) |
| Ingestion | Apache POI `6.0.0` (`poi-ooxml` SAX/event streaming API) |
| AI Agent | Spring AI `2.1.1` (`spring-ai-starter-model-google-genai`) + deterministic `mock` mode |
| Tests | JUnit 5, MockMvc, Mockito, H2 (`MODE=PostgreSQL`) |

---

## Package Structure

All application code lives under `com.rani.ai_agent`:

- `config/` — Properties (`AgentProperties`, `IngestionProperties`, `QualityProperties`) and Spring bean setup (`AppConfig`).
- `pipeline/` — Deterministic ingestion, immutable raw storage (`raw_retail_record`), transformation, record validation, batch quality checks (`BatchQualityDetector`), and curated/quarantined persistence.
- `incident/` — Persistent `Incident` lifecycle (`OPEN`, `INVESTIGATING`, `PLANNED`, `REMEDIATING`, `VERIFYING`, `RESOLVED`, `ESCALATED`), append-only `incident_event` timeline, and `PipelineIncidentListener`.
- `agent/` —
  - `investigation/` — `InvestigationService`, `ObservedEvidence`, `@Tool` adapters (`DataOpsInvestigationTools`), and `GeminiAgentLlmClient` / `MockInvestigationAnalyzer`.
  - `planning/` — `RemediationPlanningService`, `RemediationPlanValidator` (blocks SQL/shell/code injection), and allowlisted `RemediationActionType`s.
  - `remediation/` — `ApprovalWorkflowListener`, `RemediationExecutorService`, `DeduplicationService` (9-attribute `CROSS_SHEET_OVERLAP` dry-run previews & `deduplicated_audit` snapshots).
  - `verification/` — `VerificationService` (re-evaluates batch quality checks, duplicate invariants, quantity/revenue deltas, and raw immutability).
- `api/` — REST controllers (`IngestionController`, `TransformationController`, `IncidentController`, `AgentController`).

---

## Database Migrations

Located in [`src/main/resources/db/migration/`](src/main/resources/db/migration):

1. `V1__init_raw_ingestion.sql` — `pipeline_run`, `raw_retail_record`
2. `V2__init_curated_and_quality.sql` — `transformation_run`, `curated_retail_transaction`, `quarantined_retail_record`, `quality_check_result`
3. `V3__init_incidents.sql` — `incident`, `incident_event`
4. `V4__init_agent_remediation.sql` — `agent_investigation`, `remediation_plan`, `remediation_execution`
5. `V5__init_deduplication_preview_and_audit.sql` — `remediation_dedup_preview`, `deduplicated_audit`, and preview approval-binding columns on `remediation_plan`

---

## Getting Started

### 1. Configure Environment & Start PostgreSQL

Copy [`.env.example`](.env.example) to `.env`, set local credentials (and `GEMINI_API_KEY` if running in `gemini` mode), then start PostgreSQL:

```bash
cp .env.example .env
set -a && source .env && set +a
docker compose up -d postgres
```

Environment options in [`.env.example`](.env.example):
- **Offline / Mock Mode** (default): `AGENT_MODE=mock`, `SPRING_AI_CHAT_MODEL=none`
- **Live Google Gemini Mode**: `AGENT_MODE=gemini`, `SPRING_AI_CHAT_MODEL=google-genai`, `GEMINI_API_KEY=<your-key>`, `GEMINI_MODEL=gemini-3.5-flash-lite`

### 2. Run Tests

The full test suite runs against H2 in PostgreSQL compatibility mode with no external API key required:

```bash
mvn clean verify
```

### 3. Run the Application

```bash
set -a && source .env && set +a
mvn spring-boot:run
```

Ensure `data/raw/online_retail_II.xlsx` is present before triggering default ingestion.

---

## Key REST Endpoints

| Group | Method & Path | Purpose |
|---|---|---|
| **Ingestion** | `POST /api/ingestion/runs` | Trigger streaming `.xlsx` ingestion (`async=true` by default) |
| | `GET /api/ingestion/runs`, `/{runId}`, `/{runId}/malformed` | Inspect ingestion runs and malformed rows |
| **Transformation** | `POST /api/transformation/runs?ingestionRunId=<uuid>` | Transform and validate raw records |
| | `GET /api/transformation/runs/{runId}/quality-checks`, `/quarantined`, `/curated` | Inspect quality checks, quarantined rows, and curated data |
| **Incidents** | `GET /api/incidents`, `/{incidentId}`, `/{incidentId}/events` | Inspect incidents and append-only audit timeline |
| | `POST /api/incidents` | Manually open an incident |
| | `POST /api/incidents/{incidentId}/transition` | Transition lifecycle state (human approval/rejection gate) |
| **Agent** | `POST /api/agent/triage-open` | Investigate and plan all `OPEN` incidents |
| | `POST /api/agent/incidents/{incidentId}/investigate` | Run investigation + planning for a specific incident |
| | `GET /api/agent/incidents/{incidentId}` | Inspect incident, investigation, plan, and execution results |
| | `GET /api/agent/plans/{planId}/preview`, `POST .../preview/refresh` | Inspect or refresh persisted `CROSS_SHEET_OVERLAP` dry-run preview |
| | `GET /api/agent/plans/{planId}/audits` | Inspect deleted row snapshots in `deduplicated_audit` |

---

## Safety Guardrails

- **No LLM-generated SQL or shell execution**: All remediation plans use allowlisted Java actions validated by `RemediationPlanValidator`.
- **Immutable raw landing table**: Remediation never mutates `raw_retail_record`.
- **Human-in-the-loop approval & stale-preview defense**: Approvals bind to exact `previewId`, `previewVersion`, and SHA-256 `eligibleFingerprint`; `RemediationExecutorService` locks the plan with `SELECT ... FOR UPDATE`, re-verifies live records before mutating, enforces blast-radius caps (`max-blast-radius-rows`, `max-blast-radius-rate`), records full snapshots in `deduplicated_audit`, and prevents duplicate runs idempotently.
- **Independent verification**: `VerificationService` re-evaluates quality checks and pre/post metrics before marking any incident `RESOLVED` (escalating to `ESCALATED` on any failure).
