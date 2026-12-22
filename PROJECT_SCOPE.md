# Autonomous DataOps Engineer — Project Scope & Architecture

## 1. Overview & Objective

**Autonomous DataOps Engineer** is a single, self-contained Spring Boot application that owns both:

1. **A deterministic retail data pipeline** (ingestion, raw landing, transformation, validation, and curated storage), and
2. **An autonomous AI DataOps agent** that monitors pipeline health and data quality, investigates incidents, plans and executes **safe** remediations, verifies the outcome, and maintains a persistent incident history.

### Core Engineering Principles
- **Single modular Spring Boot monolith**: No unnecessary microservices.
- **No external orchestration/streaming bloat**: No Kafka, Spark, or Airflow—use Spring Boot's in-process scheduling, async/task execution, application events, and transactional PostgreSQL persistence.
- **Strict separation of concerns**:
  - The **pipeline** is deterministic and works/tests cleanly without any LLM.
  - The **incident** module acts as the persistent contract and audit trail between the pipeline and the agent.
  - The **agent** reasons via typed tools and acts only through a deterministic, guardrail-enforced remediation layer.

---

## 2. Technology Stack

| Layer | Technology | Status |
|---|---|---|
| Language | Java 25 LTS | Configured (`<java.version>25</java.version>`) |
| Framework | Spring Boot `4.2.0` (Web MVC, Actuator) | Configured in `pom.xml` |
| Build Tool | Apache Maven | Configured (`pom.xml`), Gradle files removed |
| Database & Migrations | PostgreSQL (Docker Compose) + Spring JDBC + Flyway `12.11.0` | Configured & migrated (`V1`, `V2`, `V3`, `V4`, `V5`) |
| Excel Ingestion | Apache POI `6.0.0` (`poi-ooxml` SAX/event API) | Implemented in Phase 1 (`StreamingXlsxReader`) |
| AI Agent Framework | Spring AI `2.1.1` (`spring-ai-starter-model-google-genai`, `@Tool`, `ChatClient`) + Mock mode | Implemented in Phase 4 |

---

## 3. Dataset: `data/raw/online_retail_II.xlsx`

The project uses the **Online Retail II** dataset located at `data/raw/online_retail_II.xlsx` (~45.6 MB).

### Observed Workbook Structure
- **Sheets**:
  - `Year 2009-2010`
  - `Year 2010-2011`
- **Columns**:
  - `Invoice`
  - `StockCode`
  - `Description`
  - `Quantity`
  - `InvoiceDate` *(stored as Excel numeric serial timestamps)*
  - `Price`
  - `Customer ID`
  - `Country`

### Why This Dataset Fits Autonomous DataOps
Even though the user initially discussed retail transactions (e.g., LVMH-style retail data), `online_retail_II.xlsx` is a real-world retail transactions dataset with realistic data quality quirks that naturally exercise detection, investigation, and remediation:
- Excel numeric date serialization and multi-sheet ingestion (`~45.6 MB` requires streaming reads rather than loading the entire DOM into memory).
- Missing `Customer ID` and `Description` values.
- Cancelled/return invoices (e.g., `Invoice` prefixed with `C` and negative `Quantity`).
- Non-positive prices or quantities, non-merchandise stock codes (postage, bank charges, manual adjustments), whitespace/casing inconsistencies, and potential duplicate rows.
- Synthetic/simulated operational faults (e.g., partial sheet loads, malformed values, sudden null-rate spikes, or schema mismatches) can also be introduced cleanly for testing agent investigation and recovery.

---

## 4. End-to-End Scope & How It Works

### 1. Ingest
- Read `data/raw/online_retail_II.xlsx` in tracked batches (`PipelineRun`), sheet by sheet or chunked into configurable batch sizes to simulate incremental arrivals.
- Record run metadata: run ID, source file/sheet, start/end timestamps, row counts, and status.

### 2. Store Raw Data
- Persist every ingested row in an immutable raw landing table with:
  - `run_id`, `sheet_name`, `source_row_number`, `ingested_at`
  - Raw string/unparsed column values so original data is never lost and failed batches can be inspected or replayed.

### 3. Transform & Validate
- Parse Excel serial dates into proper timestamps, trim/normalize strings, convert quantities/prices, and separate normal sales from cancellations/returns.
- Validate records against deterministic business and schema rules before promoting them to the curated retail transactions table.

### 4. Detect Data Quality Issues & Pipeline Failures
- Deterministic detectors monitor both **record-level** and **batch-level** health:
  - Missing required fields, unparseable numbers/dates, invalid price/quantity combinations.
  - Batch-level anomalies (e.g., spike in null `Customer ID` rate, unexpected drop in row count, high rejection percentage, duplicate invoice+stock lines).
  - Execution/runtime failures during ingestion or transformation.
- When thresholds or failure rules trigger, the pipeline emits an event / opens a structured incident.

### 5. Maintain Persistent Incident History
- Store every incident and its full lifecycle in PostgreSQL:
  - `Incident`: ID, type, severity, status (`OPEN`, `INVESTIGATING`, `PLANNED`, `REMEDIATING`, `VERIFYING`, `RESOLVED`, `ESCALATED`), affected `run_id`, summary, root cause, resolution notes.
  - `IncidentEvent`: append-only timeline recording detection, agent tool calls/findings, proposed plans, remediation actions executed, and verification results.

### 6. Autonomous AI Agent Investigation
- Using **Spring AI**, the agent picks up open incidents and investigates autonomously via bounded, **read-only tools**:
  - Inspect pipeline run metadata and error details.
  - Query sample raw vs. failed/curated rows for the affected batch.
  - Compare batch statistics against historical baseline runs.
  - Search past resolved incidents for recurring patterns.
- Produces a structured root-cause hypothesis stored on the incident timeline.

### 7. Plan & Execute Safe Remediation
- **Typed planning**: The agent produces a structured remediation plan constrained to an explicit set of supported action types (never arbitrary SQL or shell commands).
- **Guardrails & policy engine**: Before execution, deterministic Java code enforces:
  - Action allowlist (e.g., `QUARANTINE_INVALID_ROWS`, `DEDUPLICATE_BATCH`, `NORMALIZE_FIELDS`, `REPLAY_BATCH`, `MARK_CANCELLATION_TYPE`, `ESCALATE_TO_HUMAN`).
  - Blast-radius limits (e.g., max percentage/count of rows affected without human approval).
  - Idempotency checks and audit logging for every mutation.
  - Optional approval mode (auto-execute safe low-risk actions; require API confirmation for high-impact actions).

### 8. Verify Remediation Outcome
- After executing a remediation, the verification component re-runs the relevant validation checks and batch health metrics.
- Only if verification passes does the incident transition to `RESOLVED`.
- If verification fails or anomalies persist, the incident transitions to `ESCALATED` (or retries within a strict bound) with full diagnostic evidence preserved.

---

## 5. Modular Package Architecture

All code lives inside `com.rani.ai_agent` with clear module boundaries:

```text
com.rani.ai_agent
├── AiAgentApplication.java
├── config/                     # Scheduling, TaskExecutor, CSV/Excel & Jackson config, Actuator, later Spring AI
├── pipeline/                   # Deterministic data pipeline (independent of LLM)
│   ├── ingestion/              # Streaming .xlsx reader & batch loader
│   ├── raw/                    # Raw landing entities & repositories
│   ├── transform/              # Parsing, normalization, enrichment, deduplication
│   ├── validation/             # Quality rules, anomaly detection, failure classification
│   ├── curated/                # Validated retail transaction domain model & storage
│   └── run/                    # PipelineRun tracking & metrics
├── incident/                   # Persistent incident state machine & audit history
│   ├── model/                  # Incident, IncidentStatus, Severity, IncidentEvent
│   ├── repository/             # Persistence repositories
│   └── service/                # Lifecycle transitions & history queries
├── agent/                      # Autonomous DataOps AI agent
│   ├── investigation/          # Root-cause analysis orchestration
│   ├── planning/               # Structured, typed remediation plan generation
│   ├── remediation/            # Deterministic guardrail-checked action executor
│   ├── verification/           # Post-remediation re-validation checks
│   └── tools/                  # Spring AI @Tool adapters for inspection & safe actions
└── api/                        # REST endpoints (trigger runs, inspect data quality, manage incidents/aokay pprovals)
```

---

## 6. Current Progress: What's Done & Working vs. What's Left

### Done & Working (Verified Live Against PostgreSQL 17 + `mvn clean verify`)
- **Build & Infrastructure**: Java 25 LTS, Spring Boot `4.2.0`, Maven (`pom.xml`), Docker Compose PostgreSQL (`postgres:17-alpine`), Flyway migrations `V1`–`V4`, Spring AI `2.1.1` (`google-genai` + offline `mock` mode), and full unit/integration test suite passing (`0` failures, `0` skipped).
- **Phase 1 — Streaming Raw Ingestion**:
  - `StreamingXlsxReader` (Apache POI `6.0.0` SAX/event API), `IngestionService`, `pipeline_run` & `raw_retail_record`, and `/api/ingestion/runs`.
  - Verified live on `data/raw/online_retail_II.xlsx`: **`1,067,371` rows** ingested in ~28s (`525,461` in `Year 2009-2010`, `541,910` in `Year 2010-2011`, `0` malformed).
- **Phase 2 — Transformation, Validation & Quality Detection**:
  - `RetailRecordTransformer`, `RecordValidator`, `BatchQualityDetector`, keyset-paginated `TransformationService`, and `/api/transformation/runs` (`/quality-checks`, `/quarantined`, `/curated`).
  - Verified live on the full `1,067,371`-row dataset in ~31s: **`1,061,188` curated**, **`6,183` quarantined**, `19,493` cancellations, `236,887` missing `customer_id`, `12` missing `description`, all 5 batch quality checks `PASS`.
- **Phase 3 — Persistent Incident Management & History**:
  - `IncidentStatus` lifecycle state machine, `IncidentService`, `PipelineIncidentListener` (reacting to `IngestionRunCompletedEvent` and `TransformationRunCompletedEvent`), `incident` & `incident_event` tables, and `/api/incidents`.
  - Verified live via REST: manual incident creation (`DETECTED` → `OPEN`), lifecycle transition (`OPEN` → `INVESTIGATING`), and persistent timeline retrieval; automatic pipeline failure/quality-anomaly detection verified in integration tests.
- **Phase 4 — Autonomous AI DataOps Agent (Spring AI + Google Gemini)**:
  - `V4__init_agent_remediation.sql` (`agent_investigation`, `remediation_plan`, `remediation_execution`).
  - `V5__init_deduplication_preview_and_audit.sql` (`remediation_dedup_preview`, `deduplicated_audit`, and preview approval binding columns on `remediation_plan`).
  - Resilient `GeminiAgentLlmClient` (timeouts, retries, `BeanOutputConverter` validation, deterministic `MOCK` mode without API key, verified live with Gemini).
  - Bounded read-only `@Tool` suite (`DataOpsInvestigationTools`), `InvestigationService` separating observed facts from model hypotheses, `RemediationPlanningService` + `RemediationPlanValidator`, human approval integration via existing `POST /api/incidents/{id}/transition`, deterministic guardrail-enforced `RemediationExecutorService`, independent `VerificationService`, `DataOpsAgentOrchestrator`, and `/api/agent` endpoints.
- **Production-Safe Cross-Sheet Deduplication Remediation**:
  - Replaced naive 6-column grouping with the full 9-attribute business key (`invoice, stock_code, COALESCE(description, ''), quantity, invoice_timestamp, unit_price, COALESCE(customer_id, ''), country, transaction_type`) under explicit `CROSS_SHEET_OVERLAP` scope (`DeduplicationService`).
  - Live profiling reproduced on the `1,061,188`-row curated batch (`transformation_run_id = 3d1197ba-8080-4452-bcbf-30416b7b0386`): naive 6-column count was `34,149` (`34,147` under 9 columns, with `2` rows differing in description), `11,802` same-sheet repetitions (`11,482` single-sheet + `320` canonical-sheet inside cross-sheet groups), and **`22,345` true `CROSS_SHEET_OVERLAP` deletions** (`168,930` quantity impact, `377488.4500` revenue impact).
  - Persists dry-run previews (`remediation_dedup_preview` with version, SHA-256 `eligible_fingerprint`, retained/deleted IDs, quantity & `line_total` impact, affected sheets, and sample pairs) via `/api/agent/plans/{planId}/preview` and `/preview/refresh`.
  - Binds `POST /api/incidents/{id}/transition` approvals to exact `previewId`/`previewVersion`/`eligibleFingerprint`, acquires `FOR UPDATE` row locks during execution, writes full deleted row snapshots to `deduplicated_audit` (`/api/agent/plans/{planId}/audits`) while leaving `raw_retail_record` immutable, and independently verifies post-dedup invariants (zero cross-sheet duplicates, preserved same-sheet repeats, matching row/quantity/revenue deltas, unchanged raw count) in `VerificationService`.

### What's Left (Future Enhancements / Optional Hardening)
- Optional live execution/verification run of the `22,345`-row `CROSS_SHEET_OVERLAP` remediation against the local PostgreSQL batch (after human approval).
- Optional scheduled auto-triage polling (`@Scheduled`) and batch simulation runner over `online_retail_II.xlsx` chunks.

---

## 7. Phased Roadmap

- **Phase 0 — Project Setup (Completed)**
  - Migrated build from Gradle to Maven (`pom.xml`), cleaned up Gradle wrapper/build files, verified Java 25 build (`mvn clean verify`), and placed `data/raw/online_retail_II.xlsx`.
- **Phase 1 — Foundation, Persistence & Raw Ingestion (Completed)**
  - Created modular package structure (`config`, `pipeline.*`, `incident.*`, `agent`, `api`).
  - Added PostgreSQL Docker Compose (`docker-compose.yml`, `.env.example`), Spring JDBC, Flyway (`V1__init_raw_ingestion.sql` for `pipeline_run` and `raw_retail_record`), and Apache POI `6.0.0`.
  - Implemented `PipelineRun` / `RawRetailRecord` models and JDBC batch repositories, `StreamingXlsxReader` (SAX/event API streaming `Year 2009-2010` and `Year 2010-2011`), `IngestionService`, and `/api/ingestion/runs` REST endpoints.
  - Verified with unit & integration tests (`mvn verify`) plus a full 1,067,371-row streaming smoke check against `data/raw/online_retail_II.xlsx`.
- **Phase 2 — Transformation, Validation & Quality Detection (Completed)**
  - Added Flyway migration `V2__init_curated_and_quality.sql` (`transformation_run`, `curated_retail_transaction`, `quarantined_retail_record`, `quality_check_result`).
  - Implemented `RetailRecordTransformer` (date/decimal parsing, normalization, `SALE`/`CANCELLATION`/`NON_MERCHANDISE` classification), `RecordValidator`, `BatchQualityDetector` (`QUARANTINE_RATE`, `MISSING_CUSTOMER_ID_RATE`, `MISSING_DESCRIPTION_RATE`, `CANCELLATION_RATE`, `NON_EMPTY_CURATED_OUTPUT`), and keyset-paginated `TransformationService`.
  - Added `/api/transformation/runs` REST endpoints (`POST`, `GET`, `/quality-checks`, `/quarantined`, `/curated`) and verified with unit and integration tests (`mvn clean verify`).
- **Phase 3 — Incident Management & REST API (Completed)**
  - Added Flyway migration `V3__init_incidents.sql` (`incident`, `incident_event` append-only audit timeline).
  - Implemented `Incident`, `IncidentEvent`, `IncidentStatus` lifecycle state machine (`OPEN` → `INVESTIGATING` → `PLANNED` → `REMEDIATING` → `VERIFYING` → `RESOLVED` / `ESCALATED`), `IncidentService`, and `PipelineIncidentListener` reacting to `IngestionRunCompletedEvent` and `TransformationRunCompletedEvent`.
  - Added `/api/incidents` REST endpoints (`GET` filter/detail/timeline, `POST` create, `/transition`, `/events`) and verified with unit and integration tests (`mvn clean verify`).
- **Phase 4 — Autonomous AI Agent (Spring AI + Google Gemini) (Completed)**
  - Integrated Spring AI `2.1.1` (`spring-ai-starter-model-google-genai`) with `MOCK` offline mode, bounded `@Tool` investigation tools, structured root-cause analysis, typed remediation planning, existing human approval workflow (`POST /api/incidents/{id}/transition`), deterministic guardrail-enforced execution, independent verification, and `/api/agent` endpoints.
  - Added production-safe `CROSS_SHEET_OVERLAP` deduplication (`V5`) with 9-attribute business key, persisted dry-run previews, preview-bound human approval & stale-state rejection, `FOR UPDATE` transactional execution, `deduplicated_audit` row snapshots, and independent verification across all 52 automated tests (`mvn clean verify`).

---

## 8. Architectural Decisions

1. **PostgreSQL Setup *(Decided)***: Docker Compose (`postgres:17-alpine`) with environment-variable credentials for local development, paired with H2 in `MODE=PostgreSQL` for fast local/CI tests.
2. **Spring AI Provider *(Decided)***: Google Gemini via `spring-ai-starter-model-google-genai` (`2.1.1`), paired with a deterministic offline `MOCK` mode for tests and local runs without an API key.
3. **Autonomy Policy *(Decided)***: Human approval required before remediation execution via the existing `POST /api/incidents/{id}/transition` (`PLANNED` → `REMEDIATING` approves; `PLANNED` → `ESCALATED` rejects).
4. **Batch Simulation Strategy *(Open)***: How to split `online_retail_II.xlsx` (e.g., by sheet, invoice date window, or N-row chunks) to simulate recurring pipeline runs and inject controllable data quality incidents.
