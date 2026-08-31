# FinAI Bank — Real-Time UPI Fraud Detection Platform

> Production-grade fintech infrastructure: event-driven microservices, XGBoost fraud scoring with SHAP explainability, KYC compliance, and full RBI audit trail — built to interview-ready standards.

---

## What This Is

FinAI Bank simulates the backend of a modern UPI payment processor. Every rupee transfer flows through a Kafka event bus, gets fraud-scored in real time by an XGBoost model, and lands in an immutable Postgres audit log — with explainability data attached to every alert so a compliance officer (or a regulator) can understand *why* a transaction was flagged.

Three services. One Kafka bus. One Postgres database. Everything containerized.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        FinAI Bank                               │
│                                                                 │
│  POST /transactions                                             │
│        │                                                        │
│        ▼                                                        │
│  ┌─────────────────┐    upi.transactions.raw    ┌────────────┐ │
│  │  Payment Engine │ ─────────────────────────► │   Kafka    │ │
│  │   (FastAPI)     │ ◄───────────────────────── │   Broker   │ │
│  │  port 8001      │    upi.transactions.processed│          │ │
│  └────────┬────────┘                            └─────┬──────┘ │
│           │                                           │        │
│           ▼                                           ▼        │
│  ┌────────────────┐                         ┌────────────────┐ │
│  │   PostgreSQL   │ ◄───────────────────────│ Crime Engine   │ │
│  │                │                         │ (XGBoost+SHAP) │ │
│  │  transactions  │                         │  port 8002     │ │
│  │  alerts        │ ◄───────────────────────│                │ │
│  │  audit_log     │        writes alerts    └────────────────┘ │
│  └────────┬───────┘                                            │
│           │                                                     │
│           ▼                                                     │
│  ┌────────────────┐                                            │
│  │  KYC Service   │  VPA profiles, RBI STR reports             │
│  │   port 8003    │                                            │
│  └────────────────┘                                            │
└─────────────────────────────────────────────────────────────────┘
```

---

## Services

### Payment Engine (`services/payment-engine`)
Accepts UPI transactions via REST, enforces a state machine, and publishes events to Kafka.

- **State machine**: `INITIATED → PENDING → COMPLETED | FAILED | REVERSED`
- **Idempotency**: `ON CONFLICT (txn_ref_id) DO NOTHING` — safe to retry
- **Concurrency**: `SELECT FOR UPDATE` row locking prevents race conditions on state transitions
- **Kafka publish**: DB write happens *before* Kafka publish — no phantom events
- **RBI ceiling**: Pydantic validator rejects any transaction > ₹2,00,000

**Key endpoints:**
```
POST /api/v1/transactions/          Submit a new UPI transaction
GET  /api/v1/transactions/{ref_id}  Fetch transaction + full state history
PATCH /api/v1/transactions/{ref_id} Trigger state transition
GET  /health                        Liveness + consumer status
```

### Crime Engine (`services/crime-engine`)
Consumes Kafka events, scores transactions for fraud, and stores alerts with SHAP explanations.

- **Model**: XGBoost (`binary:logistic`, `hist` tree method) trained on 12 engineered features
- **Features**: `amount_log`, `is_round_amount`, `is_high_value`, `same_bank`, bank suffix encoding (10 UPI handles), time signals (`hour_of_day`, `is_odd_hour`, `is_weekend`)
- **Explainability**: SHAP `TreeExplainer` — exact Shapley values, top-3 contributors stored per alert
- **Drift detection**: PSI (Population Stability Index) over a 500-transaction rolling window; threshold 0.20
- **Alert tiers**: `HIGH_RISK` (score ≥ 0.65), `MEDIUM_RISK` (score ≥ 0.40)

**Key endpoints:**
```
GET /health     Model loaded status + drift window size
GET /drift      Current PSI scores per feature
GET /alerts     Paginated alert history
```

### KYC Service (`services/kyc-service`)
VPA risk profiling and RBI Suspicious Transaction Report generation.

- **VPA profiles**: aggregate transaction volume, alert counts, counterparty diversity, risk tier
- **RBI STR reports**: every flagged transaction includes `explainability` block with top SHAP factors — satisfies RBI's explainable AI mandate
- **Daily aggregates**: per-VPA daily totals with `rbi_daily_flag` when volume exceeds ₹1,00,000
- **90-day audit retention**: hard-coded in report query params (max `days=90`)

**Key endpoints:**
```
GET /profiles/{vpa}             Full VPA risk profile
GET /profiles/{vpa}/aggregates  Daily transaction aggregates
GET /high-risk-vpas             Ranked list of flagged VPAs
GET /reports/rbi-exception      RBI STR-ready exception report
```

---

## Engineering Decisions

**D-01 — DB write before Kafka publish**
If Kafka publish fails after a successful DB write, the consumer simply won't process it. The transaction is still recorded. Reversing the order (Kafka first, then DB) risks publishing an event for a transaction that never persisted — a phantom event that downstream services can't resolve.

**D-02 — Manual offset commit with `enable.auto.commit=False`**
The crime engine commits its Kafka offset only after a successful Postgres write. If scoring or DB insertion fails, the message stays uncommitted and will be redelivered. Auto-commit would silently lose the event.

**D-03 — `SELECT FOR UPDATE` on state transitions**
Two concurrent PATCH requests for the same transaction would both read `PENDING` and both try to write `COMPLETED`. The row lock serializes them — the second request sees the already-updated state and returns a 409.

**D-04 — Fetch full transaction from DB inside crime-engine consumer**
The Kafka `STATE_CHANGED` event only carries `txn_ref_id` and state names — not amount, VPAs, or timestamp. The consumer fetches the full record from Postgres before feature extraction. This keeps events small and avoids denormalizing business data into the event bus.

**D-05 — Realistic synthetic training data**
The XGBoost model is trained at service startup on synthetic data with feature ranges that match real inference: `amount_log` in `[0, 12.2]` (log₁p of ₹0–₹2L), `hour_of_day` in `[0, 23]`, VPA lengths in `[6, 25]`. Training on `[0, 1]` random values produced a model blind to the actual feature space — all real transactions scored identically at 0.0118.

**D-06 — No FK constraint from alerts to transactions across service boundaries**
Crime-engine and payment-engine own separate SQLAlchemy `Base` instances. The FK exists in Postgres (enforced at DB level via `init.sql`), but not in the ORM. This keeps service schemas decoupled — crime-engine can't accidentally cascade-delete transactions.

---

## Tech Stack

| Layer | Technology |
|---|---|
| API framework | FastAPI 0.111 + Uvicorn |
| Data validation | Pydantic v2 |
| Database | PostgreSQL 15 + SQLAlchemy 2.0 (async) + asyncpg |
| Message bus | Apache Kafka (Confluent) |
| ML scoring | XGBoost 2.0.3 |
| Explainability | SHAP 0.45 TreeExplainer |
| Drift detection | PSI (custom, rolling 500-window) |
| Observability | Prometheus metrics via prometheus-fastapi-instrumentator |
| Containerization | Docker + Docker Compose |
| CI/CD | GitHub Actions (pytest, ruff, docker build smoke) |
| Testing | pytest + pytest-asyncio + pytest-cov (≥70% gate) |
| Linting | Ruff |

---

## By The Numbers

| Metric | Value |
|---|---|
| Kafka topics | 6 (raw, processed, alerts, KYC events, DLQ × 2) |
| ML features | 12 engineered signals |
| XGBoost trees | 100 estimators, max depth 4 |
| UPI bank handles encoded | 10 (oksbi, okaxis, okhdfcbank, okicici, ybl, paytm, apl, ibl, upi, axl) |
| Alert tiers | 2 (HIGH_RISK ≥ 0.65, MEDIUM_RISK ≥ 0.40) |
| SHAP contributors stored | Top 3 per alert |
| PSI drift threshold | 0.20 (RBI-aligned) |
| Test coverage gate | 70% |
| RBI audit retention | 90 days |
| Max transaction amount | ₹2,00,000 (Pydantic-enforced) |

---

## Regulatory Compliance

**RBI UPI Circular RT.CO/2023** — ₹2L per-transaction ceiling enforced at ingestion (Pydantic validator), not just at the DB layer.

**RBI Explainable AI Mandate** — Every alert in the STR report includes a structured `explainability` block:
```json
{
  "top_risk_factors": [
    {"feature": "amount_log", "shap_value": 5.58, "direction": "increases_risk"},
    {"feature": "is_odd_hour", "shap_value": 1.21, "direction": "increases_risk"},
    {"feature": "same_bank", "shap_value": -0.43, "direction": "decreases_risk"}
  ],
  "model": "XGBoost binary:logistic",
  "framework": "SHAP TreeExplainer"
}
```

**90-Day Audit Trail** — Every state transition is written to `audit_log` with actor, old state, new state, and timestamp. Immutable — no UPDATE or DELETE on this table.

**Idempotent ingestion** — Duplicate `txn_ref_id` submissions are silently dropped at the DB level. Safe for at-least-once delivery.

---

## Code That Matters

**State machine — the core of payment safety:**
```python
VALID_TRANSITIONS: dict[TxnState, list[TxnState]] = {
    TxnState.INITIATED:  [TxnState.PENDING, TxnState.FAILED],
    TxnState.PENDING:    [TxnState.COMPLETED, TxnState.FAILED, TxnState.REVERSED],
    TxnState.COMPLETED:  [],   # terminal
    TxnState.FAILED:     [],   # terminal
    TxnState.REVERSED:   [],   # terminal
}

def assert_transition(current: TxnState, target: TxnState) -> None:
    if current in TERMINAL_STATES:
        raise TerminalStateError(f"{current} is terminal — no further transitions allowed")
    if target not in VALID_TRANSITIONS[current]:
        raise InvalidTransitionError(f"{current} → {target} is not a valid transition")
```

**SHAP top contributors — what the regulator sees:**
```python
def top_contributors(self, features: np.ndarray, n: int = 3) -> list[dict]:
    shap_values = self.explainer.shap_values(features)[0]
    indices = np.argsort(np.abs(shap_values))[::-1][:n]
    return [
        {
            "feature": FEATURE_NAMES[i],
            "shap_value": round(float(shap_values[i]), 6),
            "direction": "increases_risk" if shap_values[i] > 0 else "decreases_risk",
        }
        for i in indices
    ]
```

---

## Quick Start

```bash
# Clone and boot everything
git clone https://github.com/yourhandle/finai-bank.git
cd finai-bank
docker-compose up -d --build

# Wait ~30s for Kafka to be ready, then verify all services healthy
curl -s http://localhost:8001/health | jq .
curl -s http://localhost:8002/health | jq .
curl -s http://localhost:8003/health | jq .

# Submit a high-value transaction
curl -s -X POST http://localhost:8001/api/v1/transactions/ \
  -H "Content-Type: application/json" \
  -d '{
    "txn_ref_id": "TXN-DEMO-001",
    "payer_vpa": "alice@oksbi",
    "payee_vpa": "merchant@upi",
    "amount": 190000,
    "currency": "INR",
    "description": "Large transfer"
  }' | jq .

# Move it to PENDING (triggers crime engine scoring)
curl -s -X PATCH http://localhost:8001/api/v1/transactions/TXN-DEMO-001 \
  -H "Content-Type: application/json" \
  -d '{"target_state": "PENDING"}' | jq .

# Check the fraud alert (wait ~2s for consumer)
curl -s http://localhost:8002/alerts | jq .

# Pull the RBI exception report
curl -s "http://localhost:8003/reports/rbi-exception?days=1" | jq .

# Run tests
docker-compose run --rm payment-engine pytest --cov=app --cov-report=term-missing
docker-compose run --rm crime-engine pytest --cov=app/scoring --cov-report=term-missing
```

---

## Project Structure

```
finai-bank/
├── services/
│   ├── payment-engine/
│   │   ├── app/
│   │   │   ├── api/transactions.py      # REST endpoints
│   │   │   ├── consumers/kafka.py       # State transition consumer
│   │   │   ├── models/transaction.py    # SQLAlchemy ORM
│   │   │   ├── schemas/transaction.py   # Pydantic models
│   │   │   └── core/transitions.py      # State machine
│   │   └── tests/test_state_machine.py
│   ├── crime-engine/
│   │   ├── app/
│   │   │   ├── scoring/
│   │   │   │   ├── features.py          # 12-feature extractor
│   │   │   │   ├── model.py             # XGBoost train + predict
│   │   │   │   ├── shap_explainer.py    # SHAP top-N contributors
│   │   │   │   └── drift.py             # PSI drift detector
│   │   │   ├── consumers/transaction.py # Kafka → score → alert
│   │   │   └── models/alert.py          # Alert ORM
│   │   └── tests/test_features.py
│   └── kyc-service/
│       └── app/
│           ├── api/profiles.py          # VPA risk profiles
│           └── api/reports.py           # RBI STR reports
├── infra/
│   ├── postgres/init.sql                # Schema + indexes
│   └── kafka/                           # Topic config
├── .github/workflows/ci.yml             # pytest + ruff + docker build
└── docker-compose.yml
```

---

## CI/CD

GitHub Actions runs on every push:

1. **`test-payment-engine`** — pytest with `--cov-fail-under=70`, then `ruff check`
2. **`test-crime-engine`** — pytest on `app/scoring` with `--cov-fail-under=70`, then `ruff check`
3. **`docker-build-smoke`** — `docker-compose build --parallel` to catch image breakage early

All three jobs run in parallel. The build gate ensures a broken Docker image never silently passes CI.

---

*Built with Python 3.11 · FastAPI · Kafka · PostgreSQL · XGBoost · SHAP · Docker · GitHub Actions*