# ESG Intelligence Pipeline

**Automated, cloud-native ESG signal extraction from live news — Guardian API → Airflow → S3 → Lambda → LLaMA 3.3 70B → Streamlit.**

![Python](https://img.shields.io/badge/Python-3.10+-3776AB?logo=python&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-2.8-017CEE?logo=apacheairflow&logoColor=white)
![AWS](https://img.shields.io/badge/AWS-S3%20%7C%20Lambda-FF9900?logo=amazonwebservices&logoColor=white)
![LLM](https://img.shields.io/badge/LLaMA%203.3%2070B-Groq-purple)
![Streamlit](https://img.shields.io/badge/Streamlit-Dashboard-FF4B4B?logo=streamlit&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-green)

> Master's thesis artifact (MSc Data Engineering, Constructor University Bremen). Operated continuously for 9 months on free-tier infrastructure at **~$0.02/month**.

---

## Why this exists

Corporate ESG disclosures lag reality by **6–12 months** — an oil spill or governance scandal hits the news within hours, but won't appear in a sustainability report until the next annual cycle. Commercial ESG ratings built on those disclosures inherit the lag, are proprietary, and famously disagree with each other.

The engineering bottleneck: turning a continuous stream of unstructured journalism into **structured, framework-aligned, per-company ESG signals** without analysts reading hundreds of articles per week, and without a data platform budget.

| Property | How |
|---|---|
| **Timely** | News-driven, not report-driven; articles classified < 500 ms after ingestion |
| **Open & reproducible** | Open-weight LLM (LLaMA 3.3 70B), free APIs, no proprietary rating data |
| **Zero-ops scalable** | Event-driven serverless core — no polling, no servers, no capacity planning |

**This is an advisory media-perception signal, not investment advice or an audit-grade ESG rating.** Every score is traceable to dated, linked source articles.

---

## System architecture

````
┌─────────────────┐     ┌──────────────────────┐     ┌─────────────────────────────┐
│  The Guardian    │     │  Apache Airflow DAG   │     │  Amazon S3                   │
│  Open API        │────▶│  (Docker, 2 tasks)    │────▶│  raw/source=guardianapi/     │
│  98 companies    │     │  fetch → filter →     │     │      date=YYYY-MM-DD/        │
│  per run         │     │  validate → upload    │     │  (immutable audit zone)      │
└─────────────────┘     └──────────────────────┘     └──────────┬──────────────────┘
                                                                 │ S3 PutObject event
                                                                 ▼
┌─────────────────┐     ┌──────────────────────┐     ┌─────────────────────────────┐
│  Streamlit       │     │  Groq API             │     │  AWS Lambda                  │
│  dashboard       │◀───▶│  LLaMA 3.3 70B        │◀────│  esg_article_sorting_function│
│  3 modes         │     │  zero-shot scoring    │     │  → esg_companies_sorted/     │
└─────────────────┘     └──────────────────────┘     │      {company}/              │
                                                      └─────────────────────────────┘

````
![Architecture](docs/img/architecture.png)

**Data flow:** Airflow pulls and relevance-filters articles for a 98-company watchlist into a date-partitioned raw zone; every S3 PUT fires a Lambda that routes the article into a per-company collection; the dashboard assembles a grounded prompt from a company's articles and has LLaMA 3.3 70B emit E/S/G scores mapped to **GRI, SASB, TCFD, and UN SDG** frameworks, with per-claim article citations.

### Design decisions worth defending

- **Two-zone storage (raw + sorted).** The raw zone is never mutated — Lambda *copies*, never moves. Any score audits back to exact source JSON; the sorted zone is reconstructable via an idempotent backfill.
- **Event-driven, not scheduled.** Article arrival is bursty. A PUT-triggered Lambda costs nothing when idle and scales per-event on spikes.
- **Zero-shot prompting, not fine-tuning.** No labelled news-ESG dataset exists at scale. Framework rubrics are encoded directly in the prompt; temperature 0.2; structured output contract parsed by the dashboard.

---

## Key technical accomplishments

- **Precision-first relevance filtering** — three-stage filter (company in headline/lede, exclusion patterns for ambiguous names, ≥2 business-context keywords). One off-topic article contaminates every downstream score, so precision beats recall.
- **Pipeline idempotency end-to-end** — article identity via MD5 over (article ID, title, date); Lambda skips existing destinations; re-runs never duplicate or skip periods.
- **Eventual-consistency handling** — Lambda verifies object availability with bounded retries (5 × 2 s) before copying.
- **Grounded LLM output with audit trail** — every score is justified and cites article numbers; run-to-run score variance measured at **≤ 0.5 points on a 0–10 scale**.
- **Cost engineering** — 9 months: 238 date partitions, 41 auto-maintained company collections, zero manual sorting, **~$0.02/month** total.

---

## Tech stack

| Layer | Tooling |
|---|---|
| Ingestion | The Guardian Open API, Python `requests` |
| Orchestration | Apache Airflow 2.8 (Dockerised), 2-task DAG with XCom validation |
| Storage | Amazon S3 — Hive-style date partitions (raw) + per-company collections (sorted) |
| Event processing | AWS Lambda (Python), S3 PutObject trigger, region `ap-south-2` |
| Intelligence | LLaMA 3.3 70B on Groq (`llama-3.3-70b-versatile`), zero-shot |
| Serving | Streamlit — Company Analysis, Compare Companies, ESG Chat |
| Observability | Airflow task logs, CloudWatch Lambda logs |

---

## Getting started

**Prerequisites:** Docker + Docker Compose, an AWS account, free API keys for [The Guardian](https://open-platform.theguardian.com/) and [Groq](https://console.groq.com/).

````bash
git clone https://github.com/TheegalaNitin/An_Automated_Cloud_Native_Pipeline_for_ESG_Intelligence.git
cd An_Automated_Cloud_Native_Pipeline_for_ESG_Intelligence

cp .env.example .env      # then fill in your real keys

docker compose up -d      # Airflow UI at http://localhost:8080
                          # enable DAG: guardian_company_articles

# Deploy the Lambda + add S3 trigger:
#   event PUT | prefix raw/source=guardianapi/ | suffix .json
#   one-time backfill: invoke with test event {"backfill": true}

pip install -r dashboard/requirements.txt
streamlit run dashboard/app.py    # Groq key entered in the sidebar
````

> **IAM note:** pipeline user needs `s3:PutObject`, `s3:GetObject`, `s3:ListBucket`; the Lambda role needs read/write on the bucket.

---

## Repository layout

````
├── dags/           guardian_pipeline.py    # Airflow DAG: extract → validate
├── utils/          s3_utils_guardian.py    # cleaning + per-article S3 upload
├── lambda/         lambda_function.py      # event-driven sorter (+ backfill)
├── dashboard/      app.py, requirements.txt # Streamlit: 3 modes
├── docs/img/       # architecture diagram, screenshots
├── docker-compose.yaml
├── .env.example
└── README.md
````

---
## Dashboard

**Company ESG analysis — dimension scores and sentiment:**

![Dashboard scores](docs/img/dashboard_scores.png)

**Multi-framework breakdown (GRI, SASB, TCFD, UN SDGs):**

![Framework breakdown](docs/img/dashboard_frameworks.png)

## Evaluation summary (9-month operating period)

| Metric | Result |
|---|---|
| Date partitions collected | 238 (2025-08 → 2026-05) |
| Companies queried / collections maintained | 98 / 41 |
| Manual sorting operations | 0 |
| Event-driven sorting latency | < 500 ms (warm) |
| Score variance across identical runs | ≤ 0.5 / 10 |
| Infrastructure cost | ~$0.02 / month |
````
````

