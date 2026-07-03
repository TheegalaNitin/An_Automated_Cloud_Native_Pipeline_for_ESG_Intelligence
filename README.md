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

---

# PART 5 — SAFETY SCAN BEFORE PUBLISHING

**Step 5.1 — Scan for any leftover secrets.** From inside `esg-repo`:

````cmd
findstr /s /i "AKIA api_key aws_secret 8e692dcd" *.py *.yaml *.md
````

**Read the output carefully.** Acceptable results are only `os.environ[...]` lines and `.env.example` placeholders. If you see a real key or `AKIA...` or `8e692dcd...` anywhere except `.env` — stop and fix it. (The `.env` file will show its keys, but that's fine because `.gitignore` excludes it from being uploaded.)

---

# PART 6 — INSTALL GIT (skip if you have it)

**Step 6.1 — Check:**
````cmd
git --version
````
If you see a version number, skip to Part 7. If you get an error, download from [git-scm.com/download/win](https://git-scm.com/download/win), install with default options, then close and reopen Command Prompt.

**Step 6.2 — One-time identity setup** (use your GitHub email):
````cmd
git config --global user.name "Nitin Theegala"
git config --global user.email "your-github-email@example.com"
````

---

# PART 7 — PUBLISH TO GITHUB

**Step 7.1 — Initialize and stage.** From inside `esg-repo`:
````cmd
git init
git add .
git status
````

**Step 7.2 — CRITICAL CHECKPOINT.** Read the `git status` file list. Confirm:
- ✅ `.env.example` **is** listed
- ❌ `.env` is **NOT** listed (if it appears, your `.gitignore` isn't working — stop and tell me)

**Step 7.3 — Commit:**
````cmd
git commit -m "ESG intelligence pipeline: Airflow ingestion, S3 storage, Lambda sorting, LLM scoring, Streamlit dashboard"
````

**Step 7.4 — Connect to your repo and push:**
````cmd
git branch -M main
git remote add origin https://github.com/TheegalaNitin/An_Automated_Cloud_Native_Pipeline_for_ESG_Intelligence.git
git push -u origin main
````

A browser window will open asking you to authorize GitHub — sign in and approve. (If it asks for a password in the terminal instead, that won't work — GitHub needs a Personal Access Token. Tell me and I'll walk you through it.)

**Step 7.5 — Verify.** Refresh your repository page. The README renders as the front page with badges and all sections.

---

# PART 8 — FINISHING TOUCHES

**Step 8.1 — Add screenshots.** Crop out the AWS account ID and browser address bars first, then put 2–3 images in `docs\img\`:
````cmd
git add docs\img
git commit -m "Add architecture diagram and dashboard screenshots"
git push
````

**Step 8.2 — Set repo description and topics.** On the repo page, click the **⚙️ gear** next to "About", add a description and topics: `data-engineering`, `esg`, `apache-airflow`, `aws-lambda`, `llm`, `serverless`, `streamlit`.

---

# FOR ANY FUTURE CHANGE

Three commands:
````cmd
git add .
git commit -m "what you changed"
git push
````

---

**The one thing that matters most:** Part 1 (rotating the exposed keys) protects you no matter what — those specific key strings are already out in the open, so deactivating them is the only real fix. The file edits stop it recurring. Do Part 1 even if you delay everything else.

If you hit a wall at **Step 7.4** (the authorization step, the most common snag), stop there and paste me the exact message you see.