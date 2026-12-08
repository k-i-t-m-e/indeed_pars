# Indeed B2B Lead Scraping & AI Enrichment Pipeline (`indeed_pars`)

![Version](https://img.shields.io/badge/version-v3.7_Multi--Region_Gemini-blue.svg)
![Python](https://img.shields.io/badge/python-3.10%2B-green.svg)
![ScraperAPI](https://img.shields.io/badge/ScraperAPI-Premium_Residential-orange.svg)
![Google Gemini](https://img.shields.io/badge/Google--GenAI-Gemini_Structured_Outputs-purple.svg)

**`indeed_pars`** is a cost-efficient, fault-tolerant B2B lead generation pipeline that scrapes job postings across the US, Canada, and the UK from **Indeed.com** and qualifies/enriches them using a **Hybrid Local-First (Ollama) + Cloud Fallback (Google Gemini SDK)** engine.

Built on a **Decoupled State Machine Pipeline** architecture backed by **SQLite** (`leads.db`), the system cuts scraping API credits and LLM token costs by an order of magnitude via multi-stage filtering (local regex + date freshness + AI batch scoring) before fetching heavy JS-rendered job descriptions.

---

## Architecture & State Machine Pipeline

The pipeline is split into two independent modules (`signal_ingestor.py` and `llm_processor.py`) communicating strictly through status transitions in the `jobs` table:

```text
======================================================================================
                      INDEED SEARCH RESULTS (US, CA, UK)
======================================================================================
                                          │
                                          ▼ (signal_ingestor.py --phase1)
                 [Fast Card Collection across 14 B2B Queries]
                                          │
                                          ▼
                      Local Filters (Anti-Enterprise Regex +
                      Date Freshness: drop jobs older than 14 days)
                                          │
                         ┌────────────────┴────────────────┐
                         │ Match / Outdated                │ Passed
                         ▼                                 ▼
               status = 'junk_b2c'               status = 'card_fetched'
                (Rejected Locally)                         │
                                                           ▼ (llm_processor.py --filter)
                                               [AI Batch Lead Scoring]
                                               (Local Ollama -> Gemini Cloud Fallback)
                                               (Pydantic: BatchEvaluation / chunks of 50)
                                                           │
                                          ┌────────────────┴────────────────┐
                                          │ liquidity_score < 7             │ liquidity_score >= 7
                                          ▼                                 ▼
                                status = 'card_rejected'          status = 'card_approved'
                                  (Rejected by LLM)                         │
                                                                            ▼ (signal_ingestor.py --phase2)
                                                                 [Fetch Descriptions: VJK Trick]
                                                                 (&vjk={job_id} + render_js=True)
                                                                 (+ Markdownify HTML -> MD)
                                                                            │
                                                                            ▼
                                                                  status = 'desc_fetched'
                                                                            │
                                                                            ▼ (llm_processor.py --extract)
                                                                 [AI Pain & Hook Extraction]
                                                                 (Pydantic: ExtractedLead)
                                                                            │
                                                          ┌─────────────────┴─────────────────┐
                                                          │ Success                           │ API / JSON Error
                                                          ▼                                   ▼
                                                status = 'processed'                status = 'llm_error'
                                         (pain_point & icebreaker columns
                                          populated and ready for outreach)
======================================================================================
```

---

## Sample Output (Enriched Lead)

Example of a qualified lead exported from `leads.db` (`status = 'processed'`):

```json
{
  "job_id": "a9f3c812e4b107d2",
  "employer_name": "Midwest Industrial Supply Co.",
  "job_title": "Order Entry & Logistics Coordinator",
  "country": "us",
  "query": "QuickBooks Desktop",
  "date_posted": "2 days ago",
  "liquidity_score": 9,
  "reasoning": "Mid-sized B2B distributor hiring manually to reconcile freight orders into QuickBooks Desktop.",
  "pain_point": "Staff manually re-keying PDF vendor invoices and carrier manifests into QuickBooks Desktop daily.",
  "icebreaker": "Noticed you're hiring for manual QuickBooks order entry—happy to show how to automate those PDFs."
}
```

---

## Key Features

### 1. Job Signal Ingestor (`signal_ingestor.py`)
- **ScraperAPI Premium Routing:** Residential IP rotation and Cloudflare bypass (`premium=true`, `render=true`).
- **Multi-Region Support (`v3.7`):** Scrapes signals across the US (`www.indeed.com`, `country_code='us'`), Canada (`ca.indeed.com`, `country_code='ca'`), and the UK (`uk.indeed.com`, `country_code='uk'`), tagging each lead in the `country` column.
- **14 Targeted B2B Queries (`v3.7`):** Focuses on operational bottlenecks — Legacy ERP (`AS400`, `JD Edwards`, `Infor`, `Sage 100`, `QuickBooks Desktop`, `Epicor`), manual data entry & reconciliation (`order entry specialist`, `invoice processing clerk`, `data reconciliation`), logistics (`freight coordinator`, `logistics data entry`, `vendor portal`), and catalogs (`price tracking`, `catalog management`).
- **Date-Freshness Filter (`v3.7`):** Drops stale listings (`30+ days ago`, `14+ days ago`, or `\d+ days ago >= 14`) during Phase 1, keeping only fresh 1–7 day leads.
- **VJK Trick (`v3.2`):** Direct `/viewjob` requests trigger Cloudflare HTTP 500 blocks. The ingestor queries the search page with `&vjk={job_id}` and `render_js=True`, forcing Indeed to render the side description panel client-side.
- **Two-Stage Ingestion (`v3.3`–`v3.6`):**
  - **Phase 1 (`--phase1`):** Lightweight card collection with local Anti-Enterprise regex and date filtering.
  - **Phase 2 (`--phase2`):** Fetches full descriptions via the VJK Trick **only** for approved leads (`liquidity_score >= 7`) and converts HTML to clean Markdown via `markdownify`.
- **Resilient Company Name Extraction (`v3.5`):** Multi-level fallback chain (`[data-testid="company-name"]` → siblings after `h2` → `/cmp/` links → `company_location` children) to handle obfuscated Emotion/React CSS classes, paired with strict validation to drop incomplete cards before DB insertion.
- **Streaming Commits & Ctrl+C Safety:** Per-row `conn.commit()` and graceful shutdown on keyboard interrupt.

### 2. LLM Qualification Engine (`llm_processor.py`)
- **Hybrid Local-First + Cloud Fallback:** Attempts local inference via Ollama (`llama3.1`, 5s timeout) first to cut API costs, seamlessly falling back to Google Gemini cloud models if unavailable.
- **Official Google Gemini SDK (`from google import genai`):** Uses `types.GenerateContentConfig` with strict `response_schema` enforcement.
- **Batch Processing (`v3.6`):** Phase 1.5 (`--filter`) scores up to 50 job cards per API call, minimizing network overhead and quota consumption.
- **Pydantic Structured Outputs:** Typed schemas (`JobEvaluation`, `BatchEvaluation`, `ExtractedLead`) eliminate malformed JSON and parsing failures.
- **Automatic Model Rotation / Fallback Loop (`v3.7`):** On `429` / `RESOURCE_EXHAUSTED` rate limits, automatically logs a warning, backs off, and rotates through `FALLBACK_MODELS` (`gemini-3.5-flash-lite` → `gemini-3.6-flash` → `gemini-3.5-flash` → `gemini-3.1-flash-lite` → `gemini-2.5-flash`).
- **Phase 1.5 (`--filter`):** Assigns a `liquidity_score` (0–10) with 1-sentence `reasoning`. Only leads scoring `>= 7` advance to `card_approved`.
- **Phase 3 (`--extract`):** Extracts the core operational `pain_point` and generates a personalized, casual 1-line cold email `icebreaker` (under 15 words, no generic fluff).

---

## Setup & Installation

1. **Clone the repository:**
   ```bash
   git clone [https://github.com/k-i-t-m-e/indeed_pars.git](https://github.com/k-i-t-m-e/indeed_pars.git)
   cd indeed_pars
   ```

2. **Create and activate a virtual environment:**
   ```bash
   python3 -m venv venv
   source venv/bin/activate
   ```

3. **Install dependencies:**
   ```bash
   pip install -r requirements.txt
   ```

4. **Configure environment variables:**
   ```bash
   cp .env.example .env
   ```
   Edit `.env`:
   ```env
   SCRAPER_API_KEY=your_scraperapi_key
   GEMINI_API_KEY=your_google_gemini_key
   GEMINI_MODEL=gemini-3.5-flash

   # Optional: Local-first inference (falls back to Gemini if unavailable)
   OLLAMA_BASE_URL=http://localhost:11434/v1
   OLLAMA_MODEL=llama3.1
   ```

---

## Usage (Step-by-Step Pipeline)

Run each phase sequentially to maximize credit and token efficiency:

### Step 1: Multi-Region Card Ingestion (Phase 1)
Scans 14 B2B queries across US, CA, and UK. Filters out stale listings (`14+ days ago`) and enterprise/B2C noise, saving valid cards as `card_fetched`:
```bash
python signal_ingestor.py --phase1
```

### Step 2: AI Batch Scoring (Phase 1.5)
Evaluates cards in batches of 50 (Local Ollama → Gemini fallback rotation). Leads scoring `>= 7` become `card_approved`; others become `card_rejected`:
```bash
python llm_processor.py --filter
```

### Step 3: Description Fetching & Markdown Conversion (Phase 2)
Downloads JS-rendered descriptions via ScraperAPI (`render=True`, region-aware) **only** for `card_approved` leads and stores them as Markdown (`desc_fetched`):
```bash
python signal_ingestor.py --phase2
```

### Step 4: Pain Point & Icebreaker Extraction (Phase 3)
Reads the Markdown description, identifies the operational bottleneck, and writes a 1-line cold outreach hook (`processed`):
```bash
python llm_processor.py --extract
```

### Debug & Dry-Run Modes
```bash
# Test regex and date-freshness filters without writing to DB
python signal_ingestor.py --test-junk

# Dry-run live Indeed parsing without writing to DB
python signal_ingestor.py --dry-run
```

---

## Database Schema (`leads.db`)

SQLite (`leads.db`) is created and migrated automatically. Core table: `jobs`.

| Column            | Type    | Constraints               | Description                                              |
|-------------------|---------|---------------------------|----------------------------------------------------------|
| `id`              | INTEGER | PRIMARY KEY AUTOINCREMENT | Internal row ID                                          |
| `job_id`          | TEXT    | UNIQUE, NOT NULL          | Unique Indeed job ID (`data-jk`)                         |
| `employer_name`   | TEXT    | NOT NULL                  | Employer company name                                    |
| `job_title`       | TEXT    | NOT NULL                  | Job title                                                |
| `description`     | TEXT    |                           | Job description in Markdown (populated in Phase 2)       |
| `job_apply_link`  | TEXT    |                           | Direct job URL (`/viewjob?jk=...`)                       |
| `query`           | TEXT    |                           | Search query that matched the job                        |
| `date_posted`     | TEXT    |                           | Posted date string (validated by freshness filter)       |
| `country`         | # Indeed B2B Lead Parsing & AI Enrichment Pipeline (`indeed_pars`)

![Version](https://img.shields.io/badge/version-v3.7_Multi--Region_Gemini-blue.svg)
![Python](https://img.shields.io/badge/python-3.10%2B-green.svg)
![ScraperAPI](https://img.shields.io/badge/ScraperAPI-Premium_Residential-orange.svg)
![Google Gemini](https://img.shields.io/badge/Google--GenAI-Gemini_Structured_Outputs-purple.svg)

