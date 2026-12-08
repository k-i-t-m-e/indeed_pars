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

**`indeed_pars`** — это высокопроизводительный, экономичный и отказоустойчивый B2B-конвейер для автоматизированного сбора вакансий по США, Канаде и Великобритании с **Indeed.com** и их интеллектуальной квалификации/обогащения с помощью **Google Gemini SDK (`google-genai`)**.

Система построена на архитектуре **Decoupled State Machine Pipeline** с асинхронным взаимодействием модулей через базу данных **SQLite** (`leads.db`). Это позволяет в десятки раз снизить расход API-кредитов парсера и токенов LLM за счет двухэтапной фильтрации (локальные regex + фильтр свежести дат + AI пакетный скоринг) перед загрузкой тяжелых HTML-страниц.

---

## 🏗 Архитектура и State Machine Pipeline

Конвейер разделен на два независимых модуля (`signal_ingestor.py` и `llm_processor.py`), которые общаются между собой исключительно через смену статусов в таблице `jobs`:

```
======================================================================================
                  ПОИСКОВАЯ ВЫДАЧА INDEED (США, КАНАДА, ВЕЛИКОБРИТАНИЯ)
======================================================================================
                                          │
                                          ▼ (signal_ingestor.py --phase1)
                 [Быстрый сбор базовых карточек по 14 B2B-запросам]
                                          │
                                          ▼
                      Локальные фильтры (Anti-Enterprise Regex +
                      Date Freshness: отсев вакансий старше 14 дней)
                                          │
                         ┌────────────────┴────────────────┐
                         │ Совпадение / Старая             │ Пройден
                         ▼                                 ▼
               status = 'junk_b2c'               status = 'card_fetched'
                 (Отклонено локально)                      │
                                                           ▼ (llm_processor.py --filter)
                                               [AI Batch Lead Scoring via Gemini]
                                               (Pydantic: BatchEvaluation / чанки по 50)
                                               (Авторотация по FALLBACK_MODELS при 429)
                                                           │
                                          ┌────────────────┴────────────────┐
                                          │ liquidity_score < 7             │ liquidity_score >= 7
                                          ▼                                 ▼
                                status = 'card_rejected'          status = 'card_approved'
                                  (Отклонено Gemini)                        │
                                                                            ▼ (signal_ingestor.py --phase2)
                                                                 [Загрузка описаний: VJK Trick]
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
                                                          │ Успешно                           │ Сбой API/JSON
                                                          ▼                                   ▼
                                                status = 'processed'                status = 'llm_error'
                                          (Колонки pain_point и icebreaker
                                            заполнены и готовы для аутрича!)
======================================================================================
```

---

## ⚙️ Особенности модулей

### 1. Сборщик вакансий (`signal_ingestor.py`)
- **Маршрутизация через ScraperAPI Premium:** Ротация IP и обход Cloudflare с резидентными прокси (`premium=true`, `render=true`).
- **Multi-Region Support (`v3.7`):** Поддерживает одновременный сбор сигналов по США (`www.indeed.com`, `country_code='us'`), Канаде (`ca.indeed.com`, `country_code='ca'`) и Великобритании (`uk.indeed.com`, `country_code='uk'`). Страна сохранения лида автоматически фиксируется в колонке `country`.
- **Expanded B2B Search Queries (`v3.7`):** Охватывает 14 ключевых B2B-запросов, нацеленных на Legacy ERP (`AS400`, `JD Edwards`, `Infor`, `Sage 100`, `QuickBooks Desktop`, `Epicor`), ручной ввод и сверки (`order entry specialist`, `invoice processing clerk`, `data reconciliation`), логистику (`freight coordinator`, `logistics data entry`, `vendor portal`) и каталоги (`price tracking`, `catalog management`).
- **Date-Freshness Filter (`v3.7`):** На этапе Фазы 1 отсекает устаревшие вакансии (`30+ days ago`, `14+ days ago` или `\d+ days ago >= 14`), пропуская в базу только актуальные свежие лиды в пределах 1–7 дней.
- **VJK Trick (`v3.2`):** Прямые запросы к `/viewjob` блокируются Cloudflare (HTTP 500). Скрипт запрашивает поисковую выдачу с параметром `&vjk={job_id}`, заставляя Indeed раскрыть панель описания на клиенте (`render_js=True`).
- **Two-Stage Ingestion (`v3.3` — `v3.6`):** 
  - **Phase 1 (`--phase1`):** Сбор только легких карточек без описания с предварительной фильтрацией по Anti-Enterprise Regex и свежести.
  - **Phase 2 (`--phase2`):** Скачивание описаний по VJK Trick **только** для лидов с оценкой `liquidity_score >= 7` (`card_approved`) и конвертация HTML в чистый Markdown с помощью библиотеки `markdownify`.
- **Robust Company Name Extraction (`v3.5`):** Для обхода обфускации CSS-классов (Emotion/React) на Indeed применяется многоуровневая цепочка фоллбеков (`[data-testid="company-name"]` → соседние элементы после `h2` → ссылки `/cmp/` → дочерние элементы `company_location`). Внедрена **Strict Validation**: карточки без имени компании отбрасываются до записи в БД.
- **Потоковая запись и Ctrl+C Safety:** Мгновенный `conn.commit()` после каждой строки и безопасное завершение при прерывании пользователем.

### 2. LLM-движок квалификации (`llm_processor.py`)
- **Официальный SDK Google Gemini (`from google import genai`):** Полный переход на современный SDK с конфигурацией через `types.GenerateContentConfig` и `response_schema`.
- **Batch Processing (`v3.6`):** В Фазе 1.5 (`--filter`) записи обрабатываются пакетами по 50 штук за один запрос, что сокращает сетевые издержки и расход квот.
- **Structured Outputs (Pydantic):** Строгие контракты для ответов (`JobEvaluation`, `BatchEvaluation`, `ExtractedLead`), исключающие галлюцинации и сбои парсинга JSON.
- **Automatic Model Rotation / Fallback Loop (`v3.7`):** При получении ошибок `429` / `RESOURCE_EXHAUSTED` (Rate Limit) движок автоматически логирует предупреждение, делает паузу и ротирует вызов по списку `FALLBACK_MODELS` (`gemini-3.5-flash-lite` → `gemini-3.6-flash` → `gemini-3.5-flash` → `gemini-3.1-flash-lite` → `gemini-2.5-flash`).
- **Phase 1.5 (`--filter`):** Рассчитывает ликвидность лида `liquidity_score` от 0 до 10 и сохраняет 1 предложение `reasoning`. Одобряет лид (`card_approved`) только если оценка $\ge 7$.
- **Phase 3 (`--extract`):** Выявляет конкретную операционную боль (`pain_point`) и формулирует **Icebreaker** — неформальное, персонализированное 1-строчное предложение для холодного письма на английском (до 15 слов, без банальных приветствий).

---

## 🚀 Установка и настройка

1. **Клонируйте репозиторий:**
   ```bash
   git clone https://github.com/k-i-t-m-e/indeed_pars.git
   cd indeed_pars
   ```

2. **Создайте и активируйте виртуальное окружение:**
   ```bash
   python3 -m venv venv
   source venv/bin/activate
   ```

3. **Установите зависимости:**
   ```bash
   pip install -r requirements.txt
   ```

4. **Настройте переменные окружения:**
   Скопируйте пример конфигурации и укажите свои API-ключи:
   ```bash
   cp .env.example .env
   ```
   Файл `.env`:
   ```env
   SCRAPER_API_KEY=ваш_ключ_scraperapi
   GEMINI_API_KEY=ваш_ключ_google_gemini
   ```

---

## 🛠 Регламент запуска (Пошаговый конвейер)

Для достижения максимальной экономии кредитов и токенов запускайте модули строго по фазам:

### Шаг 1: Быстрый мульти-региональный сбор карточек (Фаза 1)
Сканирует поисковую выдачу по 14 B2B-запросам в США, Канаде и Великобритании. Отсекает старые вакансии (`14+ days ago`) и гигантов/B2C, сохраняя валидные лиды со статусом `card_fetched`:
```bash
python signal_ingestor.py --phase1
```

### Шаг 2: Пакетный AI-скоринг карточек через Gemini (Phase 1.5)
Gemini оценивает пачки по 50 карточек с авторотацией по fallback-моделям. Лиды с оценкой $\ge 7$ получают статус `card_approved`, остальные — `card_rejected`:
```bash
python llm_processor.py --filter
```

### Шаг 3: Загрузка HTML-описаний и конвертация в Markdown (Phase 2)
Скачивает описания со ScraperAPI (`render=True`, с учетом региона) **только** для `card_approved` и сохраняет в Markdown. Статус меняется на `desc_fetched`:
```bash
python signal_ingestor.py --phase2
```

### Шаг 4: Извлечение болей и генерация Icebreaker (Phase 3)
Gemini читает Markdown-текст вакансии, находит операционную боль и пишет 1-строчный B2B-хук для холодного письма. Статус становится `processed`:
```bash
python llm_processor.py --extract
```

---

## 🔬 Дополнительные режимы запуска

```bash
# Тестовая инспекция парсера на мусорных карточках и старых датах (без записи в БД)
python signal_ingestor.py --test-junk

# Боевая проверка парсинга выдачи Indeed (без записи в БД)
python signal_ingestor.py --dry-run
```

---

## 💾 Структура базы данных (`leads.db`)

База данных SQLite (`leads.db`) создаётся и мигрирует автоматически. Главная таблица — `jobs`:

| Колонка           | Тип      | Ограничения                  | Описание                                           |
|-------------------|----------|-------------------------------|----------------------------------------------------|
| `id`              | INTEGER  | PRIMARY KEY AUTOINCREMENT     | Внутренний ID записи                               |
| `job_id`          | TEXT     | UNIQUE, NOT NULL              | Уникальный ID вакансии Indeed (`data-jk`)          |
| `employer_name`   | TEXT     | NOT NULL                      | Название компании-работодателя                     |
| `job_title`       | TEXT     | NOT NULL                      | Название должности                                 |
| `description`     | TEXT     |                               | Текст описания в Markdown (заполняется на Фазе 2)  |
| `job_apply_link`  | TEXT     |                               | Прямая ссылка на вакансию (`/viewjob?jk=...`)      |
| `query`           | TEXT     |                               | Поисковый запрос, по которому найдена              |
| `date_posted`     | TEXT     |                               | Дата публикации (проверяется фильтром свежести)    |
| `country`         | TEXT     |                               | Код страны (`us`, `ca`, `uk`)                      |
| `status`          | TEXT     | NOT NULL                      | Статус в State Machine                             |
| `ingested_at`     | TEXT     | DEFAULT CURRENT_TIMESTAMP     | Дата и время загрузки                              |
| `liquidity_score` | INTEGER  |                               | Оценка ликвидности лида от 0 до 10 (Gemini)        |
| `reasoning`       | TEXT     |                               | Обоснование оценки в 1 предложение                 |
| `company_name`    | TEXT     |                               | Название компании (уточненное LLM)                 |
| `pain_point`      | TEXT     |                               | Извлеченная операционная боль (1 предложение)      |
| `icebreaker`      | TEXT     |                               | Готовый 1-строчный хук для cold email ($\le 15$ слов) |

### Быстрая проверка результатов через терминал:

```bash
# Сводка по статусам в пайплайне
sqlite3 leads.db "SELECT status, COUNT(*) FROM jobs GROUP BY status;"

# Просмотр готовых лидов и их айсбрекеров
sqlite3 leads.db "SELECT employer_name, job_title, liquidity_score, pain_point, icebreaker FROM jobs WHERE status = 'processed' LIMIT 5;"
```

---

## 📁 Структура проекта

```
indeed_pars/
├── signal_ingestor.py   # Сборщик вакансий (ScraperAPI + VJK Trick + Multi-Region + Freshness Filter)
├── llm_processor.py     # Dual-Mode AI Engine (Google Gemini SDK + Structured Outputs + Fallback Rotation)
├── dev_log.md           # Журнал архитектурных решений, эволюция версий и полный changelog
├── requirements.txt     # Список зависимостей Python (requests, bs4, google-genai, pydantic, markdownify...)
├── .env.example         # Шаблон конфигурации переменных окружения
├── .gitignore           # Исключения Git (.env, leads.db, venv, pycache)
└── README.md            # Документация проекта
```

---
*Документация актуализирована для версии **v3.7 (Expanded Queries, Multi-Region Scraping & Gemini Fallback Rotation)***. Подробная история всех архитектурных решений доступна в [dev_log.md](file:///home/kittme/Projects/indeed_tests/dev_log.md).
TEXT    |                           | Country code (`us`, `ca`, `uk`)                          |
| `status`          | TEXT    | NOT NULL                  | Current State Machine status                             |
| `ingested_at`     | TEXT    | DEFAULT CURRENT_TIMESTAMP | Ingestion timestamp                                      |
| `liquidity_score` | INTEGER |                           | Lead quality score (0–10)                                |
| `reasoning`       | TEXT    |                           | 1-sentence justification for the score                   |
| `company_name`    | TEXT    |                           | Cleaned company name (refined by LLM)                    |
| `pain_point`      | TEXT    |                           | Extracted operational bottleneck (1 sentence)            |
| `icebreaker`      | TEXT    |                           | Ready-to-send 1-line cold email hook (<= 15 words)       |

### Quick Inspection via CLI
```bash
# Pipeline status breakdown
sqlite3 leads.db "SELECT status, COUNT(*) FROM jobs GROUP BY status;"

# Inspect ready-to-use leads and icebreakers
sqlite3 leads.db "SELECT employer_name, job_title, liquidity_score, pain_point, icebreaker FROM jobs WHERE status = 'processed' LIMIT 5;"
```

---

## Project Structure

```text
indeed_pars/
├── signal_ingestor.py   # Multi-region Indeed scraper (ScraperAPI + VJK Trick + Freshness Filter)
├── llm_processor.py     # Hybrid AI engine (Local Ollama -> Gemini SDK + Pydantic + Fallbacks)
├── dev_log.md           # Architectural decisions, version history, and changelog
├── requirements.txt     # Python dependencies (requests, bs4, google-genai, pydantic, markdownify...)
├── .env.example         # Environment variables template
├── .gitignore           # Git exclusions (.env, leads.db, venv, __pycache__)
└── README.md            # Project documentation
```

---
*Documentation updated for **v3.7 (Expanded Queries, Multi-Region Scraping & Hybrid LLM Fallback)**. Full architectural changelog available in [dev_log.md](./dev_log.md).*