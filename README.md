# Indeed B2B Lead Parsing & AI Enrichment Pipeline (`indeed_pars`)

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
