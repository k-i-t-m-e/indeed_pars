# Dev Log — Signal-Based Outbound System (`indeed_pars`)

> **Проект:** Автоматизированный B2B-конвейер лидогенерации и квалификации через Indeed, ScraperAPI и OpenAI  
> **Текущая версия:** v3.6 (Gemini Lead Scoring & Markdown Descriptions)  
> **Дата обновления:** 2026-07-21  

---

## 1. Архитектура и эволюция сбора данных (`signal_ingestor.py`)

### 1.1 Переход на ScraperAPI и VJK Trick (v3.0 — v3.2)
- **ScraperAPI Premium:** Отказ от `curl_cffi` в пользу коммерческого прокси-роутера `http://api.scraperapi.com/` (`premium=true`, `country_code=us`, `render=true`).
- **VJK Trick (v3.2):** Прямые запросы к `/viewjob` блокируются Cloudflare с ошибкой HTTP 500. Для обхода используется параметр `&vjk={job_id}` на странице поисковой выдачи (`/jobs?q=...&vjk={job_id}`). Indeed динамически раскрывает описание в правой панели с помощью клиентского JS (`render_js=True`).

### 1.2 Two-Stage Decoupled Scraping (v3.3)
Чтобы экономить дорогостоящие кредиты ScraperAPI (`render=true` + `premium=true`), сбор данных разделен на две независимые фазы с управлением через SQLite State Machine:

1. **Фаза 1 (`--phase1` / `ingest_cards_only`):**
   - Быстрый сбор базовых карточек (ID, название, работодатель) со страниц выдачи.
   - **Anti-Enterprise Regex Blacklist:** Мгновенная локальная фильтрация госструктур, больниц, B2C и корпораций-гигантов:
     ```regex
     (hospital|health|medical|clinic|gov|government|university|college|school|spacex|amazon|google|microsoft|meta|apple|netflix|boeing|lockheed|deloitte|accenture|pwc|kpmg|ey|police|county|state of)
     ```
   - Записи, совпавшие с блеклистом, получают статус `junk_b2c`. Прошедшие проверку — статус `card_fetched`.
   - **НЕ** скачиваются полные описания.

2. **Фаза 2 (`--phase2` / `fetch_descriptions_for_approved`):**
   - Выбираются только вакансии со статусом `card_approved` (после AI-фильтрации на Фазе 1.5).
   - Для каждого одобренного лида загружается HTML-описание через VJK Trick.
   - Статус обновляется на `desc_fetched`.

### 1.3 Потоковая запись и безопасность при Ctrl+C
- Записи вставляются и обновляются в БД в потоковом режиме (`streaming inserts`) с мгновенным вызовом `conn.commit()` после каждой строки.
- Циклы обернуты в `try...except KeyboardInterrupt`, что гарантирует сохранение прогресса и безопасное закрытие соединения при прерывании пользователем.

### 1.4 Robust Company Name Extraction (v3.5)
- **Цепочка надёжных фоллбеков (Robust Fallback Chain):** Из-за обфускации CSS-классов (Emotion/CSS-in-JS) и изменения вёрстки карточек на странице выдачи, старые селекторы по классам, содержащим `company`, перестали находить работодателей (до ~30% пропусков). В `_parse_card` внедрена структурно-атрибутная цепочка проверок по приоритету:
  1. `[data-testid="company-name"]` (Стандартный атрибут Indeed).
  2. Поиск `span` или `div` сразу после элемента заголовка `h2.jobTitle` (`h2.find_next_siblings(["span", "div"])`).
  3. Поиск ссылок с внутренним профилем работодателя (`a[href*="/cmp/"]`).
  4. Поиск первого дочернего элемента внутри контейнера локации/компании (`div.company_location` / `div.company`).
- **Strict Validation:** Если после прохождения всей цепочки `employer_name` остаётся пустым или содержит только пробелы, функция `_parse_card` строго возвращает `None` и карточка отбрасывается. В базу данных записываются только карточки с корректно определённым работодателем.

### 1.5 Expanded Queries, Multi-Region Routing & Freshness Filter (v3.7)
- **Expanded Search Queries:** Список `SEARCH_QUERIES` расширен до 14 ключевых B2B-запросов, охватывающих Legacy ERP (`AS400`, `JD Edwards`, `Infor`, `Sage 100`, `QuickBooks Desktop`, `Epicor`), ручные операции ввода и сверки (`order entry specialist`, `invoice processing clerk`, `data reconciliation`), логистику (`freight coordinator`, `logistics data entry`, `vendor portal`) и e-commerce/каталоги (`price tracking`, `catalog management`).
- **Multi-Region Support (US, CA, UK):** Добавлен конфигурационный список `TARGET_COUNTRIES = ["us", "ca", "uk"]`. В Фазе 1 (`ingest_cards_only`) и Фазе 2 (`fetch_descriptions_for_approved`) реализован цикл обхода регионов с динамическим построением домена (`www.indeed.com` для `us`, `ca.indeed.com` для `ca`, `uk.indeed.com` для `uk`) и передачей соответствующего `country_code` в ScraperAPI. В таблицу `jobs` добавлена колонка `country` для отслеживания происхождения лида.
- **Freshness Filter (Skip Stale Jobs):** В функции `_parse_card` реализовано извлечение текста даты (`data-testid="myJobsStateDate"`, `span.date`) и проверка свежести. Вакансии со строками `"30+ days ago"`, `"14+ days ago"` или возрастом от 14 дней и старше отбрасываются мгновенно на этапе Фазы 1, экономя место в БД и ресурсы квалификации. Пропускаются только свежие лиды (в пределах 1–7 дней или "Just posted", "Today", "1 day ago").

---

## 2. Интеллектуальное ядро и квалификация (`llm_processor.py`)

### 2.1 Dual-Mode AI Engine (v3.4)
Модуль `llm_processor.py` (заменивший старый `llm_brain.py`) работает в двух CLI-режимах с использованием модели `gpt-4o-mini` и строгих Pydantic-контрактов (`response_format={"type": "json_object"}`):

#### Phase 1.5 (`--filter` — Квалификация карточек)
- **Входной статус:** `status = 'card_fetched'`
- **Pydantic модель:** `CardEvaluation(is_approved: bool, reasoning: str)`
- **Задача:** Оценка компании и должности. Если это SMB или технологичная компания, нанимающая на задачи работы с данными/автоматизацией — лид одобряется (`card_approved`). Если это кадровое агентство, низкоквалифицированный труд или гигант — отклоняется (`card_rejected`).

#### Phase 3 (`--extract` — Извлечение болей и генерация Icebreaker)
- **Входной статус:** `status = 'desc_fetched'`
- **Pydantic модель:** `ExtractedLead(pain_point: str, icebreaker: str)`
- **Задача:** Анализ полного текста вакансии, выявление конкретной операционной боли (ручной ввод, legacy-системы, сверки) и создание неформального 1-строчного айсбрекера на английском (до 15 слов, без банальных приветствий) для холодного письма.
- **Выходной статус:** `status = 'processed'` (при сбоях API/валидации — `status = 'llm_error'`).

### 2.3 Gemini Lead Scoring & Markdown Descriptions (v3.6)
- **Phase 1.5 (`llm_processor.py --filter` via Google Gemini SDK):** Переход на официальный SDK `google-genai` и модель `gemini-1.5-flash` с использованием Pydantic Structured Outputs (`LeadLiquidity`). Рассчитывает `liquidity_score` (от 0 до 10) по должности и работодателю (8-10 для логистики, производства, AS400; 5-7 для обычного B2B; 0-4 для B2C/госсектора/гигантов). Одобряет лиды со счётом >= 7 (`card_approved`). Добавлены колонки `liquidity_score` и `reasoning` в БД.
- **Phase 2 (`signal_ingestor.py --phase2`):** Обновлена функция `_fetch_job_description` с добавлением конвертации HTML-контейнера описания в чистый Markdown через `markdownify` (`heading_style="ATX"`). Внедрена функция `fetch_descriptions_for_approved`, загружающая описания по VJK Trick только для записей `status = 'card_approved'` с мгновенным потоковым обновлением (`UPDATE jobs SET description = ?, status = 'desc_fetched'`) и защитой при `Ctrl+C`.

### 2.2 Устойчивость к Rate Limit
Реализован механизм экспоненциальной задержки с повторными попытками: `2^attempt` секунд при получении ошибки `RateLimitError` (до 3 попыток).

---

## 3. Жизненный цикл лида (State Machine в SQLite)

В базе данных `leads.db` (таблица `jobs`) состояние лида управляется конечным автоматом:

```
[Поиск Indeed]
       │
       ▼ (signal_ingestor.py --phase1)
   [Regex Blacklist] ──(Совпадение)──► status = 'junk_b2c' (Отклонено)
       │
       ▼ (Пройден)
status = 'card_fetched'
       │
       ▼ (llm_processor.py --filter)
  [CardEvaluation] ──(is_approved = False)──► status = 'card_rejected' (Отклонено)
       │
       ▼ (is_approved = True)
status = 'card_approved'
       │
       ▼ (signal_ingestor.py --phase2 - VJK Trick)
status = 'desc_fetched'
       │
       ▼ (llm_processor.py --extract)
status = 'processed' (Колонки pain_point и icebreaker заполнены!)
       │
       └─(При ошибке API/LLM)──► status = 'llm_error'
```

### Схема таблицы `jobs` (с миграциями `ALTER TABLE`)

| Колонка          | Тип      | Описание                                      |
|------------------|----------|-----------------------------------------------|
| `id`             | INTEGER  | PRIMARY KEY AUTOINCREMENT                     |
| `job_id`         | TEXT     | UNIQUE NOT NULL (атрибут Indeed `data-jk`)    |
| `employer_name`  | TEXT     | NOT NULL — Название работодателя              |
| `job_title`      | TEXT     | NOT NULL — Название должности                 |
| `description`    | TEXT     | Полный текст (заполняется только на Фазе 2)   |
| `job_apply_link` | TEXT     | Ссылка на вакансию                            |
| `query`          | TEXT     | Поисковый запрос                              |
| `date_posted`    | TEXT     | Дата публикации                               |
| `status`         | TEXT     | Текущее состояние в State Machine             |
| `ingested_at`    | TEXT     | Дата и время создания записи                  |
| `company_name`   | TEXT     | Добавлено миграцией AI-модуля                 |
| `pain_point`     | TEXT     | Выявленная боль (1 предложение)               |
| `icebreaker`     | TEXT     | Персонализированный B2B-хук (до 15 слов)      |

---

## 4. Конфигурация (`.env` и параметры)

Файл `.env`:
```env
SCRAPER_API_KEY=ваш_ключ_scraperapi
OPENAI_API_KEY=ваш_ключ_openai
```

Ключевые константы (`signal_ingestor.py`):
```python
MAX_PAGES = 3           # Макс. страниц пагинации на запрос
BATCH_DELAY = 3.0       # Задержка между запросами
REQUEST_TIMEOUT = 65    # Таймаут для JS-рендеринга через ScraperAPI
MAX_RETRIES = 3         # Попыток при 500/502/503/Timeout
RETRY_DELAY = 5.0       # Пауза между повторами
```

---

## 5. Полный регламент запуска пайплайна

### Шаг 1: Быстрый сбор карточек (Фаза 1)
Сбор поверхностных данных со страниц поиска, отсеивание B2C и гигантов:
```bash
python signal_ingestor.py --phase1
```

### Шаг 2: AI-квалификация (Фаза 1.5)
Проверка собранных карточек через Pydantic `CardEvaluation`, отбор целевых B2B-клиентов:
```bash
python llm_processor.py --filter
```

### Шаг 3: Загрузка описаний (Фаза 2)
Скачивание тяжелых HTML-описаний через VJK Trick **только** для `card_approved`:
```bash
python signal_ingestor.py --phase2
```

### Шаг 4: Генерация B2B-хуков (Фаза 3)
Извлечение операционных болей и создание персонализированных айсбрекеров:
```bash
python llm_processor.py --extract
```

### Инспекция и проверка результатов
```bash
# Проверка статистики по статусам
sqlite3 leads.db "SELECT status, COUNT(*) FROM jobs GROUP BY status;"

# Проверка готовых лидов для аутрича
sqlite3 leads.db "SELECT employer_name, job_title, pain_point, icebreaker FROM jobs WHERE status = 'processed' LIMIT 5;"
```

---

## 6. Changelog

| Дата       | Изменение |
|------------|-----------|
| 2026-07-19 | v1: Инициализация. JSearch API + `requests`. |
| 2026-07-19 | v1.1: Добавлена колонка `status` в `jobs`. |
| 2026-07-19 | Модуль 2: Создан `llm_brain.py` (OpenAI + Pydantic). |
| 2026-07-19 | **v2: BREAKING** — Отказ от JSearch API. Прямой парсинг Indeed через `curl_cffi` + BeautifulSoup. |
| 2026-07-19 | **v3: BREAKING** — Отказ от `curl_cffi`. Переход на **ScraperAPI** (`requests` + `render=true`). |
| 2026-07-19 | **v3.1** — Добавлены `premium=true`, `country_code=us`. Retry-механизм (3 попытки при 500/502/503/Timeout с паузой 5 сек). Таймаут увеличен до 65 сек. Детект пустого контента как WARNING. |
| 2026-07-20 | **v3.2: VJK Trick** — Реализован обход блокировок Cloudflare и ошибок HTTP 500 при загрузке описаний. Запросы переведены с `/viewjob` на поисковую выдачу с параметром `&vjk={job_id}` и возвращен параметр `render_js=True`. |
| 2026-07-20 | **v3.2.1: Selectors Optimization & VJK Verification** — Подтверждена успешная работа VJK Trick (обход HTTP 500 от Cloudflare и стабильная загрузка описаний). Расширено покрытие CSS-селекторов для названий компаний (`[data-testid="company-name"]`, `.companyName`, `[class*="company"]`, `a[class*="company"]`) и описаний (`.jobsearch-JobComponent-description`, `.jobsearch-BodyContainer`, `[class*="jobsearch-jobDescriptionText"]`). |
| 2026-07-20 | **v3.3: Two-Stage Decoupled Pipeline & State Machine** — Разделение сбора данных на `--phase1` (`ingest_cards_only`) и `--phase2` (`fetch_descriptions_for_approved`) для асинхронной интеграции с внешними AI-скриптами через SQLite. Внедрён Anti-Enterprise Regex фильтр (`hospital`, `health`, `gov`, `spacex`, `amazon`, `school`, `university`, `police`, `county`, `state of`), отклоняющий B2C/госструктуры со статусом `junk_b2c` (валидные получают `card_fetched`, одобренные LLM `card_approved` → `desc_fetched`). Реализована потоковая запись (streaming inserts) с безопасным завершением по Ctrl+C (`try...except KeyboardInterrupt`). |
| 2026-07-20 | **v3.4: Dual-Mode AI Engine (`llm_processor.py`)** — Рефакторинг AI-модуля для работы в двух режимах через CLI-флаги (State Machine): `--filter` (Phase 1.5: Pydantic-валидация `CardEvaluation`, перевод `card_fetched` → `card_approved` / `card_rejected` для экономии ScraperAPI-кредитов) и `--extract` (Phase 3: извлечение болей и генерация 1-строчных B2B-айсбрекеров через `ExtractedLead`, перевод `desc_fetched` → `processed`). Сохранена потоковая SQLite-запись с экспоненциальной задержкой при Rate Limits. |
| 2026-07-20 | **v3.5: Robust Company Name Extraction** — Переход от хрупких селекторов по классам к структурным и атрибутным фоллбекам в `_parse_card` (Robust Fallback Chain: `data-testid="company-name"`, соседние элементы после `h2`, ссылки `/cmp/`, дочерние элементы `company_location`). Внедрена строгая валидация (Strict Validation): карточки с пустым `employer_name` отбрасываются до записи в БД (`return None`). |
| 2026-07-21 | **v3.6: Gemini Lead Scoring & Markdown Descriptions** — Рефакторинг `llm_processor.py` под официальный SDK `google-genai` (`gemini-1.5-flash`) и Structured Outputs (`LeadLiquidity`: расчёт `liquidity_score` 0-10, `reasoning`, перевод `card_fetched` → `card_approved` при счёте >= 7). В `signal_ingestor.py` обновлён `_fetch_job_description` с конвертацией HTML в Markdown (`markdownify`) и реализован `fetch_descriptions_for_approved` для Фазы 2 с потоковой записью в БД. |
| 2026-07-21 | **v3.7: Expanded Queries, Multi-Region Scraping & Date-Freshness Filter** — Расширение `SEARCH_QUERIES` в `signal_ingestor.py` до 14 целевых B2B-запросов (AS400, ERP, Data Entry, Logistics). Внедрена поддержка мульти-регионального сбора по странам `TARGET_COUNTRIES = ["us", "ca", "uk"]` с динамической локализацией доменов (`www.indeed.com`, `ca.indeed.com`, `uk.indeed.com`) и параметров ScraperAPI (`country_code`). В таблицу `jobs` добавлена колонка `country`. В `_parse_card` встроен фильтр свежести дат, мгновенно отсеивающий вакансии старше 14 дней (`30+ days ago`, `14+ days ago`) на этапе Фазы 1. |
