# Indeed B2B Lead Parsing & AI Enrichment Pipeline (`indeed_pars`)

![Version](https://img.shields.io/badge/version-v3.5_Robust_Extraction-blue.svg)
![Python](https://img.shields.io/badge/python-3.10%2B-green.svg)
![ScraperAPI](https://img.shields.io/badge/ScraperAPI-Premium_Residential-orange.svg)
![OpenAI](https://img.shields.io/badge/OpenAI-gpt--4o--mini_Structured-purple.svg)

**`indeed_pars`** — это высокопроизводительный, экономичный и отказоустойчивый B2B-конвейер для автоматизированного сбора вакансий с **Indeed.com** и их интеллектуальной квалификации/обогащения с помощью **OpenAI LLM**.

Система построена на архитектуре **Decoupled State Machine Pipeline** с асинхронным взаимодействием модулей через базу данных **SQLite** (`leads.db`). Это позволяет в десятки раз снизить расход API-кредитов парсера и токенов LLM за счет двухэтапной фильтрации перед загрузкой тяжелых HTML-страниц.

---

## 🏗 Архитектура и State Machine Pipeline

Конвейер разделен на два независимых модуля (`signal_ingestor.py` и `llm_processor.py`), которые общаются между собой исключительно через смену статусов в таблице `jobs`:

```
======================================================================================
                                ПОИСКОВАЯ ВЫДАЧА INDEED
======================================================================================
                                          │
                                          ▼ (signal_ingestor.py --phase1)
                           [Быстрый сбор базовых карточек]
                                          │
                                          ▼
                      Локальный Anti-Enterprise Regex Filter
                      (hospital, health, gov, spacex, amazon...)
                                          │
                         ┌────────────────┴────────────────┐
                         │ Совпадение                      │ Пройден
                         ▼                                 ▼
               status = 'junk_b2c'               status = 'card_fetched'
                 (Отклонено локально)                      │
                                                           ▼ (llm_processor.py --filter)
                                                  [AI Card Qualification]
                                                  (Pydantic: CardEvaluation)
                                                           │
                                          ┌────────────────┴────────────────┐
                                          │ is_approved = False             │ is_approved = True
                                          ▼                                 ▼
                                status = 'card_rejected'          status = 'card_approved'
                                  (Отклонено LLM)                           │
                                                                            ▼ (signal_ingestor.py --phase2)
                                                                 [Загрузка описаний: VJK Trick]
                                                                 (&vjk={job_id} + render_js=True)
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
- **Маршрутизация через ScraperAPI Premium:** Ротация IP и обход Cloudflare с резидентными прокси США (`premium=true`, `country_code=us`, `render=true`).
- **VJK Trick (`v3.2`):** Прямые запросы к `/viewjob` блокируются Cloudflare (HTTP 500). Скрипт запрашивает поисковую выдачу с параметром `&vjk={job_id}`, заставляя Indeed раскрыть панель описания на клиенте (`render_js=True`).
- **Two-Stage Ingestion (`v3.3`):** 
  - **Phase 1 (`--phase1`):** Сбор только легких карточек без траты кредитов на описание. Встроенный **Anti-Enterprise Regex** мгновенно отсекает B2C, госорганы, больницы, полицию и корпорации (`spacex`, `amazon`, `google`, `state of` и др.) со статусом `junk_b2c`.
  - **Phase 2 (`--phase2`):** Скачивание описаний **только** для лидов, одобренных LLM (`card_approved`).
- **Потоковая запись и Ctrl+C Safety:** Мгновенный `conn.commit()` после каждой строки. Оборачивание циклов в `try...except KeyboardInterrupt` гарантирует сохранение прогресса при прерывании.
- **Robust Company Name Extraction (`v3.5`):** Для обхода обфускации CSS-классов (Emotion/React) на Indeed применяется многоуровневая цепочка фоллбеков (`[data-testid="company-name"]` → соседние элементы после `h2` → ссылки `/cmp/` → дочерние элементы `company_location`). Внедрена **Strict Validation**: карточки без имени компании отбрасываются до записи в БД, гарантируя 100% покрытие по работодателям.
- **Инспекция без записи:** Поддержка флагов `--test-junk` (инспекция тестового HTML с мусором) и `--dry-run` / `--inspect` (боевой парсинг без записи в БД).

### 2. LLM-движок квалификации (`llm_processor.py`)
- **Dual-Mode Engine (`v3.4`):** Два режима работы через CLI-флаги `--filter` и `--extract`.
- **Строгая типизация (Pydantic + JSON Mode):** Полная гарантия структуры ответа OpenAI (`gpt-4o-mini`).
- **Phase 1.5 (`--filter`):** Оценивает компанию и должность. Одобряет целевые SMB/технологичные компании и отклоняет кадровые агентства или нецелевой наём.
- **Phase 3 (`--extract`):** Выявляет конкретную операционную боль (ручные сверки, ввод данных, legacy-системы) и формулирует **Icebreaker** — неформальное, персонализированное 1-строчное предложение для холодного письма на английском (до 15 слов, без банальных приветствий).
- **Автоматические миграции и Backoff:** Сам добавляет нужные колонки в БД (`ALTER TABLE`) и обрабатывает лимиты OpenAI (`RateLimitError`) экспоненциальной задержкой.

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
   OPENAI_API_KEY=ваш_ключ_openai
   ```

---

## 🛠 Регламент запуска (Пошаговый конвейер)

Для достижения максимальной экономии кредитов и токенов запускайте модули строго по фазам:

### Шаг 1: Быстрый сбор базовых карточек
Сканирует поисковую выдачу по ключевым словам. Локальный Regex мгновенно отсекает гигантов и B2C (`junk_b2c`), а валидные лиды получают статус `card_fetched`:
```bash
python signal_ingestor.py --phase1
```

### Шаг 2: AI-фильтрация карточек (Phase 1.5)
LLM анализирует название компании и должности. Одобряет целевые B2B-компании (`card_approved`) и отклоняет агентства/мусор (`card_rejected`):
```bash
python llm_processor.py --filter
```

### Шаг 3: Загрузка HTML-описаний через VJK Trick (Phase 2)
Скачивает тяжелые описания со ScraperAPI (`render=True`) **только** для одобренных лидов (`card_approved`). Статус меняется на `desc_fetched`:
```bash
python signal_ingestor.py --phase2
```

### Шаг 4: Извлечение болей и генерация Icebreaker (Phase 3)
LLM читает текст описания, находит операционную боль и пишет 1-строчный B2B-хук для холодного письма. Статус становится `processed`:
```bash
python llm_processor.py --extract
```

---

## 🔬 Дополнительные режимы запуска

```bash
# Тестовая инспекция парсера на мусорных карточках (без траты кредитов и записи в БД)
python signal_ingestor.py --test-junk

# Боевая проверка парсинга выдачи Indeed (без записи в БД)
python signal_ingestor.py --dry-run
```

---

## 💾 Структура базы данных (`leads.db`)

База данных SQLite (`leads.db`) создаётся и мигрирует автоматически. Главная таблица — `jobs`:

| Колонка          | Тип      | Ограничения                  | Описание                                           |
|------------------|----------|-------------------------------|----------------------------------------------------|
| `id`             | INTEGER  | PRIMARY KEY AUTOINCREMENT     | Внутренний ID записи                               |
| `job_id`         | TEXT     | UNIQUE, NOT NULL              | Уникальный ID вакансии Indeed (`data-jk`)          |
| `employer_name`  | TEXT     | NOT NULL                      | Название компании-работодателя                     |
| `job_title`      | TEXT     | NOT NULL                      | Название должности                                 |
| `description`    | TEXT     |                               | Текст описания (заполняется на Фазе 2)             |
| `job_apply_link` | TEXT     |                               | Прямая ссылка на вакансию (`/viewjob?jk=...`)      |
| `query`          | TEXT     |                               | Поисковый запрос, по которому найдена              |
| `date_posted`    | TEXT     |                               | Дата публикации                                    |
| `status`         | TEXT     | NOT NULL                      | Статус в State Machine                             |
| `ingested_at`    | TEXT     | DEFAULT CURRENT_TIMESTAMP     | Дата и время загрузки                              |
| `company_name`   | TEXT     |                               | Название компании (уточненное LLM)                 |
| `pain_point`     | TEXT     |                               | Извлеченная операционная боль (1 предложение)      |
| `icebreaker`     | TEXT     |                               | Готовый 1-строчный хук для cold email (≤15 слов)   |

### Быстрая проверка результатов через терминал:

```bash
# Сводка по статусам в пайплайне
sqlite3 leads.db "SELECT status, COUNT(*) FROM jobs GROUP BY status;"

# Просмотр готовых лидов и их айсбрекеров
sqlite3 leads.db "SELECT employer_name, job_title, pain_point, icebreaker FROM jobs WHERE status = 'processed' LIMIT 5;"
```

---

## 📁 Структура проекта

```
indeed_pars/
├── signal_ingestor.py   # Сборщик вакансий (ScraperAPI + VJK Trick + Two-Stage State Machine)
├── llm_processor.py     # Dual-Mode AI Engine (OpenAI gpt-4o-mini + Pydantic: --filter / --extract)
├── dev_log.md           # Журнал архитектурных решений, эволюция версий и полный changelog
├── requirements.txt     # Список зависимостей Python (requests, bs4, openai, pydantic, python-dotenv)
├── .env.example         # Шаблон конфигурации переменных окружения
├── .gitignore           # Исключения Git (.env, leads.db, venv, pycache)
└── README.md            # Документация проекта
```

---
*Документация актуализирована для версии **v3.5 (Robust Company Name Extraction)***. Подробная история всех архитектурных решений доступна в [dev_log.md](file:///home/kittme/Projects/indeed_tests/dev_log.md).
