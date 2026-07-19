# Indeed B2B Lead Parsing & AI Enrichment Pipeline (`indeed_pars`)

Автоматизированный конвейер для сбора вакансий с **Indeed** через **ScraperAPI** (с поддержкой резидентных прокси и JS-рендеринга), сохранения лидов в SQLite и их последующего интеллектуального анализа с помощью **OpenAI LLM** (Pydantic Structured Outputs) для генерации персонализированных B2B-хуков.

---

## 🏗 Архитектура системы

Система разделена на независимые модули по принципу Pipeline:

```
[Indeed.com] 
    │
    ▼ (ScraperAPI Premium Proxy + JS Render)
[Module 1: signal_ingestor.py] ──(Deduplication)──► [SQLite: leads.db (jobs)]
                                                            │
                                                            ▼
[Module 2: llm_brain.py] ◄──(OpenAI Structured JSON)────────┘
    │
    ▼
[SQLite: leads.db (enriched_leads)] ──► [Готовые B2B хуки и квалифицированные лиды]
```

### Модуль 1: Парсинг и инжест (`signal_ingestor.py`)
- **Маршрутизация через ScraperAPI:** Использование эндпоинта `http://api.scraperapi.com/` с обязательными параметрами:
  - `premium='true'` — использование резидентных прокси (Residential Proxies) для обхода жёстких антибот-систем Indeed.
  - `country_code='us'` — американская локализация выдачи.
  - `render='true'` — выполнение JavaScript для полной отрисовки динамических элементов страницы.
- **Отказоустойчивость и Retries:** Автоматический механизм повторных попыток (до 3 раз) при сетевых сбоях, таймаутах (`65 сек`) и ошибках прокси (`500, 502, 503`).
- **Чистый парсинг (Pure Parsing):** Максимальный сбор всех элементов выдачи по атрибутам `data-jk`, классам `.card`, `jcs-JobTitle`. В случае отсутствия ID в HTML автоматически генерируется стабильный синтетический хэш (`raw_id_...`).
- **Дедупликация:** Сохранение в SQLite (`leads.db`) с гарантией отсутствия дубликатов по полю `job_id` (`UNIQUE`).
- **Режимы инспекции:**
  - `--test-junk`: Проверка извлечения данных на тестовых/мусорных карточках без записи в БД.
  - `--dry-run` / `--inspect`: Боевой парсинг живых страниц Indeed без сохранения в базу данных.

### Модуль 2: Интеллектуальный анализ (`llm_brain.py`)
- **Квалификация лидов:** Обработка новых записей из таблицы `jobs` с помощью модели `gpt-4o-mini`.
- **Строгая типизация (Pydantic):** Возврат гарантированно валидного JSON со следующей структурой:
  - `is_relevant`: Подходит ли вакансия для продажи услуг автоматизации/разработки.
  - `pain_point`: Выявленная операционная боль или рутинное узкое место компании.
  - `system_mentioned`: Упомянутая устаревшая или целевая система (например, *AS400, Excel, SAP, Legacy*).
  - `company_size_estimate`: Оценка масштаба компании по тексту вакансии.
  - `hook_for_email`: Персонализированное первое предложение (hook) для холодного письма.
- **Управление статусами:** После успешной обработки статус вакансии меняется с `new` на `enriched` (или `error` / `skipped`).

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
   SCRAPERAPI_KEY=ваш_ключ_scraperapi
   OPENAI_API_KEY=ваш_ключ_openai
   ```

---

## 🛠 Использование

### 1. Парсинг вакансий (Модуль 1)

**Стандартный боевой запуск (с сохранением в базу):**
```bash
python signal_ingestor.py
```

**Режим инспекции живого парсинга (без записи в БД):**
```bash
python signal_ingestor.py --dry-run
# или
python signal_ingestor.py --inspect
```

**Тестовый прогон на искусственных данных (без траты API-кредитов):**
```bash
python signal_ingestor.py --test-junk
```

### 2. Интеллектуальное обогащение (Модуль 2)

После того как вакансии собраны в `leads.db`, запустите LLM-анализ:
```bash
python llm_brain.py
```

---

## 💾 Структура базы данных (`leads.db`)

База данных SQLite создаётся автоматически в корне проекта при первом запуске.

- **Таблица `jobs` (Сырые вакансии):**
  - `job_id` (`TEXT PRIMARY KEY`)
  - `employer_name`, `job_title`, `description`, `job_apply_link`, `query`, `date_posted`
  - `status` (`new`, `enriched`, `skipped`, `error`)

- **Таблица `enriched_leads` (Готовые B2B данные):**
  - `id` (`INTEGER PRIMARY KEY AUTOINCREMENT`)
  - `job_id` (`TEXT UNIQUE FOREIGN KEY`)
  - `is_relevant`, `pain_point`, `system_mentioned`, `company_size_estimate`, `hook_for_email`
  - `raw_llm_json`, `created_at`

### Проверка содержимого БД через консоль:
```bash
sqlite3 leads.db "SELECT job_id, employer_name, status FROM jobs;"
sqlite3 leads.db "SELECT job_id, hook_for_email FROM enriched_leads WHERE is_relevant = 1;"
```

---

## 📁 Структура проекта

```
indeed_pars/
├── signal_ingestor.py   # Модуль 1: Сборщик вакансий через ScraperAPI
├── llm_brain.py         # Модуль 2: LLM-анализатор и генератор B2B-хуков
├── dev_log.md           # Журнал архитектурных решений и документация разработки
├── requirements.txt     # Список зависимостей Python
├── .env.example         # Шаблон переменных окружения
├── .gitignore           # Исключения Git (.env, leads.db, pycache)
└── README.md            # Документация проекта
```
