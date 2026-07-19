# Dev Log — Signal-Based Outbound System

> Проект: Signal-Based Outbound для B2B-продаж
> Модули: 1. Signal Ingestor · 2. LLM Brain · 3. TBD · 4. TBD
> Дата начала: 2026-07-19

---

## 1. Архитектурные решения — Signal Ingestor (Модуль 1)

### 1.1 Общий подход (v3 — ScraperAPI)

> **BREAKING CHANGE (2026-07-19):** Отказ от прямого парсинга через `curl_cffi`.
> Переход на коммерческий прокси-сервис **ScraperAPI** для стабильного обхода
> защит Indeed (Cloudflare, fingerprinting, captcha).

Signal Ingestor — это CLI-скрипт, который:
1. Читает список ключевых слов из конфигурации.
2. Формирует целевой URL `https://www.indeed.com/jobs?q={query}&sort=date`.
3. Маршрутизирует запрос через **ScraperAPI** (`http://api.scraperapi.com/`).
4. ScraperAPI берёт на себя: ротацию IP, обход Cloudflare, JS-рендеринг.
5. Полученный HTML парсится через **BeautifulSoup4**.
6. Для каждой карточки загружается полное описание вакансии (также через ScraperAPI).
7. Уникальные записи сохраняются в SQLite базу с `status='new'`.

### 1.2 Почему ScraperAPI

| Критерий                  | curl_cffi (v2)            | ScraperAPI (v3)                |
|---------------------------|---------------------------|-------------------------------|
| Ротация IP                | Нет (наш IP)              | Автоматическая                |
| Обход Cloudflare          | Частичный (TLS fingerprint)| Полный (включая JS-challenge)|
| Стабильность              | Блокировка через 10–50 запросов | Высокая                 |
| Стоимость                 | Бесплатно                 | Платный (кредиты API)         |
| JS-рендеринг              | Нет                       | `render=true`                 |

**Вывод:** ScraperAPI — более надёжный подход для production-системы.

### 1.3 Экономия кредитов и надёжность

> ⚠️ Запросы с `render=true` + `premium=true` стоят **10–25x** дороже обычных.

| Мера                               | Реализация                                         |
|-------------------------------------|-----------------------------------------------------|
| Дедупликация перед запросом         | Проверяем `job_id` в БД до загрузки описания        |
| Ранний выход из пагинации           | Если страница не содержит карточек — стоп           |
| Настраиваемая задержка              | `BATCH_DELAY` (сек) между запросами                 |
| Ограничение пагинации              | `MAX_PAGES` — жёсткий лимит страниц на запрос       |
| Таймаут                            | `REQUEST_TIMEOUT=65` сек                              |
| Retry-механизм                     | До 3 попыток при 500/502/503/Timeout, пауза 5 сек  |

### 1.4 Обработка ошибок ScraperAPI (v3.1)

| HTTP-статус / сценарий | Значение                           | Действие                                |
|--------------------------|------------------------------------|-----------------------------------------|
| 200                      | Успех                              | Парсим HTML                              |
| 200 + короткий контент | Капча / изменение вёрстки      | `WARNING`, пропуск страницы            |
| 403                      | Кредиты исчерпаны               | `CRITICAL`, `sys.exit(1)`               |
| 429                      | Rate limit                         | `CRITICAL`, `sys.exit(1)`               |
| 500 / 502 / 503          | Серверная ошибка ScraperAPI       | Retry до 3х раз с паузой 5 сек          |
| Timeout                  | ScraperAPI не успел за 65 сек   | Retry до 3х раз с паузой 5 сек          |
| Все retry исчерпаны    | —                                  | `ERROR`, пропуск (не останавливаем скрипт) |

### 1.5 Логика парсинга Indeed (без изменений от v2)

1. **Карточки:** Элементы с атрибутом `data-jk` (job_id) — основной якорь.
2. **Название:** `<a>` / `<span>` с классами `jobTitle` / `jcs-JobTitle`.
3. **Компания:** `data-testid="company-name"` или класс с `company`.
4. **Пропуск:** Карточки без компании или без названия отбрасываются.
5. **Описание:** Загрузка `/viewjob?jk={job_id}` → `#jobDescriptionText`.

---

## 2. Архитектурные решения — LLM Brain (Модуль 2)

### 2.1 Общий подход

LLM Brain — CLI-скрипт, который:
1. Подключается к `leads.db` и выбирает все записи из `jobs`, где `status = 'new'`.
2. Для каждой записи отправляет описание вакансии в **OpenAI API** (модель `gpt-4o-mini`).
3. Просит LLM найти **рутинную операционную боль** и написать **icebreaker** (≤15 слов).
4. Валидирует JSON-ответ через **Pydantic** модель.
5. Сохраняет результат в таблицу `enriched_leads`, обновляет `jobs.status` на `'processed'`.
6. При ошибке — ставит `jobs.status = 'error'`.

### 2.2 Почему `openai` v1.0+ и Structured Output

- `openai>=1.0` — типизированный клиент `OpenAI()`, поддержка `response_format`.
- `response_format={"type": "json_object"}` — гарантированный JSON.
- **Pydantic** — стандарт валидации в Python-экосистеме.

### 2.3 Обработка Rate Limits

**Exponential backoff с jitter**: до 5 попыток, `base_delay * 2^attempt + jitter`.

---

## 3. Структура базы данных SQLite

### Таблица `jobs`

| Колонка          | Тип      | Ограничения                  | Описание                              |
|------------------|----------|-------------------------------|---------------------------------------|
| `id`             | INTEGER  | PRIMARY KEY, AUTOINCREMENT    | Внутренний ID записи                  |
| `job_id`         | TEXT     | UNIQUE, NOT NULL              | Уникальный ID вакансии (Indeed `data-jk`) |
| `employer_name`  | TEXT     | NOT NULL                      | Название компании-работодателя        |
| `job_title`      | TEXT     | NOT NULL                      | Заголовок вакансии                    |
| `description`    | TEXT     |                               | Полный текст описания вакансии        |
| `job_apply_link` | TEXT     |                               | Прямая ссылка на вакансию             |
| `query`          | TEXT     |                               | Ключевое слово, по которому найдена   |
| `date_posted`    | TEXT     |                               | Дата публикации                       |
| `status`         | TEXT     | NOT NULL, DEFAULT `'new'`     | Статус: `new` / `processed` / `error` |
| `ingested_at`    | TEXT     | DEFAULT CURRENT_TIMESTAMP     | Дата и время загрузки                 |

### Таблица `enriched_leads`

| Колонка          | Тип      | Ограничения                  | Описание                                     |
|------------------|----------|-------------------------------|----------------------------------------------|
| `id`             | INTEGER  | PRIMARY KEY, AUTOINCREMENT    | Внутренний ID                                |
| `job_id`         | TEXT     | UNIQUE, NOT NULL, FK → jobs   | Связь с `jobs`                               |
| `company_name`   | TEXT     |                               | Компания (из LLM, может быть NULL)           |
| `pain_point`     | TEXT     | NOT NULL                      | Боль / рутина                                |
| `icebreaker`     | TEXT     | NOT NULL                      | Первое предложение cold email (≤15 слов)     |
| `enriched_at`    | TEXT     | DEFAULT CURRENT_TIMESTAMP     | Дата обогащения                              |

---

## 4. Конфигурация

### Файл `.env`

```
SCRAPER_API_KEY=your_scraperapi_key_here
OPENAI_API_KEY=your_openai_api_key_here
```

### Настраиваемые константы в `signal_ingestor.py`

```python
MAX_PAGES = 3           # макс. страниц пагинации
BATCH_DELAY = 3.0       # пауза (сек) между запросами
REQUEST_TIMEOUT = 65    # таймаут (сек), увеличен для premium+render
RENDER = True           # JS-рендеринг
PREMIUM = True          # Резидентные прокси (обязательно для Indeed)
COUNTRY_CODE = "us"     # Локализация Indeed
MAX_RETRIES = 3         # Попыток при 500/502/503/Timeout
RETRY_DELAY = 5.0       # Пауза (сек) между повторами
```

---

## 5. Инструкции по запуску

### 5.1 Установка зависимостей

```bash
pip install -r requirements.txt
```

### 5.2 Настройка ключей

1. Зарегистрируйтесь на [ScraperAPI](https://www.scraperapi.com/) и [OpenAI](https://platform.openai.com/).
2. Создайте `.env`:

```bash
cp .env.example .env
# Вставьте SCRAPER_API_KEY и OPENAI_API_KEY
```

### 5.3 Запуск

```bash
python signal_ingestor.py --test-junk  # Тестовый прогон: проверка валидации на мусоре (без траты кредитов)
python signal_ingestor.py              # Боевой сбор вакансий через ScraperAPI
python llm_brain.py                    # Обогащение через LLM
```

### 5.4 Проверка

```bash
sqlite3 leads.db "SELECT employer_name, job_title, status FROM jobs LIMIT 10;"
sqlite3 leads.db "SELECT company_name, pain_point, icebreaker FROM enriched_leads LIMIT 5;"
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
