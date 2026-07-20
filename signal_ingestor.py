"""
Signal Ingestor v3.1 — Модуль 1/4 системы Signal-Based Outbound.

Парсит свежие вакансии с www.indeed.com через ScraperAPI
(premium-прокси, ротация IP, обход Cloudflare, JS-рендеринг)
и сохраняет уникальные записи в SQLite (leads.db).
"""

from __future__ import annotations

import logging
import os
import re
import sqlite3
import sys
import time
from dataclasses import dataclass
from urllib.parse import quote_plus

import requests
from bs4 import BeautifulSoup, Tag
from dotenv import load_dotenv

# ---------------------------------------------------------------------------
# Конфигурация
# ---------------------------------------------------------------------------

load_dotenv()

SCRAPER_API_KEY: str | None = os.getenv("SCRAPER_API_KEY")
SCRAPER_API_URL: str = "http://api.scraperapi.com/"

INDEED_BASE: str = "https://www.indeed.com"
DB_PATH: str = "leads.db"

# Ключевые слова для поиска вакансий
SEARCH_QUERIES: list[str] = ["data entry", "AS400"]

# Пагинация — жёсткий лимит для контроля расхода кредитов
MAX_PAGES: int = 3

# Задержка между запросами (секунды) — контроль расхода кредитов ScraperAPI
BATCH_DELAY: float = 3.0

# Таймаут запроса (ScraperAPI с premium+render может отвечать долго)
REQUEST_TIMEOUT: int = 65

# JS-рендеринг (render=true стоит 5-10x дороже, но Indeed требует JS)
RENDER: bool = True

# Premium-прокси (резидентные IP, обязательно для Indeed)
PREMIUM: bool = True

# Локализация Indeed
COUNTRY_CODE: str = "us"

# Retry-механизм для серверных ошибок ScraperAPI (500/502/503) и таймаутов
MAX_RETRIES: int = 3
RETRY_DELAY: float = 5.0  # секунды между повторными попытками

# Anti-Enterprise Regex Blacklist (госструктуры, больницы, гиганты-корпорации и т.д.)
ANTI_ENTERPRISE_REGEX: re.Pattern = re.compile(
    r"(hospital|health|medical|clinic|gov|government|university|college|school|spacex|amazon|google|microsoft|meta|apple|netflix|boeing|lockheed|deloitte|accenture|pwc|kpmg|ey|police|county|state of)",
    re.IGNORECASE,
)

# ---------------------------------------------------------------------------
# Логирование
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Модель данных
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class JobRecord:
    """Одна вакансия, приведённая к внутреннему формату."""

    job_id: str
    employer_name: str
    job_title: str
    description: str
    job_apply_link: str
    query: str
    date_posted: str


# ---------------------------------------------------------------------------
# Утилиты
# ---------------------------------------------------------------------------


def _ensure_api_key() -> str:
    """Проверяет наличие API-ключа ScraperAPI."""
    if not SCRAPER_API_KEY:
        logger.critical(
            "SCRAPER_API_KEY не найден. Создайте файл .env по примеру .env.example"
        )
        sys.exit(1)
    return SCRAPER_API_KEY


def _batch_pause() -> None:
    """Пауза между запросами для контроля расхода кредитов."""
    logger.info(
        "⏳ Пауза %.1f сек между запросами (контроль кредитов)...",
        BATCH_DELAY,
    )
    time.sleep(BATCH_DELAY)


# ---------------------------------------------------------------------------
# Работа с базой данных
# ---------------------------------------------------------------------------


def init_db(db_path: str = DB_PATH) -> sqlite3.Connection:
    """Создаёт/открывает SQLite базу и гарантирует наличие таблицы jobs."""
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS jobs (
            id              INTEGER PRIMARY KEY AUTOINCREMENT,
            job_id          TEXT    UNIQUE NOT NULL,
            employer_name   TEXT    NOT NULL,
            job_title       TEXT    NOT NULL,
            description     TEXT,
            job_apply_link  TEXT,
            query           TEXT,
            date_posted     TEXT,
            status          TEXT    NOT NULL DEFAULT 'new',
            ingested_at     TEXT    DEFAULT (datetime('now'))
        );
        """
    )
    conn.commit()
    logger.info("База данных '%s' готова.", db_path)
    return conn


def job_exists(conn: sqlite3.Connection, job_id: str) -> bool:
    """Проверяет, есть ли вакансия в базе (для экономии кредитов)."""
    row = conn.execute(
        "SELECT 1 FROM jobs WHERE job_id = ?", (job_id,)
    ).fetchone()
    return row is not None


def save_jobs(conn: sqlite3.Connection, jobs: list[JobRecord]) -> int:
    """
    Сохраняет список вакансий в базу, пропуская дубликаты.

    Returns:
        Количество реально вставленных (новых) записей.
    """
    inserted = 0
    for job in jobs:
        try:
            conn.execute(
                """
                INSERT OR IGNORE INTO jobs
                    (job_id, employer_name, job_title, description,
                     job_apply_link, query, date_posted)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    job.job_id,
                    job.employer_name,
                    job.job_title,
                    job.description,
                    job.job_apply_link,
                    job.query,
                    job.date_posted,
                ),
            )
            if conn.execute("SELECT changes()").fetchone()[0] > 0:
                inserted += 1
        except sqlite3.Error as exc:
            logger.error("Ошибка записи job_id=%s: %s", job.job_id, exc)

    conn.commit()
    return inserted


# ---------------------------------------------------------------------------
# HTTP-запросы через ScraperAPI
# ---------------------------------------------------------------------------


def _fetch_via_scraper(target_url: str, api_key: str, render_js: bool = RENDER) -> BeautifulSoup | None:
    """

    Загружает целевую страницу через ScraperAPI с механизмом повторных попыток.

    ScraperAPI берёт на себя:
    - Ротацию IP-адресов (premium = резидентные прокси)
    - Обход Cloudflare / captcha
    - JS-рендеринг (при render=true)

    Retry-логика:
    - При 500/502/503 или Timeout — ждём RETRY_DELAY и пробуем снова.
    - Максимум MAX_RETRIES попыток.
    - При 403/429 — критическая ошибка (кредиты/лимиты), выход.
    - После исчерпания попыток — ERROR, переход к следующему элементу.

    Returns:
        BeautifulSoup объект или None при ошибке.
    """


    params: dict[str, str] = {
        "api_key": api_key,
        "url": target_url,
        "country_code": COUNTRY_CODE,
    }

    # Гибкое управление рендерингом для экономии кредитов
    if render_js:
        params["render"] = "true"
    else:
        params["render"] = "false"

    if PREMIUM:
        params["premium"] = "true"

    retryable_codes = {500, 502, 503}

    for attempt in range(1, MAX_RETRIES + 1):
        logger.info(
            "ScraperAPI → %s (попытка %d/%d, JS=%s)",
            target_url,
            attempt,
            MAX_RETRIES,
            render_js
        )

        try:
            response = requests.get(
                SCRAPER_API_URL,
                params=params,
                timeout=REQUEST_TIMEOUT,
            )
        except requests.exceptions.Timeout:
            logger.warning(
                "Таймаут (%d сек), попытка %d/%d для %s.",
                REQUEST_TIMEOUT,
                attempt,
                MAX_RETRIES,
                target_url,
            )
            if attempt < MAX_RETRIES:
                logger.info("⏳ Ожидание %.0f сек перед повтором...", RETRY_DELAY)
                time.sleep(RETRY_DELAY)
                continue
            logger.error(
                "Все %d попыток исчерпаны (таймаут) для %s. Пропускаем.",
                MAX_RETRIES,
                target_url,
            )
            return None
        except requests.exceptions.ConnectionError:
            logger.error("Нет соединения с ScraperAPI. Проверьте интернет-подключение.")
            return None
        except requests.exceptions.RequestException as exc:
            logger.error("Ошибка запроса через ScraperAPI: %s", exc)
            return None

        # --- Критические ошибки ---
        if response.status_code == 403:
            logger.critical("🚫 403 — кредиты исчерпаны или доступ закрыт.")
            sys.exit(1)

        if response.status_code == 429:
            logger.critical("🚫 429 — превышен rate limit. Увеличьте BATCH_DELAY.")
            sys.exit(1)

        # --- Ретраим серверные ошибки (500/502/503) ---
        if response.status_code in retryable_codes:
            logger.warning(
                "ScraperAPI вернул %d, попытка %d/%d для %s.",
                response.status_code,
                attempt,
                MAX_RETRIES,
                target_url,
            )
            if attempt < MAX_RETRIES:
                logger.info("⏳ Ожидание %.0f сек перед повтором...", RETRY_DELAY)
                time.sleep(RETRY_DELAY)
                continue
            logger.error(
                "Все %d попыток исчерпаны (HTTP %d) для %s. Пропускаем.",
                MAX_RETRIES,
                response.status_code,
                target_url,
            )
            return None

        if response.status_code != 200:
            logger.error(
                "Неожиданный HTTP %d от ScraperAPI для %s. Пропускаем.",
                response.status_code,
                target_url,
            )
            return None

        soup = BeautifulSoup(response.text, "html.parser")
        return soup

    return None

# ---------------------------------------------------------------------------
# Парсинг Indeed (Чистый парсинг без валидации)
# ---------------------------------------------------------------------------


def _extract_job_cards(soup: BeautifulSoup) -> list[Tag]:
    """
    Ищет карточки вакансий в HTML выдачи Indeed (без фильтрации).
    """
    cards: list[Tag] = []

    # Стратегия 1: элементы с data-jk
    elements_with_jk = soup.find_all(attrs={"data-jk": True})
    if elements_with_jk:
        cards.extend(elements_with_jk)

    # Стратегия 2: элементы с классом card, jobsearch-SerpJobCard или ссылки jcs-JobTitle
    other_cards = soup.find_all(class_=re.compile(r"(^|\s)(card|jobsearch-SerpJobCard|result)(\s|$)", re.I))
    for c in other_cards:
        if c not in cards:
            cards.append(c)

    title_links = soup.find_all("a", class_=re.compile(r"jcs-JobTitle", re.I))
    for link in title_links:
        parent = link.find_parent(["div", "li", "td"])
        if parent and parent not in cards:
            cards.append(parent)

    return cards


def _parse_card(card: Tag) -> dict[str, str]:
    """
    Извлекает данные из одной карточки вакансии (чистый парсинг, без отсеивания и валидации).
    """
    # --- Job ID ---
    job_id: str = ""

    if card.get("data-jk"):
        job_id = card["data-jk"]
    else:
        jk_el = card.find(attrs={"data-jk": True})
        if jk_el:
            job_id = jk_el["data-jk"]

    if not job_id:
        link = card.find("a", href=re.compile(r"jk=", re.I))
        if link:
            match = re.search(r"jk=([a-f0-9]+)", link["href"], re.I)
            if match:
                job_id = match.group(1)

    if not job_id:
        job_id = f"raw_id_{str(abs(hash(str(card))))[:8]}"

    # --- Job Title ---
    title: str = ""

    title_el = card.find(
        "a", class_=re.compile(r"(jobTitle|jcs-JobTitle)", re.I)
    )
    if title_el:
        span = title_el.find("span")
        title = (span.get_text(strip=True) if span
                 else title_el.get_text(strip=True))
    else:
        title_span = card.find(
            "span", id=re.compile(r"jobTitle", re.I)
        ) or card.find(
            "span", class_=re.compile(r"jobTitle", re.I)
        )
        if title_span:
            title = title_span.get_text(strip=True)
        else:
            h2 = card.find("h2")
            if h2:
                title = h2.get_text(strip=True)

    # --- Company Name ---
    company: str = ""

    company_selectors = [
        card.find(attrs={"data-testid": "company-name"}),
        card.find(class_=re.compile(r"(^|\s)companyName(\s|$)", re.I)),
        card.find("a", class_=re.compile(r"company", re.I)),
        card.find(attrs={"class": re.compile(r"company", re.I)}),
    ]

    for el in company_selectors:
        if el:
            company = el.get_text(strip=True)
            if company:
                break

    return {
        "job_id": str(job_id).strip(),
        "job_title": str(title).strip(),
        "employer_name": str(company).strip(),
    }


def _fetch_job_description(job_id: str, query: str, api_key: str) -> str | None:
    """
    Загружает описание вакансии через ScraperAPI используя VJK Trick.

    Вместо прямого запроса к /viewjob (который Cloudflare блокирует с HTTP 500),
    запрашиваем стандартную страницу поисковой выдачи с параметром &vjk={job_id}.
    Indeed автоматически раскрывает описание этой вакансии в правой панели.
    JS-рендеринг включён (render_js=True), т.к. панель описания рендерится на клиенте.

    Args:
        job_id: Уникальный идентификатор вакансии (data-jk).
        query: Исходный поисковый запрос (для формирования URL выдачи).
        api_key: Ключ ScraperAPI.

    Returns:
        Текст описания, пустую строку если описание не найдено, или None при ошибке сети/API.
    """
    encoded_query = quote_plus(query)
    target_url = f"{INDEED_BASE}/jobs?q={encoded_query}&vjk={job_id}"

    _batch_pause()
    # VJK Trick: запрашиваем поисковую выдачу с JS-рендерингом.
    # Indeed откроет описание в правой панели, Cloudflare пропустит запрос.
    soup = _fetch_via_scraper(target_url, api_key, render_js=True)

    if not soup:
        return None  # Явный сигнал об ошибке сети/ScraperAPI

    # Основной контейнер описания и фоллбеки (правая панель VJK)
    desc_selectors = [
        soup.find("div", id="jobDescriptionText"),
        soup.find(class_=re.compile(r"(^|\s)jobsearch-JobComponent-description(\s|$)", re.I)),
        soup.find(class_=re.compile(r"(^|\s)jobsearch-BodyContainer(\s|$)", re.I)),
        soup.find("div", class_=re.compile(r"jobsearch-jobDescriptionText", re.I)),
        soup.find("div", class_=re.compile(r"jobDescription", re.I)),
    ]

    for desc_el in desc_selectors:
        if desc_el:
            text = desc_el.get_text(separator="\n", strip=True)
            if text:
                return text

    logger.warning("Не удалось найти описание для job_id=%s через VJK. (Возможно, изменилась вёрстка)", job_id)
    return ""


def scrape_search_page(
    query: str, start: int, api_key: str
) -> list[dict[str, str]]:
    """
    Парсит одну страницу поисковой выдачи Indeed через ScraperAPI.

    Args:
        query: Ключевое слово для поиска.
        start: Смещение пагинации (0, 10, 20...).
        api_key: Ключ ScraperAPI.

    Returns:
        Список словарей с данными карточек.
    """
    encoded_query = quote_plus(query)
    target_url = (
        f"{INDEED_BASE}/jobs?q={encoded_query}&sort=date&start={start}"
    )

    logger.info("--- Страница start=%d для '%s' ---", start, query)
    soup = _fetch_via_scraper(target_url, api_key)
    if not soup:
        return []

    cards = _extract_job_cards(soup)
    if not cards:
        logger.warning(
            "Карточки вакансий не найдены (start=%d). "
            "Конец выдачи или изменилась вёрстка Indeed.",
            start,
        )
        return []

    logger.info("Найдено %d карточек на странице.", len(cards))

    results: list[dict[str, str]] = []
    for card in cards:
        parsed = _parse_card(card)
        if parsed:
            results.append(parsed)

    logger.info(
        "Извлечено %d валидных карточек из %d.", len(results), len(cards)
    )
    return results


def scrape_query(
        query: str, api_key: str, conn: sqlite3.Connection
) -> list[JobRecord]:
    """
    Полный цикл парсинга для одного ключевого слова.
    Включает Circuit Breaker для экстренной остановки при сбоях API.
    """
    all_cards: list[dict[str, str]] = []

    for page in range(MAX_PAGES):
        start = page * 10
        cards = scrape_search_page(query, start=start, api_key=api_key)

        if not cards:
            logger.info("Больше нет результатов, завершаем пагинацию.")
            break

        all_cards.extend(cards)
        if page < MAX_PAGES - 1:
            _batch_pause()

    if not all_cards:
        return []

    new_cards: list[dict[str, str]] = []
    for card_data in all_cards:
        if job_exists(conn, card_data["job_id"]):
            logger.info(
                "  ⏭ job_id=%s уже в базе, пропуск загрузки описания.",
                card_data["job_id"],
            )
        else:
            new_cards.append(card_data)

    if not new_cards:
        logger.info("Все %d вакансий для '%s' уже в базе.", len(all_cards), query)
        return []

    logger.info(
        "Новых карточек для '%s': %d из %d. Загружаем описания...",
        query,
        len(new_cards),
        len(all_cards),
    )

    jobs: list[JobRecord] = []
    consecutive_errors = 0  # Счётчик для Circuit Breaker

    for i, card_data in enumerate(new_cards, start=1):
        # --- Circuit Breaker ---
        if consecutive_errors >= 5:
            logger.critical(
                "🚨 Circuit Breaker сработал: 5 ошибок API подряд. "
                "Прерываем сбор описаний для запроса '%s', чтобы не жечь кредиты.", query
            )
            break

        logger.info(
            "  [%d/%d] Описание: %s — %s",
            i,
            len(new_cards),
            card_data["employer_name"],
            card_data["job_title"],
        )

        description = _fetch_job_description(card_data["job_id"], query, api_key)

        # Если API отвалился с 500-й ошибкой или таймаутом
        if description is None:
            consecutive_errors += 1
            logger.warning("⚠️ Ошибка сети/API для %s. Ошибок подряд: %d/5", card_data["job_id"], consecutive_errors)
            continue  # Пропускаем, вакансия останется неспрасенной и подхватится в следующий раз

        # Успешный запрос (даже если само описание пустое "") - сбрасываем счетчик
        consecutive_errors = 0

        job = JobRecord(
            job_id=card_data["job_id"],
            employer_name=card_data["employer_name"],
            job_title=card_data["job_title"],
            description=description,
            job_apply_link=f"{INDEED_BASE}/viewjob?jk={card_data['job_id']}",
            query=query,
            date_posted="",
        )
        jobs.append(job)

    return jobs


# ---------------------------------------------------------------------------
# Точка входа
# ---------------------------------------------------------------------------


def _run_test_junk() -> None:
    """
    Тестовый режим (--test-junk): инспекция каждой найденной карточки со всевозможным мусором
    БЕЗ ЗАПИСИ В БД. Показывает сырую структуру и результат валидации для каждого элемента.
    """
    logger.info("=" * 70)
    logger.info("🧪 ЗАПУСК ТЕСТОВОЙ ИНСПЕКЦИИ КАРТОЧЕК (--test-junk)")
    logger.info("Режим: БЕЗ ЗАПИСИ В БД. Полный анализ каждого найденного HTML-элемента.")
    logger.info("=" * 70)

    mock_html = """
    <div class="jobsearch-ResultsList">
        <!-- 1. Мусор без data-jk (отсутствует ID), но есть класс заголовка -->
        <div class="card">
            <a class="jcs-JobTitle"><span>Data Scientist</span></a>
            <span data-testid="company-name">Google</span>
        </div>
        <!-- 2. Мусор без компании (анонимная вакансия/реклама) -->
        <div class="card" data-jk="junk_no_comp_001">
            <h2 class="jobTitle"><span>Python Developer</span></h2>
        </div>
        <!-- 3. Мусор без названия вакансии -->
        <div class="card" data-jk="junk_no_title_002">
            <span data-testid="company-name">Microsoft</span>
        </div>
        <!-- 4. Мусор с пустой компанией (только пробелы) -->
        <div class="card" data-jk="junk_empty_comp_003">
            <h2 class="jobTitle"><span>Backend Engineer</span></h2>
            <span data-testid="company-name">   </span>
        </div>
        <!-- 5. Валидная по структуре, но с пустым описанием -->
        <div class="card" data-jk="junk_empty_desc_004">
            <h2 class="jobTitle"><span>AS400 Legacy Operator</span></h2>
            <span data-testid="company-name">OldSchool Bank</span>
        </div>
        <!-- 6. Абсолютно валидная карточка -->
        <div class="card" data-jk="valid_lead_999">
            <h2 class="jobTitle"><span>Data Entry Automation Specialist</span></h2>
            <span data-testid="company-name">Modern B2B Sales Corp</span>
        </div>
    </div>
    """
    soup = BeautifulSoup(mock_html, "html.parser")
    cards = _extract_job_cards(soup)
    logger.info("Найдено карточек в HTML (через _extract_job_cards): %d", len(cards))
    logger.info("-" * 70)

    for i, card in enumerate(cards, 1):
        # Извлекаем сырые атрибуты для наглядности
        raw_id = card.get("data-jk", "НЕТ (атрибут data-jk отсутствует)")
        raw_text = card.get_text(separator=" ", strip=True)[:60]

        logger.info("🔍 [Карточка #%d] Сырой ID: %s | Текст: '%s...'", i, raw_id, raw_text)

        parsed = _parse_card(card)
        logger.info(
            "   📦 ЧИСТЫЙ ПАРСИНГ (БЕЗ ВАЛИДАЦИИ): ID='%s' | Компания='%s' | Должность='%s'",
            parsed["job_id"],
            parsed["employer_name"],
            parsed["job_title"],
        )
        logger.info("-" * 70)

    logger.info("ИТОГО ПО ТЕСТОВОЙ ИНСПЕКЦИИ (ЧИСТЫЙ ПАРСИНГ):")
    logger.info("  Всего найдено карточек: %d", len(cards))
    logger.info("  📦 Извлечено записей: %d (100%%, валидация отключена)", len(cards))
    logger.info("💾 ВНИМАНИЕ: Запись в БД (leads.db) отключена — база данных не затронута!")
    logger.info("=" * 70)


def ingest_cards_only(api_key: str, conn: sqlite3.Connection) -> None:
    """
    Phase 1: Парсинг только карточек поисковой выдачи (без загрузки описаний).

    Логика:
    - Проходим по всем SEARCH_QUERIES и страницам пагинации.
    - Извлекаем базовые данные (job_id, job_title, employer_name).
    - Проверяем employer_name (и job_title) по Anti-Enterprise Regex (ANTI_ENTERPRISE_REGEX).
    - При совпадении с блеклистом → stream insert со status = 'junk_b2c'.
    - При прохождении блеклиста → stream insert со status = 'card_fetched'.
    - Оборачиваем в try...except KeyboardInterrupt для безопасного выхода по Ctrl+C.
    - НЕ вызываем _fetch_job_description (экономия кредитов ScraperAPI).
    """
    logger.info("=" * 70)
    logger.info("🚀 ЗАПУСК ФАЗЫ 1: Сбор карточек без описаний (--phase1)")
    logger.info("=" * 70)

    total_fetched = 0
    total_rejected = 0
    total_skipped = 0

    try:
        for query in SEARCH_QUERIES:
            logger.info("\n🔍 Поиск (Фаза 1): '%s'", query)

            for page in range(MAX_PAGES):
                start = page * 10
                cards = scrape_search_page(query, start=start, api_key=api_key)

                if not cards:
                    logger.info("Больше нет результатов для '%s', завершаем пагинацию.", query)
                    break

                for card_data in cards:
                    job_id = card_data["job_id"]
                    employer = card_data["employer_name"]
                    title = card_data["job_title"]

                    if job_exists(conn, job_id):
                        total_skipped += 1
                        continue

                    # Проверка Anti-Enterprise Regex (госструктуры, больницы, B2C, гиганты)
                    is_blacklisted = bool(
                        ANTI_ENTERPRISE_REGEX.search(employer) or ANTI_ENTERPRISE_REGEX.search(title)
                    )
                    status = "junk_b2c" if is_blacklisted else "card_fetched"

                    if is_blacklisted:
                        logger.warning("  🚫 Отклонено блеклистом (status='%s'): %s — %s", status, employer, title)
                        total_rejected += 1
                    else:
                        logger.info("  ✅ Сохранено (status='%s'): %s — %s", status, employer, title)
                        total_fetched += 1

                    # Streaming insert прямо в базу
                    try:
                        conn.execute(
                            """
                            INSERT OR IGNORE INTO jobs
                                (job_id, employer_name, job_title, description,
                                 job_apply_link, query, date_posted, status)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            (
                                job_id,
                                employer,
                                title,
                                "",  # Описание пустое до Фазы 2
                                f"{INDEED_BASE}/viewjob?jk={job_id}",
                                query,
                                "",
                                status,
                            ),
                        )
                        conn.commit()
                    except sqlite3.Error as exc:
                        logger.error("Ошибка записи job_id=%s: %s", job_id, exc)

                if page < MAX_PAGES - 1:
                    _batch_pause()

    except KeyboardInterrupt:
        logger.warning("\n🛑 Прервано пользователем (Ctrl+C) во время Фазы 1! Сохраняем текущий прогресс...")
    finally:
        logger.info("-" * 70)
        logger.info(
            "ИТОГО ФАЗА 1: Сохранено карточек (%s): %d | Отклонено блеклистом (%s): %d | Пропущено дубликатов: %d",
            "card_fetched", total_fetched, "junk_b2c", total_rejected, total_skipped
        )


def fetch_descriptions_for_approved(api_key: str, conn: sqlite3.Connection) -> None:
    """
    Phase 2: Загрузка тяжелых HTML-описаний только для одобренных карточек.

    Логика:
    - Выбираем из БД записи со status = 'card_approved' (одобренные внешним LLM-скриптом).
    - Оборачиваем цикл в try...except KeyboardInterrupt для корректного выхода по Ctrl+C.
    - Вызываем _fetch_job_description с VJK Trick и render_js=True.
    - Мгновенно обновляем запись в БД со status = 'desc_fetched' и делаем conn.commit().
    """
    logger.info("=" * 70)
    logger.info("🚀 ЗАПУСК ФАЗЫ 2: Загрузка описаний для одобренных карточек (--phase2)")
    logger.info("=" * 70)

    conn.row_factory = sqlite3.Row
    cursor = conn.execute(
        """
        SELECT job_id, query, employer_name, job_title
        FROM jobs
        WHERE status = 'card_approved'
        ORDER BY ingested_at ASC
        """
    )
    rows = [dict(r) for r in cursor.fetchall()]
    conn.row_factory = None

    if not rows:
        logger.info("Нет записей со status='card_approved' для загрузки описаний. Завершение.")
        return

    logger.info("Найдено %d одобренных карточек (status='card_approved') для загрузки описаний.", len(rows))

    processed = 0
    errors = 0

    try:
        for i, row in enumerate(rows, start=1):
            job_id = row["job_id"]
            query = row["query"] or ""
            employer = row["employer_name"]
            title = row["job_title"]

            logger.info(
                "[%d/%d] Загрузка описания VJK для %s — %s (job_id=%s)",
                i, len(rows), employer, title, job_id
            )

            description = _fetch_job_description(job_id, query, api_key)

            if description is None:
                errors += 1
                logger.warning("  ⚠️ Ошибка сети/API для job_id=%s. Пропускаем.", job_id)
                continue

            # Streaming update со status = 'desc_fetched'
            conn.execute(
                """
                UPDATE jobs
                SET description = ?, status = 'desc_fetched'
                WHERE job_id = ?
                """,
                (description, job_id),
            )
            conn.commit()
            processed += 1
            logger.info("  ✅ Описание сохранено (status='desc_fetched'). Длина: %d симв.", len(description))

            if i < len(rows):
                _batch_pause()

    except KeyboardInterrupt:
        logger.warning("\n🛑 Прервано пользователем (Ctrl+C) во время Фазы 2! Сохраняем текущий прогресс...")
    finally:
        logger.info("-" * 70)
        logger.info("ИТОГО ФАЗА 2: Успешно загружено описаний: %d | Ошибок: %d | Всего в очереди было: %d", processed, errors, len(rows))


def main() -> None:
    """Основной цикл или выбор фазы через CLI аргументы (--phase1 / --phase2)."""
    logger.info("=" * 60)
    logger.info("Signal Ingestor v3.2 запущен (ScraperAPI Premium + Indeed)")
    logger.info("=" * 60)
    logger.info(
        "Конфигурация: premium=%s, render=%s, country=%s, "
        "timeout=%d сек, batch_delay=%.1f сек, max_pages=%d, retries=%d",
        PREMIUM,
        RENDER,
        COUNTRY_CODE,
        REQUEST_TIMEOUT,
        BATCH_DELAY,
        MAX_PAGES,
        MAX_RETRIES,
    )

    if "--test-junk" in sys.argv:
        _run_test_junk()
        return

    dry_run = "--dry-run" in sys.argv or "--inspect" in sys.argv
    if dry_run:
        logger.info("⚡ Включён режим ИНСПЕКЦИИ БЕЗ ЗАПИСИ В БД (--dry-run / --inspect)")

    api_key = _ensure_api_key()
    conn = init_db()

    try:
        if "--phase1" in sys.argv:
            ingest_cards_only(api_key, conn)
            return

        if "--phase2" in sys.argv:
            fetch_descriptions_for_approved(api_key, conn)
            return

        # Если не указаны фазы и не dry_run, запускаем полный цикл (legacy)
        total_new = 0
        total_skipped = 0

        for query in SEARCH_QUERIES:
            logger.info("\n🔍 Поиск: '%s'", query)
            jobs = scrape_query(query, api_key, conn)

            if not jobs:
                logger.warning("Нет новых результатов для '%s'.", query)
                continue

            if dry_run:
                logger.info("--- ИНСПЕКЦИЯ (%d валидных вакансий, без сохранения в БД) ---", len(jobs))
                for idx, job in enumerate(jobs, 1):
                    logger.info(
                        "   [%d] ID: %s | Компания: %s | Должность: %s | Длина описания: %d",
                        idx,
                        job.job_id,
                        job.employer_name,
                        job.job_title,
                        len(job.description),
                    )
                continue

            new_count = save_jobs(conn, jobs)
            skipped = len(jobs) - new_count
            total_new += new_count
            total_skipped += skipped

            logger.info(
                "  → '%s': %d новых, %d дубликатов пропущено.",
                query,
                new_count,
                skipped,
            )
        if not dry_run:
            logger.info(
                "Итого: %d новых вакансий сохранено, %d дубликатов пропущено.",
                total_new,
                total_skipped,
            )
        else:
            logger.info("Режим инспекции завершён. База данных не изменялась.")
    finally:
        conn.close()
    logger.info("Signal Ingestor v3.1 завершён.")


if __name__ == "__main__":
    main()
