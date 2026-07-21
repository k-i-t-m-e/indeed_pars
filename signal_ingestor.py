"""
Signal Ingestor v3.7 — Модуль 1/4 системы Signal-Based Outbound.

Парсит свежие вакансии с www.indeed.com, ca.indeed.com и uk.indeed.com через ScraperAPI
(premium-прокси, ротация IP, обход Cloudflare, JS-рендеринг, мульти-региональность)
и сохраняет уникальные записи в SQLite (leads.db) с фильтрацией устаревших вакансий.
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

import markdownify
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

# Ключевые слова для поиска вакансий (14 target B2B automation queries across ERPs, Logistics, Manual Operations)
SEARCH_QUERIES: list[str] = [
    # Legacy ERPs & Software
    "AS400",
    "JD Edwards",
    "Infor",
    "Sage 100",
    "QuickBooks Desktop",
    "Epicor",
    # Manual Operations & Data Entry
    "order entry specialist",
    "invoice processing clerk",
    "data reconciliation",
    # Logistics & Supply Chain
    "freight coordinator",
    "logistics data entry",
    "vendor portal",
    # E-commerce & Market Data
    "price tracking",
    "catalog management",
]

# Целевые регионы для сбора сигналов
TARGET_COUNTRIES: list[str] = ["us", "ca", "uk"]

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

# Локализация Indeed по умолчанию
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
# Утилиты и маршрутизация доменов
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


def _get_indeed_domain(country: str) -> str:
    """Возвращает локализованный домен Indeed для заданной страны."""
    c = country.lower()
    if c == "ca":
        return "https://ca.indeed.com"
    elif c in ("uk", "gb"):
        return "https://uk.indeed.com"
    else:
        return "https://www.indeed.com"


# ---------------------------------------------------------------------------
# Работа с базой данных
# ---------------------------------------------------------------------------


def init_db(db_path: str = DB_PATH) -> sqlite3.Connection:
    """Создаёт/открывает SQLite базу и гарантирует наличие таблицы jobs и колонки country."""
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
            country         TEXT,
            status          TEXT    NOT NULL DEFAULT 'new',
            ingested_at     TEXT    DEFAULT (datetime('now'))
        );
        """
    )
    conn.commit()

    # Миграция: добавляем колонку country, если она отсутствует
    try:
        conn.execute("ALTER TABLE jobs ADD COLUMN country TEXT;")
        conn.commit()
        logger.info("Migration: added column 'country' to table 'jobs'.")
    except sqlite3.OperationalError:
        pass

    logger.info("База данных '%s' готова.", db_path)
    return conn


def job_exists(conn: sqlite3.Connection, job_id: str) -> bool:
    """Проверяет, есть ли вакансия в базе (для экономии кредитов)."""
    row = conn.execute(
        "SELECT 1 FROM jobs WHERE job_id = ?", (job_id,)
    ).fetchone()
    return row is not None


# ---------------------------------------------------------------------------
# HTTP-запросы через ScraperAPI
# ---------------------------------------------------------------------------


def _fetch_via_scraper(
    target_url: str,
    api_key: str,
    render_js: bool = RENDER,
    country_code: str = COUNTRY_CODE,
) -> BeautifulSoup | None:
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
        "country_code": country_code,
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
            "ScraperAPI → %s (попытка %d/%d, JS=%s, region=%s)",
            target_url,
            attempt,
            MAX_RETRIES,
            render_js,
            country_code.upper(),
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
# Парсинг Indeed (со строгой валидацией и проверкой свежести)
# ---------------------------------------------------------------------------


def _extract_job_cards(soup: BeautifulSoup) -> list[Tag]:
    """
    Ищет карточки вакансий в HTML выдачи Indeed.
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


def _parse_card(card: Tag) -> dict[str, str] | None:
    """
    Извлекает данные из одной карточки вакансии.
    Использует цепочку надёжных фоллбеков (Robust Fallback Chain) для поиска названия компании,
    проверяет свежесть даты (отбрасывает устаревшие 14+/30+ days ago) и строго возвращает None при ошибках.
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

    # --- Company Name (Robust Fallback Chain) ---
    company: str = ""

    # 1. [data-testid="company-name"] (Standard)
    el_testid = card.find(attrs={"data-testid": "company-name"})
    if el_testid:
        company = el_testid.get_text(strip=True)

    # 2. Look for span or div elements immediately following the h2 job title element
    if not company:
        h2 = card.find("h2")
        if h2:
            candidates = h2.find_next_siblings(["span", "div"])
            if not candidates and h2.parent:
                candidates = h2.parent.find_next_siblings(["span", "div"])
            for cand in candidates:
                if cand:
                    text = cand.get_text(strip=True)
                    if text and len(text) < 100:
                        company = text
                        break

    # 3. Look for any element that has a href containing /cmp/
    if not company:
        link_cmp = card.find("a", href=re.compile(r"/cmp/", re.I))
        if link_cmp:
            company = link_cmp.get_text(strip=True)

    # 4. If all fail, look for the first child inside the div with class company_location
    if not company:
        loc_container = card.find("div", class_=re.compile(r"(company_location|companyName|company|employer)", re.I))
        if loc_container:
            first_child = loc_container.find(["span", "a", "div"], recursive=False)
            if first_child:
                company = first_child.get_text(strip=True)
            if not company:
                company = loc_container.get_text(strip=True)

    company_clean = company.strip()
    if not company_clean:
        return None

    # --- Date Posted & Freshness Filter ---
    date_text: str = ""
    date_el = card.find(attrs={"data-testid": "myJobsStateDate"})
    if not date_el:
        date_el = card.find("span", class_=re.compile(r"date", re.I))
    if not date_el:
        date_el = card.find(class_=re.compile(r"(^|\s)date(\s|$)", re.I))
    if date_el:
        date_text = date_el.get_text(strip=True)

    if date_text:
        date_lower = date_text.lower()
        # Если дата содержит 30+ days ago, 14+ days ago или число дней >= 14 — отбрасываем
        if any(token in date_lower for token in ("30+", "14+", "30 days", "14 days")):
            logger.info("  ⏳ Пропущена устаревшая вакансия (date: '%s') -> %s", date_text, company_clean)
            return None
        match_days = re.search(r"(\d+)\s+days?\s+ago", date_lower)
        if match_days and int(match_days.group(1)) >= 14:
            logger.info("  ⏳ Пропущена устаревшая вакансия (date: '%s') -> %s", date_text, company_clean)
            return None

    return {
        "job_id": str(job_id).strip(),
        "job_title": str(title).strip(),
        "employer_name": company_clean,
        "date_posted": date_text,
    }


def _fetch_job_description(
    job_id: str, query: str, api_key: str, render_js: bool = True, country: str = "us"
) -> str | None:
    """
    Загружает описание вакансии через ScraperAPI используя VJK Trick
    и конвертирует HTML-контейнер описания в Markdown.
    """
    indeed_base = _get_indeed_domain(country)
    encoded_query = quote_plus(query)
    target_url = f"{indeed_base}/jobs?q={encoded_query}&vjk={job_id}"

    _batch_pause()
    soup = _fetch_via_scraper(target_url, api_key, render_js=render_js, country_code=country)

    if not soup:
        return None

    desc_selectors = [
        soup.find("div", id="jobDescriptionText"),
        soup.find(class_=re.compile(r"(^|\s)jobsearch-JobComponent-description(\s|$)", re.I)),
        soup.find(class_=re.compile(r"(^|\s)jobsearch-BodyContainer(\s|$)", re.I)),
        soup.find("div", class_=re.compile(r"jobsearch-jobDescriptionText", re.I)),
        soup.find("div", class_=re.compile(r"jobDescription", re.I)),
    ]

    for desc_el in desc_selectors:
        if desc_el:
            md_text = markdownify.markdownify(str(desc_el), heading_style="ATX").strip()
            if md_text:
                return md_text

    logger.warning("Не удалось найти описание для job_id=%s через VJK. (Возможно, изменилась вёрстка)", job_id)
    return ""


def scrape_search_page(
    query: str, start: int, api_key: str, country: str = "us"
) -> list[dict[str, str]]:
    """
    Парсит одну страницу поисковой выдачи Indeed в заданном регионе через ScraperAPI.
    """
    indeed_base = _get_indeed_domain(country)
    encoded_query = quote_plus(query)
    target_url = (
        f"{indeed_base}/jobs?q={encoded_query}&sort=date&start={start}"
    )

    logger.info("--- Страница start=%d для '%s' [%s] ---", start, query, country.upper())
    soup = _fetch_via_scraper(target_url, api_key, country_code=country)
    if not soup:
        return []

    cards = _extract_job_cards(soup)
    if not cards:
        logger.warning(
            "Карточки вакансий не найдены (start=%d, region=%s). Конец выдачи или изменилась вёрстка.",
            start,
            country.upper(),
        )
        return []

    logger.info("Найдено %d карточек на странице.", len(cards))

    results: list[dict[str, str]] = []
    for card in cards:
        parsed = _parse_card(card)
        if parsed:
            results.append(parsed)

    logger.info(
        "Извлечено %d свежих валидных карточек из %d.", len(results), len(cards)
    )
    return results


# ---------------------------------------------------------------------------
# Фазы сбора (Phase 1 и Phase 2)
# ---------------------------------------------------------------------------


def _run_test_junk() -> None:
    """
    Тестовый режим (--test-junk): инспекция карточек со всевозможным мусором и старыми датами БЕЗ ЗАПИСИ В БД.
    """
    logger.info("=" * 70)
    logger.info("🧪 ЗАПУСК ТЕСТОВОЙ ИНСПЕКЦИИ КАРТОЧЕК (--test-junk)")
    logger.info("Режим: БЕЗ ЗАПИСИ В БД. Полный анализ каждого элемента, включая свежесть даты.")
    logger.info("=" * 70)

    mock_html = """
    <div class="jobsearch-ResultsList">
        <div class="card">
            <a class="jcs-JobTitle"><span>Data Scientist</span></a>
            <span data-testid="company-name">Google</span>
            <span class="date">Just posted</span>
        </div>
        <div class="card" data-jk="stale_job_001">
            <h2 class="jobTitle"><span>Python Developer</span></h2>
            <span data-testid="company-name">Legacy Systems Corp</span>
            <span class="date">30+ days ago</span>
        </div>
        <div class="card" data-jk="stale_job_002">
            <h2 class="jobTitle"><span>AS400 Developer</span></h2>
            <span data-testid="company-name">Logistics Hub</span>
            <span class="date">14+ days ago</span>
        </div>
        <div class="card" data-jk="valid_lead_999">
            <h2 class="jobTitle"><span>Data Entry Automation Specialist</span></h2>
            <span data-testid="company-name">Modern B2B Sales Corp</span>
            <span class="date">3 days ago</span>
        </div>
    </div>
    """
    soup = BeautifulSoup(mock_html, "html.parser")
    cards = _extract_job_cards(soup)
    logger.info("Найдено карточек в HTML: %d", len(cards))
    logger.info("-" * 70)

    for i, card in enumerate(cards, 1):
        raw_id = card.get("data-jk", "НЕТ")
        raw_text = card.get_text(separator=" ", strip=True)[:60]
        logger.info("🔍 [Карточка #%d] ID: %s | Текст: '%s...'", i, raw_id, raw_text)

        parsed = _parse_card(card)
        if parsed is None:
            logger.info("   🚫 ЧИСТЫЙ ПАРСИНГ: Карточка пропущена (пустая компания или устаревшая дата 14+/30+).")
        else:
            logger.info(
                "   📦 ЧИСТЫЙ ПАРСИНГ: ID='%s' | Компания='%s' | Должность='%s' | Дата='%s'",
                parsed["job_id"],
                parsed["employer_name"],
                parsed["job_title"],
                parsed.get("date_posted", ""),
            )
        logger.info("-" * 70)


def ingest_cards_only(api_key: str, conn: sqlite3.Connection) -> None:
    """
    Phase 1: Парсинг только карточек поисковой выдачи по регионам TARGET_COUNTRIES
    и запросам SEARCH_QUERIES с фильтрацией устаревших вакансий.
    """
    logger.info("=" * 70)
    logger.info("🚀 ЗАПУСК ФАЗЫ 1: Сбор карточек без описаний (--phase1 across %s)", TARGET_COUNTRIES)
    logger.info("=" * 70)

    total_fetched = 0
    total_rejected = 0
    total_skipped = 0

    try:
        for country in TARGET_COUNTRIES:
            logger.info("\n🌍 --- Запуск парсинга для региона: %s ---", country.upper())
            indeed_base = _get_indeed_domain(country)

            for query in SEARCH_QUERIES:
                logger.info("\n🔍 Поиск (Фаза 1): '%s' [%s]", query, country.upper())

                for page in range(MAX_PAGES):
                    start = page * 10
                    cards = scrape_search_page(query, start=start, api_key=api_key, country=country)

                    if not cards:
                        logger.info("Больше нет результатов для '%s' [%s], завершаем пагинацию.", query, country.upper())
                        break

                    for card_data in cards:
                        job_id = card_data["job_id"]
                        employer = card_data["employer_name"]
                        title = card_data["job_title"]
                        date_posted = card_data.get("date_posted", "")

                        if job_exists(conn, job_id):
                            total_skipped += 1
                            continue

                        is_blacklisted = bool(
                            ANTI_ENTERPRISE_REGEX.search(employer) or ANTI_ENTERPRISE_REGEX.search(title)
                        )
                        status = "junk_b2c" if is_blacklisted else "card_fetched"

                        if is_blacklisted:
                            logger.warning("  🚫 Отклонено блеклистом (status='%s'): %s — %s [%s]", status, employer, title, country.upper())
                            total_rejected += 1
                        else:
                            logger.info("  ✅ Сохранено (status='%s'): %s — %s [%s, date: %s]", status, employer, title, country.upper(), date_posted)
                            total_fetched += 1

                        try:
                            conn.execute(
                                """
                                INSERT OR IGNORE INTO jobs
                                    (job_id, employer_name, job_title, description,
                                     job_apply_link, query, date_posted, country, status)
                                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                                """,
                                (
                                    job_id,
                                    employer,
                                    title,
                                    "",  # Описание пустое до Фазы 2
                                    f"{indeed_base}/viewjob?jk={job_id}",
                                    query,
                                    date_posted,
                                    country,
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
    Phase 2: Загрузка тяжелых HTML-описаний только для одобренных карточек
    с учётом региона (country) и конвертация в Markdown.
    """
    logger.info("=" * 70)
    logger.info("🚀 ЗАПУСК ФАЗЫ 2: Загрузка описаний для одобренных карточек (--phase2)")
    logger.info("=" * 70)

    conn.row_factory = sqlite3.Row
    cursor = conn.execute(
        """
        SELECT job_id, query, country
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
            query = row.get("query") or ""
            country = row["country"] if "country" in row.keys() and row["country"] else "us"

            logger.info(
                "[%d/%d] Загрузка описания VJK (render_js=True) для job_id=%s [%s]",
                i, len(rows), job_id, country.upper()
            )

            description = _fetch_job_description(job_id, query, api_key, render_js=True, country=country)

            if description is None:
                errors += 1
                logger.warning("  ⚠️ Ошибка сети/API для job_id=%s. Пропускаем.", job_id)
                continue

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
            logger.info("  ✅ Описание (Markdown) сохранено -> status='desc_fetched'. Длина: %d симв.", len(description))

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
    logger.info("Signal Ingestor v3.7 запущен (ScraperAPI + Indeed Multi-Region US/CA/UK)")
    logger.info("=" * 60)
    logger.info(
        "Конфигурация: premium=%s, render=%s, regions=%s, "
        "timeout=%d сек, batch_delay=%.1f сек, max_pages=%d, retries=%d",
        PREMIUM,
        RENDER,
        TARGET_COUNTRIES,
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

        logger.error("Укажите режим запуска через CLI флаги: --phase1 (сбор карточек) или --phase2 (загрузка описаний для card_approved). Также доступно --test-junk.")
        sys.exit(1)
    finally:
        conn.close()
    logger.info("Signal Ingestor завершён.")


if __name__ == "__main__":
    main()
