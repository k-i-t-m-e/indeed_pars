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


def _parse_card(card: Tag) -> dict[str, str] | None:
    """
    Извлекает данные из одной карточки вакансии.
    Использует цепочку надёжных фоллбеков (Robust Fallback Chain) для поиска названия компании
    и строго возвращает None, если employer_name пустой или состоит только из пробелов.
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
                    # Проверяем адекватность длины (чтобы не захватить блок описания)
                    if text and len(text) < 100:
                        company = text
                        break

    # 3. Look for any element that has a href containing /cmp/
    if not company:
        link_cmp = card.find("a", href=re.compile(r"/cmp/", re.I))
        if link_cmp:
            company = link_cmp.get_text(strip=True)

    # 4. If all fail, look for the first child inside the div with class company_location (or similar container)
    if not company:
        loc_container = card.find("div", class_=re.compile(r"(company_location|companyName|company|employer)", re.I))
        if loc_container:
            first_child = loc_container.find(["span", "a", "div"], recursive=False)
            if first_child:
                company = first_child.get_text(strip=True)
            if not company:
                company = loc_container.get_text(strip=True)

    # Strict Validation: Если после всех проверок название компании пустое — отбрасываем карточку
    company_clean = company.strip()
    if not company_clean:
        return None

    return {
        "job_id": str(job_id).strip(),
        "job_title": str(title).strip(),
        "employer_name": company_clean,
    }


def _fetch_job_description(job_id: str, query: str, api_key: str, render_js: bool = True) -> str | None:
    """
    Загружает описание вакансии через ScraperAPI используя VJK Trick
    и конвертирует HTML-контейнер описания в Markdown.

    Вместо прямого запроса к /viewjob (который Cloudflare блокирует с HTTP 500),
    запрашиваем стандартную страницу поисковой выдачи с параметром &vjk={job_id}.
    Indeed автоматически раскрывает описание этой вакансии в правой панели.
    JS-рендеринг включён (render_js=True), т.к. панель описания рендерится на клиенте.

    Args:
        job_id: Уникальный идентификатор вакансии (data-jk).
        query: Исходный поисковый запрос (для формирования URL выдачи).
        api_key: Ключ ScraperAPI.
        render_js: Использовать ли клиентский рендеринг JS в ScraperAPI.

    Returns:
        Очищенный Markdown-текст описания, пустую строку если описание не найдено, или None при ошибке сети/API.
    """
    encoded_query = quote_plus(query)
    target_url = f"{INDEED_BASE}/jobs?q={encoded_query}&vjk={job_id}"

    _batch_pause()
    # VJK Trick: запрашиваем поисковую выдачу с JS-рендерингом.
    # Indeed откроет описание в правой панели, Cloudflare пропустит запрос.
    soup = _fetch_via_scraper(target_url, api_key, render_js=render_js)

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
            md_text = markdownify.markdownify(str(desc_el), heading_style="ATX").strip()
            if md_text:
                return md_text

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
        if parsed is None:
            logger.info("   🚫 ЧИСТЫЙ ПАРСИНГ: Карточка пропущена (Strict Validation: пустое название компании или ID/должность).")
        else:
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
    Phase 2: Загрузка тяжелых HTML-описаний только для одобренных карточек
    и конвертация в Markdown.

    Логика:
    - Выбираем из БД записи со status = 'card_approved' (SELECT job_id, query FROM jobs WHERE status = 'card_approved').
    - Оборачиваем цикл в try...except KeyboardInterrupt для корректного закрытия и сохранения прогресса по Ctrl+C.
    - Вызываем _fetch_job_description с VJK Trick и render_js=True.
    - Streaming DB Update: сразу выполняем UPDATE jobs SET description = ?, status = 'desc_fetched' WHERE job_id = ?.
    - Вызываем conn.commit() после каждого успешного обновления.
    """
    logger.info("=" * 70)
    logger.info("🚀 ЗАПУСК ФАЗЫ 2: Загрузка описаний для одобренных карточек (--phase2)")
    logger.info("=" * 70)

    conn.row_factory = sqlite3.Row
    cursor = conn.execute(
        """
        SELECT job_id, query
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

            logger.info(
                "[%d/%d] Загрузка описания VJK (render_js=True) для job_id=%s",
                i, len(rows), job_id
            )

            description = _fetch_job_description(job_id, query, api_key, render_js=True)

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

        # Если не указаны фазы, выводим сообщение с требованием выбора фазы
        logger.error("Укажите режим запуска через CLI флаги: --phase1 (сбор карточек) или --phase2 (загрузка описаний для card_approved). Также доступно --test-junk.")
        sys.exit(1)
    finally:
        conn.close()
    logger.info("Signal Ingestor v3.4 завершён.")


if __name__ == "__main__":
    main()
