"""
LLM Brain — Модуль 2/4 системы Signal-Based Outbound.

Читает необработанные вакансии (status='new') из leads.db,
отправляет описание в OpenAI (gpt-4o-mini) для анализа боли,
валидирует ответ через Pydantic и сохраняет результат
в таблицу enriched_leads.
"""

from __future__ import annotations

import json
import logging
import os
import random
import sqlite3
import sys
import time
from typing import Any

from dotenv import load_dotenv
from openai import APIConnectionError, OpenAI, RateLimitError
from pydantic import BaseModel, ValidationError

# ---------------------------------------------------------------------------
# Конфигурация
# ---------------------------------------------------------------------------

load_dotenv()

OPENAI_API_KEY: str | None = os.getenv("OPENAI_API_KEY")
MODEL: str = "gpt-4o-mini"
DB_PATH: str = "leads.db"

# Rate-limit settings
MAX_RETRIES: int = 5
BASE_DELAY: float = 1.0        # секунды — начальная задержка для backoff
REQUEST_DELAY: float = 1.0     # секунды — пауза между запросами (anti-throttle)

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
# Pydantic-модель ответа LLM
# ---------------------------------------------------------------------------


class EnrichedLead(BaseModel):
    """Структура, которую должна вернуть LLM."""

    company_name: str | None = None
    pain_point: str
    icebreaker: str


# ---------------------------------------------------------------------------
# System Prompt
# ---------------------------------------------------------------------------

SYSTEM_PROMPT: str = """You are an expert B2B sales analyst. Your task is to analyze a job posting and extract actionable intelligence for cold outreach.

Instructions:
1. Read the job description carefully.
2. Identify the main OPERATIONAL PAIN — look for repetitive manual tasks, outdated processes, data entry drudgery, legacy systems, compliance burdens, or scaling bottlenecks.
3. Formulate a concise "pain_point" — one sentence describing the core pain.
4. Write an "icebreaker" — the opening sentence for a cold email that hooks the reader by referencing their specific pain. Rules for icebreaker:
   - Maximum 15 words.
   - Written in English.
   - No greetings (no "Hi", "Hello", "Dear", "Hey").
   - Reference the specific pain, not generic platitudes.
   - Make the reader think "they understand my problem".
5. Extract the company name if present in the posting.

You MUST respond with a valid JSON object containing exactly these fields:
{
  "company_name": "string or null",
  "pain_point": "string",
  "icebreaker": "string"
}"""


# ---------------------------------------------------------------------------
# База данных
# ---------------------------------------------------------------------------


def init_db(db_path: str = DB_PATH) -> sqlite3.Connection:
    """Открывает SQLite базу и создаёт таблицу enriched_leads если нужно."""
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA foreign_keys=ON;")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS enriched_leads (
            id              INTEGER PRIMARY KEY AUTOINCREMENT,
            job_id          TEXT    UNIQUE NOT NULL
                            REFERENCES jobs(job_id),
            company_name    TEXT,
            pain_point      TEXT    NOT NULL,
            icebreaker      TEXT    NOT NULL,
            enriched_at     TEXT    DEFAULT (datetime('now'))
        );
        """
    )
    # Миграция: добавляем колонку status если её ещё нет
    # (для баз, созданных до обновления signal_ingestor)
    try:
        conn.execute(
            "ALTER TABLE jobs ADD COLUMN status TEXT NOT NULL DEFAULT 'new';"
        )
        conn.commit()
        logger.info("Миграция: добавлена колонка 'status' в таблицу 'jobs'.")
    except sqlite3.OperationalError:
        # Колонка уже существует — это нормально
        pass

    conn.commit()
    logger.info("База данных '%s' готова. Таблица enriched_leads проверена.", db_path)
    return conn


def fetch_new_jobs(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    """Возвращает все записи из jobs, где status = 'new'."""
    conn.row_factory = sqlite3.Row
    cursor = conn.execute(
        """
        SELECT job_id, employer_name, job_title, description
        FROM jobs
        WHERE status = 'new'
        ORDER BY ingested_at ASC
        """
    )
    rows = [dict(row) for row in cursor.fetchall()]
    conn.row_factory = None  # сброс row_factory
    return rows


def save_enriched_lead(
    conn: sqlite3.Connection, job_id: str, lead: EnrichedLead
) -> None:
    """Сохраняет обогащённый лид и обновляет статус вакансии."""
    conn.execute(
        """
        INSERT OR REPLACE INTO enriched_leads
            (job_id, company_name, pain_point, icebreaker)
        VALUES (?, ?, ?, ?)
        """,
        (job_id, lead.company_name, lead.pain_point, lead.icebreaker),
    )
    conn.execute(
        "UPDATE jobs SET status = 'processed' WHERE job_id = ?",
        (job_id,),
    )
    conn.commit()


def mark_error(conn: sqlite3.Connection, job_id: str) -> None:
    """Помечает вакансию как ошибочную."""
    conn.execute(
        "UPDATE jobs SET status = 'error' WHERE job_id = ?",
        (job_id,),
    )
    conn.commit()


# ---------------------------------------------------------------------------
# Работа с OpenAI API
# ---------------------------------------------------------------------------


def _get_client() -> OpenAI:
    """Создаёт клиент OpenAI с проверкой ключа."""
    if not OPENAI_API_KEY:
        logger.critical(
            "OPENAI_API_KEY не найден. Создайте файл .env по примеру .env.example"
        )
        sys.exit(1)
    return OpenAI(api_key=OPENAI_API_KEY)


def _build_user_prompt(job: dict[str, Any]) -> str:
    """Формирует user-промпт из данных вакансии."""
    return (
        f"Company: {job['employer_name']}\n"
        f"Job Title: {job['job_title']}\n"
        f"Description:\n{job['description']}"
    )


def analyze_job(client: OpenAI, job: dict[str, Any]) -> EnrichedLead | None:
    """
    Отправляет вакансию в OpenAI API и возвращает валидированный результат.

    Реализует exponential backoff при Rate Limit ошибках.

    Returns:
        EnrichedLead при успехе, None при неисправимой ошибке.
    """
    user_prompt = _build_user_prompt(job)

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            response = client.chat.completions.create(
                model=MODEL,
                response_format={"type": "json_object"},
                messages=[
                    {"role": "system", "content": SYSTEM_PROMPT},
                    {"role": "user", "content": user_prompt},
                ],
                temperature=0.7,
                max_tokens=300,
            )

            raw_content = response.choices[0].message.content
            if not raw_content:
                logger.warning(
                    "Пустой ответ от OpenAI для job_id=%s", job["job_id"]
                )
                return None

            # Парсим JSON и валидируем через Pydantic
            parsed = json.loads(raw_content)
            lead = EnrichedLead.model_validate(parsed)

            logger.info(
                "  ✓ job_id=%s → pain: '%s'",
                job["job_id"],
                lead.pain_point[:60],
            )
            return lead

        except RateLimitError as exc:
            delay = BASE_DELAY * (2 ** (attempt - 1)) + random.uniform(0, 1)
            logger.warning(
                "Rate limit (попытка %d/%d) для job_id=%s. "
                "Ждём %.1f сек. Ошибка: %s",
                attempt,
                MAX_RETRIES,
                job["job_id"],
                delay,
                exc,
            )
            if attempt < MAX_RETRIES:
                time.sleep(delay)
            else:
                logger.error(
                    "Rate limit: исчерпаны все %d попыток для job_id=%s.",
                    MAX_RETRIES,
                    job["job_id"],
                )
                return None

        except APIConnectionError as exc:
            logger.error(
                "Ошибка соединения с OpenAI для job_id=%s: %s",
                job["job_id"],
                exc,
            )
            return None

        except json.JSONDecodeError as exc:
            logger.error(
                "Невалидный JSON от OpenAI для job_id=%s: %s",
                job["job_id"],
                exc,
            )
            return None

        except ValidationError as exc:
            logger.error(
                "Pydantic validation failed для job_id=%s: %s",
                job["job_id"],
                exc,
            )
            return None

        except Exception as exc:  # noqa: BLE001
            logger.error(
                "Неожиданная ошибка для job_id=%s: %s",
                job["job_id"],
                exc,
            )
            return None

    return None


# ---------------------------------------------------------------------------
# Точка входа
# ---------------------------------------------------------------------------


def main() -> None:
    """Основной цикл: выбираем new-записи → анализ через LLM → сохранение."""
    logger.info("=" * 60)
    logger.info("LLM Brain запущен")
    logger.info("=" * 60)

    conn = init_db()
    client = _get_client()

    jobs = fetch_new_jobs(conn)
    if not jobs:
        logger.info("Нет новых вакансий для обработки (status='new').")
        conn.close()
        return

    logger.info("Найдено %d вакансий для обработки.", len(jobs))

    processed = 0
    errors = 0

    try:
        for i, job in enumerate(jobs, start=1):
            logger.info(
                "[%d/%d] Анализ: %s — %s",
                i,
                len(jobs),
                job["employer_name"],
                job["job_title"],
            )

            # Пропускаем записи без описания
            if not job.get("description") or not job["description"].strip():
                logger.warning(
                    "  ⚠ Пустое описание у job_id=%s, пропускаем.",
                    job["job_id"],
                )
                mark_error(conn, job["job_id"])
                errors += 1
                continue

            lead = analyze_job(client, job)

            if lead:
                save_enriched_lead(conn, job["job_id"], lead)
                processed += 1
            else:
                mark_error(conn, job["job_id"])
                errors += 1

            # Пауза между запросами для предотвращения throttling
            if i < len(jobs):
                time.sleep(REQUEST_DELAY)

    finally:
        conn.close()

    logger.info("-" * 60)
    logger.info(
        "Итого: %d обработано, %d ошибок, %d всего.",
        processed,
        errors,
        len(jobs),
    )
    logger.info("LLM Brain завершён.")


if __name__ == "__main__":
    main()
