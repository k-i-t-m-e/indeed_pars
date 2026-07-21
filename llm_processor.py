"""
LLM Processor — Dual-mode AI engine for B2B lead qualification and enrichment using Google Gemini.

Supports two distinct phases in the decoupled state machine pipeline:
  Phase 1.5 (--filter): Qualifies and scores basic job cards (card_fetched -> card_approved/card_rejected)
                        using Gemini 1.5 Flash and Pydantic Structured Outputs (LeadLiquidity).
  Phase 3   (--extract): Extracts pain points & cold email icebreakers from HTML descriptions
                        (desc_fetched -> processed).
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sqlite3
import sys
import time
from typing import Any, TypeVar

from dotenv import load_dotenv
from google import genai
from google.genai import types
from pydantic import BaseModel, Field, ValidationError

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

load_dotenv()

MODEL: str = os.getenv("GEMINI_MODEL", "gemini-1.5-flash")
DB_PATH: str = "leads.db"

# Rate-limit / retry settings
MAX_RETRIES: int = 3
REQUEST_DELAY: float = 1.0  # seconds between API calls to respect rate limits

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Pydantic Models — strict contracts for Gemini outputs
# ---------------------------------------------------------------------------

T = TypeVar("T", bound=BaseModel)


class LeadLiquidity(BaseModel):
    """Validated structure returned by Gemini during Phase 1.5 (--filter)."""

    liquidity_score: int = Field(
        description="0 to 10 scale rating the liquidity of the lead."
    )
    reasoning: str = Field(
        description="1 sentence explaining the score."
    )
    is_approved: bool = Field(
        description="True if score >= 7, else False."
    )


class ExtractedLead(BaseModel):
    """Validated structure returned by Gemini during Phase 3 (--extract)."""

    pain_point: str = Field(
        description="A concise 1-sentence summary of the specific manual data or operational pain point."
    )
    icebreaker: str = Field(
        description="A highly casual, 1-sentence cold email opener (max 15 words) addressing this pain point to sell automation."
    )


# ---------------------------------------------------------------------------
# System Prompts
# ---------------------------------------------------------------------------

FILTER_SYSTEM_PROMPT: str = (
    "You are an expert B2B lead qualifier for a software developer selling custom Python automation, "
    "web scrapers, and data pipelines ($2k+ B2B contracts). Analyze the employer_name and job_title.\n"
    "Calculate a liquidity_score from 0 to 10:\n\n"
    "    Score 8-10: Logistics, manufacturing, supply chain, or any company explicitly mentioning legacy systems "
    "(e.g., AS400) or heavy manual data entry roles. Highly liquid.\n\n"
    "    Score 5-7: Generic B2B offices, standard admin roles.\n\n"
    "    Score 0-4: Government, hospitals/healthcare, schools, staffing agencies, B2C retail, or mega-tech "
    "corporations (unlikely to buy from solo devs). Not liquid.\n"
    "    Return is_approved=True ONLY if the score is 7 or higher."
)


EXTRACT_SYSTEM_PROMPT: str = """\
Analyze this job description. Identify the specific manual data or operational pain point. \
Write an icebreaker: a highly casual, 1-sentence cold email opener (max 15 words) addressing this pain point to sell automation.

Rules for icebreaker:
- Maximum 15 words.
- Written in English.
- No greetings (no "Hi", "Hello", "Dear", "Hey").
- Reference the specific pain directly and casually."""

# ---------------------------------------------------------------------------
# Database
# ---------------------------------------------------------------------------


def init_db(db_path: str = DB_PATH) -> sqlite3.Connection:
    """
    Opens the SQLite database and ensures the enrichment columns
    exist on the jobs table. Creates them if missing (safe migration).
    """
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA journal_mode=WAL;")

    # Ensure columns exist for Phase 1.5 and Phase 3
    migrations = [
        ("liquidity_score", "INTEGER"),
        ("reasoning", "TEXT"),
        ("company_name", "TEXT"),
        ("pain_point", "TEXT"),
        ("icebreaker", "TEXT"),
    ]
    for col_name, col_type in migrations:
        try:
            conn.execute(f"ALTER TABLE jobs ADD COLUMN {col_name} {col_type};")
            conn.commit()
            logger.info("Migration: added column '%s' to table 'jobs'.", col_name)
        except sqlite3.OperationalError:
            # Column already exists — normal behavior
            pass

    conn.commit()
    return conn


# ---------------------------------------------------------------------------
# Gemini API interaction with exponential backoff
# ---------------------------------------------------------------------------


def _get_client() -> genai.Client:
    """Creates a Gemini client using official google-genai SDK."""
    api_key = os.getenv("GEMINI_API_KEY") or os.getenv("GOOGLE_API_KEY")
    if not api_key:
        logger.critical(
            "GEMINI_API_KEY or GOOGLE_API_KEY not found. Create a .env file containing GEMINI_API_KEY."
        )
        sys.exit(1)
    return genai.Client(api_key=api_key)


def _call_gemini(
    client: genai.Client,
    system_prompt: str,
    user_prompt: str,
    model_class: type[T],
    job_id: str,
) -> T | None:
    """
    Sends a prompt to Gemini using official google-genai SDK with Structured Outputs (response_schema)
    and returns a Pydantic-validated result. Implements retry logic with exponential backoff.
    """
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            response = client.models.generate_content(
                model=MODEL,
                contents=user_prompt,
                config=types.GenerateContentConfig(
                    system_instruction=system_prompt,
                    response_mime_type="application/json",
                    response_schema=model_class,
                    temperature=0.3,
                ),
            )

            if not response or not response.text:
                logger.warning("  Empty response from Gemini for job_id=%s", job_id)
                return None

            parsed = json.loads(response.text)
            result = model_class.model_validate(parsed)
            return result

        except Exception as exc:
            exc_str = str(exc).lower()
            if any(k in exc_str for k in ("429", "quota", "rate", "resourceexhausted")):
                delay = 2**attempt
                logger.warning(
                    "  Rate limit (attempt %d/%d) for job_id=%s. Waiting %ds. Error: %s",
                    attempt,
                    MAX_RETRIES,
                    job_id,
                    delay,
                    exc,
                )
                if attempt < MAX_RETRIES:
                    time.sleep(delay)
                    continue
                else:
                    logger.error(
                        "  Rate limit: exhausted all %d attempts for job_id=%s.",
                        MAX_RETRIES,
                        job_id,
                    )
                    return None
            else:
                logger.error(
                    "  Error calling Gemini for job_id=%s (attempt %d/%d): %s",
                    job_id,
                    attempt,
                    MAX_RETRIES,
                    exc,
                )
                if attempt < MAX_RETRIES:
                    time.sleep(2**attempt)
                    continue
                return None

    return None


# ---------------------------------------------------------------------------
# Phase 1.5: --filter (Qualify & score job cards)
# ---------------------------------------------------------------------------


def run_filter_phase(client: genai.Client, conn: sqlite3.Connection) -> None:
    """
    Phase 1.5 (--filter):
    Queries jobs with status='card_fetched', qualifies them using LeadLiquidity (Gemini 1.5 Flash),
    and updates status to 'card_approved' or 'card_rejected' along with liquidity_score and reasoning.
    """
    logger.info("=" * 70)
    logger.info("🚀 PHASE 1.5: Qualifying & Scoring Job Cards (--filter via Gemini)")
    logger.info("=" * 70)

    conn.row_factory = sqlite3.Row
    cursor = conn.execute(
        """
        SELECT job_id, employer_name, job_title
        FROM jobs
        WHERE status = 'card_fetched'
        ORDER BY ingested_at ASC
        """
    )
    rows = [dict(r) for r in cursor.fetchall()]
    conn.row_factory = None

    if not rows:
        logger.info("No jobs to process (status='card_fetched'). Exiting.")
        return

    logger.info("Found %d card(s) to evaluate using model '%s'.", len(rows), MODEL)

    approved = 0
    rejected = 0
    errors = 0

    try:
        for i, row in enumerate(rows, start=1):
            job_id = row["job_id"]
            employer = row["employer_name"]
            title = row["job_title"]

            logger.info(
                "[%d/%d] Evaluating: %s — %s (job_id=%s)",
                i,
                len(rows),
                employer,
                title,
                job_id,
            )

            user_prompt = f"Employer Name: {employer}\nJob Title: {title}"
            evaluation = _call_gemini(
                client, FILTER_SYSTEM_PROMPT, user_prompt, LeadLiquidity, job_id
            )

            if evaluation is not None:
                new_status = (
                    "card_approved" if evaluation.is_approved else "card_rejected"
                )
                conn.execute(
                    """
                    UPDATE jobs
                    SET status          = ?,
                        liquidity_score = ?,
                        reasoning       = ?
                    WHERE job_id = ?
                    """,
                    (
                        new_status,
                        evaluation.liquidity_score,
                        evaluation.reasoning,
                        job_id,
                    ),
                )
                conn.commit()

                if evaluation.is_approved:
                    approved += 1
                    logger.info(
                        "  ✅ Approved -> status='card_approved' | Score: %d/10 | Reason: %s",
                        evaluation.liquidity_score,
                        evaluation.reasoning,
                    )
                else:
                    rejected += 1
                    logger.info(
                        "  🚫 Rejected -> status='card_rejected' | Score: %d/10 | Reason: %s",
                        evaluation.liquidity_score,
                        evaluation.reasoning,
                    )
            else:
                errors += 1
                conn.execute(
                    "UPDATE jobs SET status = 'llm_error' WHERE job_id = ?",
                    (job_id,),
                )
                conn.commit()
                logger.warning("  ⚠ Gemini failure -> status='llm_error'")

            if i < len(rows):
                time.sleep(REQUEST_DELAY)

    except KeyboardInterrupt:
        logger.warning(
            "\n🛑 Interrupted by user (Ctrl+C) during Phase 1.5! Progress saved."
        )
    finally:
        logger.info("-" * 70)
        logger.info(
            "PHASE 1.5 SUMMARY: Approved (%s): %d | Rejected (%s): %d | Errors: %d | Total: %d",
            "card_approved",
            approved,
            "card_rejected",
            rejected,
            errors,
            len(rows),
        )


# ---------------------------------------------------------------------------
# Phase 3: --extract (Extract pain points & icebreakers)
# ---------------------------------------------------------------------------


def run_extract_phase(client: genai.Client, conn: sqlite3.Connection) -> None:
    """
    Phase 3 (--extract):
    Queries jobs with status='desc_fetched', extracts pain point & icebreaker via Gemini,
    and updates status to 'processed'.
    """
    logger.info("=" * 70)
    logger.info("🚀 PHASE 3: Extracting Pain Points & Icebreakers (--extract via Gemini)")
    logger.info("=" * 70)

    conn.row_factory = sqlite3.Row
    cursor = conn.execute(
        """
        SELECT job_id, employer_name, job_title, description
        FROM jobs
        WHERE status = 'desc_fetched'
        ORDER BY ingested_at ASC
        """
    )
    rows = [dict(r) for r in cursor.fetchall()]
    conn.row_factory = None

    if not rows:
        logger.info("No jobs to process (status='desc_fetched'). Exiting.")
        return

    logger.info("Found %d job description(s) to process using model '%s'.", len(rows), MODEL)

    processed = 0
    errors = 0

    try:
        for i, row in enumerate(rows, start=1):
            job_id = row["job_id"]
            employer = row["employer_name"]
            title = row["job_title"]
            desc = row["description"] or ""

            logger.info(
                "[%d/%d] Extracting: %s — %s (job_id=%s)",
                i,
                len(rows),
                employer,
                title,
                job_id,
            )

            if not desc.strip():
                logger.warning("  ⚠ Empty description -> status='llm_error'")
                conn.execute(
                    "UPDATE jobs SET status = 'llm_error' WHERE job_id = ?",
                    (job_id,),
                )
                conn.commit()
                errors += 1
                continue

            user_prompt = (
                f"Employer Name: {employer}\nJob Title: {title}\nJob Description:\n{desc}"
            )
            lead = _call_gemini(
                client, EXTRACT_SYSTEM_PROMPT, user_prompt, ExtractedLead, job_id
            )

            if lead is not None:
                conn.execute(
                    """
                    UPDATE jobs
                    SET pain_point = ?,
                        icebreaker = ?,
                        status     = 'processed'
                    WHERE job_id = ?
                    """,
                    (lead.pain_point, lead.icebreaker, job_id),
                )
                conn.commit()
                processed += 1
                logger.info(
                    "  ✅ Processed -> status='processed' | Pain: '%s' | Hook: '%s'",
                    lead.pain_point[:50],
                    lead.icebreaker[:50],
                )
            else:
                errors += 1
                conn.execute(
                    "UPDATE jobs SET status = 'llm_error' WHERE job_id = ?",
                    (job_id,),
                )
                conn.commit()
                logger.warning("  ⚠ Gemini failure -> status='llm_error'")

            if i < len(rows):
                time.sleep(REQUEST_DELAY)

    except KeyboardInterrupt:
        logger.warning(
            "\n🛑 Interrupted by user (Ctrl+C) during Phase 3! Progress saved."
        )
    finally:
        logger.info("-" * 70)
        logger.info(
            "PHASE 3 SUMMARY: Successfully Processed: %d | Errors: %d | Total: %d",
            processed,
            errors,
            len(rows),
        )


# ---------------------------------------------------------------------------
# Main CLI entry point
# ---------------------------------------------------------------------------


def main() -> None:
    """Main CLI entry point using argparse."""
    parser = argparse.ArgumentParser(
        description="LLM Processor — Dual-mode AI engine for B2B lead generation pipeline using Google Gemini."
    )
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument(
        "--filter",
        action="store_true",
        help="Run Phase 1.5: Qualify & score basic job cards (status 'card_fetched' -> 'card_approved' or 'card_rejected').",
    )
    group.add_argument(
        "--extract",
        action="store_true",
        help="Run Phase 3: Extract pain points and cold email icebreakers from HTML descriptions (status 'desc_fetched' -> 'processed').",
    )

    args = parser.parse_args()

    conn = init_db()
    client = _get_client()

    try:
        if args.filter:
            run_filter_phase(client, conn)
        elif args.extract:
            run_extract_phase(client, conn)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
