"""
LLM Processor — Dual-mode AI engine for B2B lead qualification and enrichment.

Supports two distinct phases in the decoupled state machine pipeline:
  Phase 1.5 (--filter): Qualifies basic job cards (card_fetched -> card_approved/card_rejected)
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
from openai import APIConnectionError, OpenAI, RateLimitError
from pydantic import BaseModel, Field, ValidationError

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

load_dotenv()

OPENAI_API_KEY: str | None = os.getenv("OPENAI_API_KEY")
MODEL: str = "gpt-4o-mini"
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
# Pydantic Models — strict contracts for LLM outputs
# ---------------------------------------------------------------------------

T = TypeVar("T", bound=BaseModel)


class CardEvaluation(BaseModel):
    """Validated structure returned by the LLM during Phase 1.5 (--filter)."""

    is_approved: bool = Field(
        description="True if target is an SMB/tech-forward company suitable for $2k+ Python automation scripts. False otherwise."
    )
    reasoning: str = Field(
        description="Short explanation of why the company/job title was approved or rejected."
    )


class ExtractedLead(BaseModel):
    """Validated structure returned by the LLM during Phase 3 (--extract)."""

    pain_point: str = Field(
        description="A concise 1-sentence summary of the specific manual data or operational pain point."
    )
    icebreaker: str = Field(
        description="A highly casual, 1-sentence cold email opener (max 15 words) addressing this pain point to sell automation."
    )


# ---------------------------------------------------------------------------
# System Prompts
# ---------------------------------------------------------------------------

FILTER_SYSTEM_PROMPT: str = """\
You are a strict B2B lead qualifier. Analyze the employer name and job title. \
Is this a good target for selling custom Python automation/scraping scripts ($2k+ B2B contracts)? \
Return is_approved=true if it's an SMB or tech-forward company hiring for data/process-heavy roles. \
Return is_approved=false if it's a staffing agency, minimum wage physical labor, or a massive enterprise (unlikely to buy from a solo dev).

You MUST respond with a valid JSON object containing EXACTLY these keys:
{
  "is_approved": boolean,
  "reasoning": "string"
}

Do NOT include any text outside the JSON object."""


EXTRACT_SYSTEM_PROMPT: str = """\
Analyze this job description. Identify the specific manual data or operational pain point. \
Write an icebreaker: a highly casual, 1-sentence cold email opener (max 15 words) addressing this pain point to sell automation.

Rules for icebreaker:
- Maximum 15 words.
- Written in English.
- No greetings (no "Hi", "Hello", "Dear", "Hey").
- Reference the specific pain directly and casually.

You MUST respond with a valid JSON object containing EXACTLY these keys:
{
  "pain_point": "string",
  "icebreaker": "string"
}

Do NOT include any text outside the JSON object."""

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

    # Ensure columns exist for Phase 3 extraction
    migrations = [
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
# OpenAI API interaction with exponential backoff
# ---------------------------------------------------------------------------


def _get_client() -> OpenAI:
    """Creates an OpenAI client with API key validation."""
    if not OPENAI_API_KEY:
        logger.critical(
            "OPENAI_API_KEY not found. Create a .env file containing OPENAI_API_KEY."
        )
        sys.exit(1)
    return OpenAI(api_key=OPENAI_API_KEY)


def _call_llm(
    client: OpenAI,
    system_prompt: str,
    user_prompt: str,
    model_class: type[T],
    job_id: str,
) -> T | None:
    """
    Sends a prompt to OpenAI API and returns a Pydantic-validated result.
    Implements retry logic with exponential backoff for rate-limit errors.
    """
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            response = client.chat.completions.create(
                model=MODEL,
                response_format={"type": "json_object"},
                messages=[
                    {"role": "system", "content": system_prompt},
                    {"role": "user", "content": user_prompt},
                ],
                temperature=0.7,
                max_tokens=300,
            )

            raw_content = response.choices[0].message.content
            if not raw_content:
                logger.warning("  Empty response from OpenAI for job_id=%s", job_id)
                return None

            parsed = json.loads(raw_content)
            result = model_class.model_validate(parsed)
            return result

        except RateLimitError as exc:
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
            else:
                logger.error(
                    "  Rate limit: exhausted all %d attempts for job_id=%s.",
                    MAX_RETRIES,
                    job_id,
                )
                return None

        except APIConnectionError as exc:
            logger.error(
                "  Connection error with OpenAI for job_id=%s: %s", job_id, exc
            )
            return None

        except json.JSONDecodeError as exc:
            logger.error(
                "  Malformed JSON from OpenAI for job_id=%s: %s", job_id, exc
            )
            return None

        except ValidationError as exc:
            logger.error(
                "  Pydantic validation failed for job_id=%s: %s", job_id, exc
            )
            return None

        except Exception as exc:  # noqa: BLE001
            logger.error("  Unexpected error for job_id=%s: %s", job_id, exc)
            return None

    return None


# ---------------------------------------------------------------------------
# Phase 1.5: --filter (Qualify job cards)
# ---------------------------------------------------------------------------


def run_filter_phase(client: OpenAI, conn: sqlite3.Connection) -> None:
    """
    Phase 1.5 (--filter):
    Queries jobs with status='card_fetched', qualifies them using CardEvaluation,
    and updates status to 'card_approved' or 'card_rejected'.
    """
    logger.info("=" * 70)
    logger.info("🚀 PHASE 1.5: Qualifying Job Cards (--filter)")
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

    logger.info("Found %d card(s) to evaluate.", len(rows))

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
            evaluation = _call_llm(
                client, FILTER_SYSTEM_PROMPT, user_prompt, CardEvaluation, job_id
            )

            if evaluation is not None:
                new_status = (
                    "card_approved" if evaluation.is_approved else "card_rejected"
                )
                conn.execute(
                    "UPDATE jobs SET status = ? WHERE job_id = ?",
                    (new_status, job_id),
                )
                conn.commit()

                if evaluation.is_approved:
                    approved += 1
                    logger.info("  ✅ Approved -> status='card_approved' | Reason: %s", evaluation.reasoning)
                else:
                    rejected += 1
                    logger.info("  🚫 Rejected -> status='card_rejected' | Reason: %s", evaluation.reasoning)
            else:
                errors += 1
                conn.execute(
                    "UPDATE jobs SET status = 'llm_error' WHERE job_id = ?",
                    (job_id,),
                )
                conn.commit()
                logger.warning("  ⚠ LLM failure -> status='llm_error'")

            if i < len(rows):
                time.sleep(REQUEST_DELAY)

    except KeyboardInterrupt:
        logger.warning("\n🛑 Interrupted by user (Ctrl+C) during Phase 1.5! Progress saved.")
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


def run_extract_phase(client: OpenAI, conn: sqlite3.Connection) -> None:
    """
    Phase 3 (--extract):
    Queries jobs with status='desc_fetched', extracts pain point & icebreaker,
    and updates status to 'processed'.
    """
    logger.info("=" * 70)
    logger.info("🚀 PHASE 3: Extracting Pain Points & Icebreakers (--extract)")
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

    logger.info("Found %d job description(s) to process.", len(rows))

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

            user_prompt = f"Employer Name: {employer}\nJob Title: {title}\nJob Description:\n{desc}"
            lead = _call_llm(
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
                logger.warning("  ⚠ LLM failure -> status='llm_error'")

            if i < len(rows):
                time.sleep(REQUEST_DELAY)

    except KeyboardInterrupt:
        logger.warning("\n🛑 Interrupted by user (Ctrl+C) during Phase 3! Progress saved.")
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
        description="LLM Processor — Dual-mode AI engine for B2B lead generation pipeline."
    )
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument(
        "--filter",
        action="store_true",
        help="Run Phase 1.5: Qualify basic job cards (status 'card_fetched' -> 'card_approved' or 'card_rejected').",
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
