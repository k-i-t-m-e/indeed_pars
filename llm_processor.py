"""
LLM Processor — Hybrid AI engine (Local First -> Cloud Fallback) for B2B lead qualification and enrichment.

Supports two distinct phases in the decoupled state machine pipeline:
  Phase 1.5 (--filter): Batch-qualifies and scores basic job cards (status 'card_fetched' or 'llm_error'
                        -> 'card_approved'/'card_rejected') in chunks of up to 50.
  Phase 3   (--extract): Extracts pain points & cold email icebreakers from HTML descriptions
                        (desc_fetched -> processed).

Hybrid Model Router Architecture:
  1. Local First (Ollama / Llama 3.1): Attempts local inference with a strict 5.0s timeout.
  2. Cloud Fallback (Google Gemini): If local server is unavailable/times out, automatically falls back
     to Gemini cloud models with automatic rotation across FALLBACK_MODELS during 429/RESOURCE_EXHAUSTED errors.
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
from google.genai import errors, types
from openai import OpenAI
from pydantic import BaseModel, Field, ValidationError

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

load_dotenv()

MODEL: str = os.getenv("GEMINI_MODEL")
DB_PATH: str = "leads.db"

# Prioritized list of models for automatic rotation during 429 / RESOURCE_EXHAUSTED rate limit errors
FALLBACK_MODELS = [
    "gemini-3.5-flash-lite",
    "gemini-3.6-flash",
    "gemini-3.5-flash",
    "gemini-3.1-flash-lite",
    "gemini-2.5-flash",
]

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


class JobEvaluation(BaseModel):
    """Evaluation output for a single job card inside a batch."""

    job_id: str = Field(
        description="The unique job_id of the evaluated job card."
    )
    liquidity_score: int = Field(
        description="0 to 10 scale rating the liquidity of the lead."
    )
    reasoning: str = Field(
        description="1 sentence explaining the score."
    )
    is_approved: bool = Field(
        description="True if score >= 7, else False."
    )


class BatchEvaluation(BaseModel):
    """Validated structure returned by LLM during Phase 1.5 (--filter) batch evaluation."""

    evaluations: list[JobEvaluation] = Field(
        description="List of evaluated job cards corresponding to the input batch."
    )


class ExtractedLead(BaseModel):
    """Validated structure returned by LLM during Phase 3 (--extract)."""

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
    "web scrapers, and data pipelines ($2k+ B2B contracts). You are given a JSON array of job cards "
    "containing job_id, employer_name, and job_title.\n\n"
    "For each job card, analyze the employer_name and job_title and calculate a liquidity_score from 0 to 10:\n\n"
    "    Score 8-10: Logistics, manufacturing, supply chain, or any company explicitly mentioning legacy systems "
    "(e.g., AS400) or heavy manual data entry roles. Highly liquid.\n\n"
    "    Score 5-7: Generic B2B offices, standard admin roles.\n\n"
    "    Score 0-4: Government, hospitals/healthcare, schools, staffing agencies, B2C retail, or mega-tech "
    "corporations (unlikely to buy from solo devs). Not liquid.\n\n"
    "Return evaluations containing the job_id, liquidity_score, reasoning (1 sentence), and "
    "is_approved=True ONLY if the score is 7 or higher for every job in the input batch."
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
# Client initialization
# ---------------------------------------------------------------------------


def _get_google_client() -> genai.Client:
    """Creates a Gemini client using official google-genai SDK."""
    api_key = os.getenv("GEMINI_API_KEY") or os.getenv("GOOGLE_API_KEY")
    if not api_key:
        logger.critical(
            "GEMINI_API_KEY or GOOGLE_API_KEY not found. Create a .env file containing GEMINI_API_KEY."
        )
        sys.exit(1)
    return genai.Client(api_key=api_key)


def _get_local_client() -> OpenAI:
    """Creates a local OpenAI client pointing to the Ollama server."""
    base_url = os.getenv("OLLAMA_BASE_URL")
    return OpenAI(base_url=base_url, api_key="ollama")


# ---------------------------------------------------------------------------
# Hybrid Model Router (Local First -> Cloud Fallback)
# ---------------------------------------------------------------------------


def _generate_with_hybrid_router(
    local_client: OpenAI,
    google_client: genai.Client,
    system_prompt: str,
    payload: str,
    response_schema: type[T],
    item_id_for_log: Any,
) -> T | None:
    """
    Hybrid Model Router wrapper logic:
      1. Attempts the local Ollama server (Llama 3.1) first with a strict timeout (5.0s).
      2. If local server is offline or errors, switches to Cloud Fallback (Gemini rotation loop).
    """
    # 1. Try LOCAL FIRST (Ollama)
    try:
        response = local_client.beta.chat.completions.parse(
            model=os.getenv("OLLAMA_MODEL", "llama3.1"),
            messages=[
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": payload},
            ],
            response_format=response_schema,
            timeout=1.0,  # Crucial: Don't hang if local PC/server is offline
        )
        if response.choices and response.choices[0].message.parsed:
            logger.info("  ⚡ Local server (Ollama llama3.1) succeeded on %s.", item_id_for_log)
            return response.choices[0].message.parsed
        else:
            raise ValueError("Local server returned empty choices or missing parsed object.")
    except Exception as local_error:
        logger.warning(
            "⚠️ Local server unavailable (%s). Switching to Gemini cloud...",
            local_error,
        )

    # 2. Proceed to CLOUD FALLBACK (Gemini rotation loop)
    for model_idx, model_name in enumerate(FALLBACK_MODELS, start=1):
        try:
            response = google_client.models.generate_content(
                model=model_name,
                contents=payload,
                config=types.GenerateContentConfig(
                    system_instruction=system_prompt,
                    response_mime_type="application/json",
                    response_schema=response_schema,
                    temperature=0.1 if response_schema is BatchEvaluation else 0.3,
                ),
            )

            if response and response.parsed and isinstance(response.parsed, response_schema):
                return response.parsed
            elif response and response.text:
                parsed_json = json.loads(response.text)
                return response_schema.model_validate(parsed_json)
            else:
                logger.warning(
                    "  Empty response from Gemini model '%s' on %s.",
                    model_name,
                    item_id_for_log,
                )
                continue

        except errors.APIError as exc:
            exc_str = str(exc).upper()
            if "429" in exc_str or "RESOURCE_EXHAUSTED" in exc_str:
                logger.warning(
                    "  [429/RESOURCE_EXHAUSTED] Model '%s' hit rate limit on %s. Rotating fallback model (%d/%d)...",
                    model_name,
                    item_id_for_log,
                    model_idx,
                    len(FALLBACK_MODELS),
                )
                time.sleep(2)
                if model_idx == len(FALLBACK_MODELS):
                    raise exc
                continue
            else:
                raise exc
        except Exception as exc:
            exc_str = str(exc).upper()
            if "429" in exc_str or "RESOURCE_EXHAUSTED" in exc_str:
                logger.warning(
                    "  [429/RESOURCE_EXHAUSTED] Model '%s' hit rate limit on %s. Rotating fallback model (%d/%d)...",
                    model_name,
                    item_id_for_log,
                    model_idx,
                    len(FALLBACK_MODELS),
                )
                time.sleep(2)
                if model_idx == len(FALLBACK_MODELS):
                    raise exc
                continue
            else:
                raise exc

    raise Exception("❌ All local and cloud models failed!")


# ---------------------------------------------------------------------------
# Phase 1.5: --filter (Strict Batch Qualifying & Scoring with Hybrid Router)
# ---------------------------------------------------------------------------


def run_filter_phase(
    local_client: OpenAI, google_client: genai.Client, conn: sqlite3.Connection
) -> None:
    """
    Phase 1.5 (--filter):
    Queries jobs where status = 'card_fetched' OR status = 'llm_error',
    groups them into chunks of up to 50 jobs, calls the hybrid model router
    (Local Ollama -> Gemini Cloud Rotation Loop), and updates the database per chunk.
    """
    logger.info("=" * 70)
    logger.info("🚀 PHASE 1.5: Batch Qualifying & Scoring Job Cards (--filter via Hybrid Router)")
    logger.info("=" * 70)

    conn.row_factory = sqlite3.Row
    cursor = conn.execute(
        """
        SELECT job_id, employer_name, job_title
        FROM jobs
        WHERE status = 'card_fetched' OR status = 'llm_error'
        ORDER BY ingested_at ASC
        """
    )
    rows = [dict(r) for r in cursor.fetchall()]
    conn.row_factory = None

    if not rows:
        logger.info("No jobs to process (status='card_fetched' or 'llm_error'). Exiting.")
        return

    chunk_size = 50
    chunks = [rows[i : i + chunk_size] for i in range(0, len(rows), chunk_size)]

    logger.info(
        "Found %d job(s) to evaluate. Grouped into %d chunk(s) of up to %d jobs across hybrid router.",
        len(rows),
        len(chunks),
        chunk_size,
    )

    approved = 0
    rejected = 0
    errors_cnt = 0

    try:
        for chunk_idx, chunk in enumerate(chunks, start=1):
            logger.info(
                "\n--- Processing Chunk %d/%d (%d jobs) ---",
                chunk_idx,
                len(chunks),
                len(chunk),
            )

            json_batch_string = json.dumps(chunk, ensure_ascii=False, indent=2)

            try:
                batch_result = _generate_with_hybrid_router(
                    local_client=local_client,
                    google_client=google_client,
                    system_prompt=FILTER_SYSTEM_PROMPT,
                    payload=json_batch_string,
                    response_schema=BatchEvaluation,
                    item_id_for_log=f"Chunk {chunk_idx}",
                )
            except Exception as exc:
                logger.error(
                    "  ❌ Chunk %d failed across both local Ollama and all cloud fallback models: %s. Marking jobs as 'llm_error'.",
                    chunk_idx,
                    exc,
                )
                for item in chunk:
                    conn.execute(
                        "UPDATE jobs SET status = 'llm_error' WHERE job_id = ?",
                        (item["job_id"],),
                    )
                conn.commit()
                errors_cnt += len(chunk)
                continue

            if not batch_result or not batch_result.evaluations:
                logger.error(
                    "  ❌ Chunk %d produced no evaluations from hybrid router. Marking jobs as 'llm_error'.",
                    chunk_idx,
                )
                for item in chunk:
                    conn.execute(
                        "UPDATE jobs SET status = 'llm_error' WHERE job_id = ?",
                        (item["job_id"],),
                    )
                conn.commit()
                errors_cnt += len(chunk)
                continue

            # Map results by job_id for reliable lookup
            eval_map = {ev.job_id: ev for ev in batch_result.evaluations}

            for item in chunk:
                jid = item["job_id"]
                ev = eval_map.get(jid)

                if ev is None:
                    # If model omitted this job_id from the response array, mark as llm_error
                    logger.warning("  ⚠️ job_id=%s missing in batch evaluations -> status='llm_error'", jid)
                    conn.execute(
                        "UPDATE jobs SET status = 'llm_error' WHERE job_id = ?",
                        (jid,),
                    )
                    errors_cnt += 1
                    continue

                new_status = "card_approved" if ev.is_approved else "card_rejected"
                conn.execute(
                    """
                    UPDATE jobs
                    SET status          = ?,
                        liquidity_score = ?,
                        reasoning       = ?
                    WHERE job_id = ?
                    """,
                    (new_status, ev.liquidity_score, ev.reasoning, jid),
                )

                if ev.is_approved:
                    approved += 1
                    logger.info(
                        "  ✅ [%s] Approved -> score=%d/10 | Reason: %s",
                        jid,
                        ev.liquidity_score,
                        ev.reasoning,
                    )
                else:
                    rejected += 1
                    logger.info(
                        "  🚫 [%s] Rejected -> score=%d/10 | Reason: %s",
                        jid,
                        ev.liquidity_score,
                        ev.reasoning,
                    )

            conn.commit()
            logger.info("  💾 Chunk %d committed successfully (%d records updated).", chunk_idx, len(chunk))

            if chunk_idx < len(chunks):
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
            errors_cnt,
            len(rows),
        )


# ---------------------------------------------------------------------------
# Phase 3: --extract (Extract pain points & icebreakers with Hybrid Router)
# ---------------------------------------------------------------------------


def run_extract_phase(
    local_client: OpenAI, google_client: genai.Client, conn: sqlite3.Connection
) -> None:
    """
    Phase 3 (--extract):
    Queries jobs with status='desc_fetched', extracts pain point & icebreaker via hybrid model router
    (Local Ollama -> Gemini Cloud Rotation Loop), and updates status to 'processed'.
    """
    logger.info("=" * 70)
    logger.info("🚀 PHASE 3: Extracting Pain Points & Icebreakers (--extract via Hybrid Router)")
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

    logger.info("Found %d job description(s) to process across hybrid router.", len(rows))

    processed = 0
    errors_cnt = 0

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
                errors_cnt += 1
                continue

            user_prompt = (
                f"Employer Name: {employer}\nJob Title: {title}\nJob Description:\n{desc}"
            )

            lead: ExtractedLead | None = None
            try:
                lead = _generate_with_hybrid_router(
                    local_client=local_client,
                    google_client=google_client,
                    system_prompt=EXTRACT_SYSTEM_PROMPT,
                    payload=user_prompt,
                    response_schema=ExtractedLead,
                    item_id_for_log=f"job_id={job_id}",
                )
            except Exception as exc:
                logger.error("  Error extracting for job_id=%s across hybrid router: %s", job_id, exc)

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
                errors_cnt += 1
                conn.execute(
                    "UPDATE jobs SET status = 'llm_error' WHERE job_id = ?",
                    (job_id,),
                )
                conn.commit()
                logger.warning("  ⚠ Hybrid model failure -> status='llm_error'")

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
            errors_cnt,
            len(rows),
        )


# ---------------------------------------------------------------------------
# Main CLI entry point
# ---------------------------------------------------------------------------


def main() -> None:
    """Main CLI entry point using argparse."""
    parser = argparse.ArgumentParser(
        description="LLM Processor — Hybrid AI engine (Local Ollama -> Gemini Cloud) for B2B lead generation pipeline."
    )
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument(
        "--filter",
        action="store_true",
        help="Run Phase 1.5: Batch-qualify & score job cards in chunks of 50 via Hybrid Router (status 'card_fetched'/'llm_error' -> 'card_approved'/'card_rejected').",
    )
    group.add_argument(
        "--extract",
        action="store_true",
        help="Run Phase 3: Extract pain points and cold email icebreakers via Hybrid Router (status 'desc_fetched' -> 'processed').",
    )

    args = parser.parse_args()

    conn = init_db()
    google_client = _get_google_client()
    local_client = _get_local_client()

    try:
        if args.filter:
            run_filter_phase(local_client, google_client, conn)
        elif args.extract:
            run_extract_phase(local_client, google_client, conn)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
