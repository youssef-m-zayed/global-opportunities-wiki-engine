"""Syncs live_opportunities.parquet into PostgreSQL/Supabase with zero-duplicate UPSERT."""
import os
from pathlib import Path
import duckdb

PARQUET_PATH = Path(os.getenv("LIVE_PARQUET_PATH", "data/lakehouse/live_opportunities.parquet"))
DATABASE_URL = os.getenv("DATABASE_URL", "").strip()


def sync_to_postgres() -> None:
    if not DATABASE_URL:
        print("[sync] DATABASE_URL not set; skipping PostgreSQL/Supabase sync.")
        return
    if not PARQUET_PATH.exists():
        print(f"[sync] Parquet not found at {PARQUET_PATH}; skipping.")
        return

    con = duckdb.connect()
    con.execute("INSTALL postgres; LOAD postgres;")
    con.execute(f"ATTACH '{DATABASE_URL}' AS pg (TYPE POSTGRES);")
    con.execute(
        f"""
        INSERT INTO pg.public.opportunities (
            dedup_key, simhash64, id, source_provider,
            opportunity_name, category_l1, track, fields_of_study, apply_with,
            education_level, eligible_nationalities, egypt_eligible, ielts_req, gpa_heavy,
            funding_type, funding, fee_usd, zero_barrier_flag,
            country, iso2, region, delivery_mode,
            deadline, deadline_iso, days_to_deadline, status,
            official_url, funder_domain, source_trust, opportunity_score,
            last_verified_utc, ingested_at
        )
        SELECT
            dedup_key, simhash64, id, source_provider,
            opportunity_name, category_l1, track,
            string_split(fields_of_study, '|'), apply_with,
            string_split(education_level, '|'), string_split(eligible_nationalities, '|'),
            egypt_eligible, ielts_req, gpa_heavy,
            funding_type, funding, fee_usd, zero_barrier_flag,
            country, iso2, region, delivery_mode,
            deadline, TRY_CAST(deadline_iso AS DATE), TRY_CAST(days_to_deadline AS INTEGER), status,
            official_url, funder_domain, source_trust, opportunity_score,
            TRY_CAST(last_verified_utc AS TIMESTAMPTZ), TRY_CAST(ingested_at AS TIMESTAMPTZ)
        FROM read_parquet('{PARQUET_PATH.as_posix()}')
        ON CONFLICT (dedup_key) DO UPDATE SET
            opportunity_score = EXCLUDED.opportunity_score,
            status = EXCLUDED.status,
            deadline = EXCLUDED.deadline,
            deadline_iso = EXCLUDED.deadline_iso,
            days_to_deadline = EXCLUDED.days_to_deadline,
            ingested_at = EXCLUDED.ingested_at;
        """
    )
    print("[sync] Successfully synced Parquet lakehouse -> PostgreSQL/Supabase!")


if __name__ == "__main__":
    sync_to_postgres()
