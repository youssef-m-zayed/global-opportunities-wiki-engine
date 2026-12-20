"""Layer 3 (v9): Golden-Record Cross-Source Clustering, Country Corridors & Data Lineage ($0)."""
import json
import os
from datetime import datetime, timezone
from pathlib import Path
import duckdb

RAW_DIR = Path(os.getenv("RAW_DATA_DIR", "data/raw"))
LIVE_V6_PARQUET = Path(os.getenv("LIVE_PARQUET_PATH", "data/lakehouse/live_opportunities.parquet"))
PREV_LIVE_PARQUET = Path(os.getenv("PREV_LIVE_PARQUET_PATH", "data/previous/live_opportunities.parquet"))
V9_DIR = Path(os.getenv("V9_LAKEHOUSE_DIR", "data/lakehouse/v9"))
LINEAGE_JSON = Path(os.getenv("LINEAGE_MANIFEST_JSON", "docs/data/lineage_manifest.json"))


def build_golden_lakehouse(
    v6_parquet: Path = LIVE_V6_PARQUET,
    raw_dir: Path = RAW_DIR,
    prev_parquet: Path = PREV_LIVE_PARQUET,
    v9_dir: Path = V9_DIR,
    lineage_out: Path = LINEAGE_JSON,
) -> dict:
    if not v6_parquet.exists():
        raise FileNotFoundError(f"Missing live_opportunities.parquet at {v6_parquet}")

    v9_dir.mkdir(parents=True, exist_ok=True)
    lineage_out.parent.mkdir(parents=True, exist_ok=True)
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    con = duckdb.connect()
    golden_pq = v9_dir / "golden_opportunities.parquet"
    corridors_pq = v9_dir / "country_corridors.parquet"

    # 1. Cluster near-identical cross-provider records into Canonical Golden Records
    con.execute(
        f"""
        CREATE TABLE v6_src AS
        SELECT * FROM read_parquet('{v6_parquet.as_posix()}')
        """
    )

    con.execute(
        r"""
        CREATE TABLE golden_records AS
        WITH base AS (
            SELECT
                *,
                COALESCE(NULLIF(LOWER(TRIM(regexp_replace(regexp_replace(COALESCE(official_url, ''), '^https?://(www\.)?', ''), '[?#].*$', ''))), ''), '') AS norm_url,
                LEFT(regexp_replace(LOWER(TRIM(regexp_replace(COALESCE(opportunity_name, ''), '[^a-zA-Z0-9 ]+', ' ', 'g'))), '\s+', ' ', 'g'), 72) AS norm_title,
                COALESCE(iso2, 'XX') || '|' || COALESCE(NULLIF(simhash64, ''), dedup_key) AS sh_key
            FROM v6_src
        ),
        url_merged AS (
            SELECT
                *,
                CASE
                    WHEN LENGTH(norm_url) >= 16 AND norm_url LIKE '%/%' THEN 'url|' || norm_url
                    ELSE sh_key
                END AS url_key
            FROM base
        ),
        pass1 AS (
            SELECT
                *,
                MIN(dedup_key) OVER (PARTITION BY sh_key) AS grp_sh
            FROM url_merged
        ),
        pass2 AS (
            SELECT
                *,
                MIN(grp_sh) OVER (PARTITION BY url_key) AS grp_url
            FROM pass1
        ),
        keyed AS (
            SELECT
                *,
                CASE
                    WHEN LENGTH(norm_title) >= 18 THEN MIN(grp_url) OVER (PARTITION BY COALESCE(iso2, 'XX') || '|' || norm_title)
                    ELSE grp_url
                END AS cluster_key
            FROM pass2
        ),
        ranked AS (
            SELECT
                *,
                ROW_NUMBER() OVER (
                    PARTITION BY cluster_key
                    ORDER BY opportunity_score DESC, source_trust DESC, dedup_key ASC
                ) AS rn
            FROM keyed
        ),
        agg AS (
            SELECT
                cluster_key,
                CAST(COUNT(DISTINCT source_provider) AS INTEGER) AS source_count,
                string_agg(DISTINCT source_provider, '|') AS source_providers,
                to_json(list(DISTINCT official_url)) AS all_source_urls,
                COUNT(*) AS cluster_member_count
            FROM keyed
            GROUP BY cluster_key
        )
        SELECT
            r.dedup_key,
            r.simhash64,
            r.id,
            r.source_provider,
            r.opportunity_name,
            r.category_l1,
            r.track,
            r.fields_of_study,
            r.apply_with,
            r.education_level,
            r.eligible_nationalities,
            r.egypt_eligible,
            r.ielts_req,
            r.gpa_heavy,
            r.funding_type,
            r.funding,
            r.fee_usd,
            r.zero_barrier_flag,
            r.country,
            r.iso2,
            r.region,
            r.delivery_mode,
            r.deadline,
            r.deadline_iso,
            r.days_to_deadline,
            r.status,
            r.official_url,
            r.funder_domain,
            r.source_trust,
            LEAST(
                100,
                r.opportunity_score + CASE
                    WHEN a.source_count >= 2 THEN LEAST(15, (a.source_count - 1) * 5)
                    ELSE 0
                END
            ) AS opportunity_score,
            a.source_count,
            a.source_providers,
            CAST(a.all_source_urls AS VARCHAR) AS all_source_urls,
            a.cluster_member_count
        FROM ranked r
        JOIN agg a ON r.cluster_key = a.cluster_key
        WHERE r.rn = 1
        ORDER BY opportunity_score DESC, source_count DESC
        """
    )

    con.execute(f"COPY golden_records TO '{golden_pq.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)")

    # 2. Country Corridors Matrix (origin_iso2 -> destination_iso2)
    con.execute(
        f"""
        COPY (
            WITH expanded AS (
                SELECT
                    UNNEST(string_split(COALESCE(NULLIF(eligible_nationalities, ''), 'VERIFY'), '|')) AS origin_iso2,
                    COALESCE(NULLIF(iso2, ''), 'XX') AS destination_iso2,
                    category_l1,
                    zero_barrier_flag,
                    opportunity_score
                FROM golden_records
                WHERE status <> 'expired'
            )
            SELECT
                origin_iso2,
                destination_iso2,
                category_l1,
                CAST(COUNT(*) AS INTEGER) AS opportunity_count,
                CAST(SUM(CASE WHEN zero_barrier_flag THEN 1 ELSE 0 END) AS INTEGER) AS zero_barrier_count,
                ROUND(AVG(opportunity_score), 2) AS avg_score
            FROM expanded
            GROUP BY origin_iso2, destination_iso2, category_l1
            ORDER BY opportunity_count DESC
        ) TO '{corridors_pq.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    )

    # 3. Data Lineage Manifest (per-connector metrics)
    total_src = int(con.execute("SELECT COUNT(*) FROM v6_src").fetchone()[0])
    golden_cnt = int(con.execute("SELECT COUNT(*) FROM golden_records").fetchone()[0])
    multi_source_cnt = int(con.execute("SELECT COUNT(*) FROM golden_records WHERE source_count >= 2").fetchone()[0])
    corridor_cnt = int(con.execute(f"SELECT COUNT(*) FROM read_parquet('{corridors_pq.as_posix()}')").fetchone()[0])

    prev_keys_sql = "SELECT CAST(NULL AS VARCHAR) AS dedup_key WHERE 1=0"
    if prev_parquet.exists() and prev_parquet.stat().st_size > 1000:
        prev_keys_sql = f"SELECT dedup_key FROM read_parquet('{prev_parquet.as_posix()}')"
    con.execute(f"CREATE TABLE prev_keys AS {prev_keys_sql}")

    incoming_by_file: dict[str, int] = {}
    if raw_dir.exists():
        for ndjson_file in sorted(raw_dir.rglob("*.ndjson")):
            cnt = 0
            with ndjson_file.open("r", encoding="utf-8", errors="ignore") as fh:
                for ln in fh:
                    if ln.strip():
                        cnt += 1
            incoming_by_file[ndjson_file.stem] = cnt

    provider_rows = con.execute(
        """
        SELECT
            v.source_provider,
            COUNT(*) AS total_in_lakehouse,
            SUM(CASE WHEN p.dedup_key IS NULL THEN 1 ELSE 0 END) AS new_unique,
            SUM(CASE WHEN v.status = 'expired' THEN 1 ELSE 0 END) AS expired_count
        FROM v6_src v
        LEFT JOIN prev_keys p ON v.dedup_key = p.dedup_key
        GROUP BY v.source_provider
        ORDER BY total_in_lakehouse DESC
        """
    ).fetchall()

    connectors_lineage: dict[str, dict] = {}
    for prov, tot_in, new_u, exp_c in provider_rows:
        connectors_lineage[str(prov)] = {
            "incoming": int(incoming_by_file.get(str(prov), tot_in)),
            "new_unique": int(new_u or 0),
            "merged_into_golden": int(tot_in),
            "expired_filtered": int(exp_c or 0),
            "run_timestamp_utc": now_iso,
        }

    manifest = {
        "engine_version": "v9.0-golden-record-lineage",
        "run_timestamp_utc": now_iso,
        "total_live_input_records": total_src,
        "golden_records_count": golden_cnt,
        "collapsed_duplicate_count": max(0, total_src - golden_cnt),
        "multi_source_corroborated_count": multi_source_cnt,
        "country_corridors_count": corridor_cnt,
        "raw_ndjson_counts": incoming_by_file,
        "connectors": connectors_lineage,
    }
    lineage_out.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(f"[golden-v9] golden={golden_cnt:,} (from {total_src:,}, multi_source={multi_source_cnt:,}), corridors={corridor_cnt:,}")
    return manifest


if __name__ == "__main__":
    build_golden_lakehouse()
