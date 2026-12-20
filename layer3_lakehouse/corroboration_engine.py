"""Moat v16A: Cross-Source Corroboration & Contradiction Detection Engine ($0 DuckDB)."""
import json
import os
from datetime import datetime, timezone
from pathlib import Path
import duckdb

LIVE_V6_PARQUET = Path(os.getenv("LIVE_PARQUET_PATH", "data/lakehouse/live_opportunities.parquet"))
V16_DIR = Path(os.getenv("V16_LAKEHOUSE_DIR", "data/lakehouse/v16"))
CORROBORATION_JSON = Path(os.getenv("CORROBORATION_API_JSON", "docs/api/v1/corroboration.json"))


def compute_corroboration_score(
    *,
    source_count: int,
    has_tier1: bool,
    conflicts: list[str],
) -> int:
    """Deterministic mathematical corroboration score (0..100)."""
    base = 45
    src_bonus = min(35, max(0, source_count - 1) * 14)
    tier_bonus = 15 if has_tier1 else 0
    conflict_penalty = len(set(conflicts or [])) * 12
    return max(0, min(100, base + src_bonus + tier_bonus - conflict_penalty))


def build_corroboration_report(
    live_pq: Path = LIVE_V6_PARQUET,
    v16_dir: Path = V16_DIR,
    api_out: Path = CORROBORATION_JSON,
) -> dict:
    v16_dir.mkdir(parents=True, exist_ok=True)
    api_out.parent.mkdir(parents=True, exist_ok=True)
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    if not live_pq.exists():
        empty = {
            "engine_version": "v16.0-sovereign-corroboration",
            "generated_at_utc": now_iso,
            "multi_source_clusters": 0,
            "conflicts_detected_count": 0,
            "clean_corroborated_count": 0,
            "avg_corroboration_score": 0.0,
            "conflict_breakdown": {},
            "top_corroborated": [],
            "top_conflicts": [],
        }
        api_out.write_text(json.dumps(empty, indent=2), encoding="utf-8")
        return empty

    con = duckdb.connect()
    cols_present = {r[0] for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{live_pq.as_posix()}')").fetchall()}
    prov_expr = "COALESCE(provenance_tier, '')" if "provenance_tier" in cols_present else "''"

    clusters_pq = v16_dir / "corroborated_conflicts.parquet"
    con.execute(
        f"""
        CREATE TEMP TABLE clustered AS
        WITH base AS (
            SELECT
                dedup_key,
                opportunity_name,
                category_l1,
                country,
                iso2,
                source_provider,
                COALESCE(source_trust, 80) AS source_trust,
                {prov_expr} AS provenance_tier,
                COALESCE(fee_usd, 0.0) AS fee_usd,
                LOWER(COALESCE(egypt_eligible, 'verify')) AS egypt_norm,
                TRY_CAST(deadline_iso AS DATE) AS d_iso,
                official_url,
                LOWER(COALESCE(funder_domain, '')) AS funder_domain,
                COALESCE(NULLIF(LOWER(TRIM(regexp_replace(regexp_replace(COALESCE(official_url, ''), '^https?://(www\\.)?', ''), '[?#].*$', ''))), ''), '') AS norm_url,
                LEFT(regexp_replace(LOWER(TRIM(regexp_replace(COALESCE(opportunity_name, ''), '[^a-zA-Z0-9 ]+', ' ', 'g'))), '\\s+', ' ', 'g'), 72) AS norm_title,
                COALESCE(iso2, 'XX') || '|' || COALESCE(NULLIF(simhash64, ''), dedup_key) AS sh_key
            FROM read_parquet('{live_pq.as_posix()}')
            WHERE status <> 'expired'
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
            SELECT *, MIN(dedup_key) OVER (PARTITION BY sh_key) AS grp_sh FROM url_merged
        ),
        pass2 AS (
            SELECT *, MIN(grp_sh) OVER (PARTITION BY url_key) AS grp_url FROM pass1
        ),
        keyed AS (
            SELECT
                *,
                CASE
                    WHEN LENGTH(norm_title) >= 18 THEN MIN(grp_url) OVER (PARTITION BY COALESCE(iso2, 'XX') || '|' || norm_title)
                    ELSE grp_url
                END AS cluster_key
            FROM pass2
        )
        SELECT
            cluster_key,
            ANY_VALUE(dedup_key) AS canonical_dedup_key,
            ANY_VALUE(opportunity_name) AS opportunity_name,
            ANY_VALUE(category_l1) AS category_l1,
            ANY_VALUE(country) AS country,
            ANY_VALUE(iso2) AS iso2,
            ANY_VALUE(official_url) AS official_url,
            CAST(COUNT(DISTINCT source_provider) AS INTEGER) AS source_count,
            string_agg(DISTINCT source_provider, '|') AS source_providers,
            BOOL_OR(provenance_tier = 'TIER_1_OFFICIAL' OR source_trust >= 95) AS has_tier1,
            MIN(fee_usd) AS min_fee_usd,
            MAX(fee_usd) AS max_fee_usd,
            BOOL_OR(egypt_norm = 'yes') AS has_eg_yes,
            BOOL_OR(egypt_norm = 'no') AS has_eg_no,
            MIN(d_iso) AS min_deadline_iso,
            MAX(d_iso) AS max_deadline_iso,
            CAST(COUNT(DISTINCT NULLIF(funder_domain, '')) AS INTEGER) AS distinct_domains
        FROM keyed
        GROUP BY cluster_key
        HAVING COUNT(DISTINCT source_provider) >= 2
        """
    )

    rows = con.execute(
        """
        SELECT
            cluster_key, canonical_dedup_key, opportunity_name, category_l1, country, iso2, official_url,
            source_count, source_providers, has_tier1, min_fee_usd, max_fee_usd,
            has_eg_yes, has_eg_no, min_deadline_iso, max_deadline_iso, distinct_domains
        FROM clustered
        ORDER BY source_count DESC, has_tier1 DESC
        """
    ).fetchall()

    enriched_rows: list[dict] = []
    breakdown = {
        "FEE_CONFLICT": 0,
        "EGYPT_ELIGIBILITY_CONFLICT": 0,
        "DEADLINE_CONFLICT": 0,
        "URL_DIVERGENCE": 0,
    }
    for r in rows:
        conflicts: list[str] = []
        min_fee, max_fee = float(r[10] or 0.0), float(r[11] or 0.0)
        if abs(max_fee - min_fee) > 1.0:
            conflicts.append("FEE_CONFLICT")
            breakdown["FEE_CONFLICT"] += 1
        if bool(r[12]) and bool(r[13]):
            conflicts.append("EGYPT_ELIGIBILITY_CONFLICT")
            breakdown["EGYPT_ELIGIBILITY_CONFLICT"] += 1
        if r[14] and r[15]:
            diff_days = abs((r[15] - r[14]).days)
            if diff_days > 7:
                conflicts.append("DEADLINE_CONFLICT")
                breakdown["DEADLINE_CONFLICT"] += 1
        if int(r[16] or 0) >= 2:
            conflicts.append("URL_DIVERGENCE")
            breakdown["URL_DIVERGENCE"] += 1

        score = compute_corroboration_score(
            source_count=int(r[7] or 2),
            has_tier1=bool(r[9]),
            conflicts=conflicts,
        )
        enriched_rows.append(
            {
                "cluster_key": r[0],
                "dedup_key": r[1],
                "opportunity_name": r[2],
                "category_l1": r[3],
                "country": r[4],
                "iso2": r[5],
                "official_url": r[6],
                "source_count": int(r[7] or 2),
                "source_providers": r[8],
                "has_tier1": bool(r[9]),
                "min_fee_usd": min_fee,
                "max_fee_usd": max_fee,
                "min_deadline_iso": str(r[14]) if r[14] else None,
                "max_deadline_iso": str(r[15]) if r[15] else None,
                "distinct_domains": int(r[16] or 0),
                "conflicts": conflicts,
                "conflict_count": len(conflicts),
                "corroboration_score": score,
            }
        )

    if enriched_rows:
        tmp_ndj = v16_dir / "_corrob_tmp.ndjson"
        tmp_ndj.write_text("\n".join(json.dumps(x, ensure_ascii=False) for x in enriched_rows), encoding="utf-8")
        con.execute(
            f"COPY (SELECT * FROM read_json_auto('{tmp_ndj.as_posix()}')) TO '{clusters_pq.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)"
        )
        tmp_ndj.unlink(missing_ok=True)
    else:
        con.execute(
            f"COPY (SELECT '' AS cluster_key, '' AS dedup_key, 0 AS source_count, 0 AS corroboration_score WHERE 1=0) TO '{clusters_pq.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)"
        )

    conflicts_rows = [x for x in enriched_rows if x["conflict_count"] > 0]
    clean_rows = sorted(
        [x for x in enriched_rows if x["conflict_count"] == 0],
        key=lambda x: (-x["corroboration_score"], -x["source_count"]),
    )
    avg_score = round(sum(x["corroboration_score"] for x in enriched_rows) / len(enriched_rows), 2) if enriched_rows else 0.0

    report = {
        "engine_version": "v16.0-sovereign-corroboration",
        "generated_at_utc": now_iso,
        "multi_source_clusters": len(enriched_rows),
        "conflicts_detected_count": len(conflicts_rows),
        "clean_corroborated_count": len(clean_rows),
        "avg_corroboration_score": avg_score,
        "conflict_breakdown": breakdown,
        "top_corroborated": clean_rows[:25],
        "top_conflicts": sorted(conflicts_rows, key=lambda x: (-x["conflict_count"], -x["source_count"]))[:25],
    }
    api_out.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    print(
        f"[corroboration-v16] multi_source={len(enriched_rows)} clean={len(clean_rows)} conflicts={len(conflicts_rows)} avg_score={avg_score}"
    )
    return report


if __name__ == "__main__":
    build_corroboration_report()
