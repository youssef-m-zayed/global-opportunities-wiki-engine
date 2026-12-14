"""Layer 3B (v6/v9): Sovereign 30-Column Cumulative DuckDB Lakehouse + Multi-Faceted Headless APIs ($0)."""
import csv
import json
import os
import shutil
from datetime import datetime, timezone
from pathlib import Path
import duckdb
import requests
from connectors.common import build_record
from layer4_quality_engine.classifier_and_scorer import enrich_record

RAW_DIR = Path(os.getenv("RAW_DATA_DIR", "data/raw"))
PREV_DIR = Path(os.getenv("PREV_DATA_DIR", "data/previous"))
LAKEHOUSE_DIR = Path(os.getenv("LAKEHOUSE_DIR", "data/lakehouse"))
OUT_DIR = Path(os.getenv("OUT_DATA_DIR", "data/out"))
DOCS_DATA_DIR = Path(os.getenv("DOCS_DATA_DIR", "docs/data"))
SEED_CSV = Path(os.getenv("LONGTAIL_SEED_CSV", "seeds/elite_global_programs_seed.csv"))
DRIVE_SEEDS_JSON = Path(os.getenv("DRIVE_DEEP_SYNC_JSON", "data/drive_deep_sync_seeds.json"))
ELIGIBILITY_CACHE_JSON = Path(os.getenv("ELIGIBILITY_CACHE_JSON", "data/cache/eligibility_cache.json"))
V7_RULES_NDJSON = Path(os.getenv("V7_RULES_NDJSON", "data/out/v7_eligibility_rules.ndjson"))

CAT_TO_TRACK = {
    "scholarships": "degree_scholarship",
    "fellowships_exchanges": "fellowship",
    "grants_funding": "research_grant",
    "jobs_internships": "internship",
    "hackathons_competitions": "competition_hackathon",
    "volunteering_humanitarian": "volunteering",
    "courses_training": "free_course",
    "research_clinical": "clinical_trial",
}

REPO = os.getenv("GITHUB_REPOSITORY", "youssef-m-zayed/global-opportunities-wiki-engine")
RELEASE_TAG = os.getenv("RELEASE_TAG", "latest-planetary-v6")
HF_DATASET_REPO = os.getenv("HF_DATASET_REPO", "").strip()

for d in (PREV_DIR, OUT_DIR, LAKEHOUSE_DIR, DOCS_DATA_DIR):
    d.mkdir(parents=True, exist_ok=True)


def download_previous_snapshot(filename: str) -> Path | None:
    dest = PREV_DIR / filename
    if dest.exists() and dest.stat().st_size > 1000:
        return dest

    candidate_urls: list[str] = []
    if HF_DATASET_REPO:
        candidate_urls.append(f"https://huggingface.co/datasets/{HF_DATASET_REPO}/resolve/main/lakehouse/{filename}")
    for tag in (RELEASE_TAG, "latest-planetary-v5", "latest-planetary-v4"):
        candidate_urls.append(f"https://github.com/{REPO}/releases/download/{tag}/{filename}")

    for url in candidate_urls:
        try:
            r = requests.get(url, timeout=45, stream=True)
            if r.status_code == 200:
                with dest.open("wb") as fh:
                    for chunk in r.iter_content(chunk_size=1024 * 256):
                        if chunk:
                            fh.write(chunk)
                if dest.stat().st_size > 1000:
                    print(f"[incremental-v6] Loaded previous {filename} from {url} ({dest.stat().st_size:,} bytes)")
                    return dest
        except Exception as exc:
            print(f"[incremental-v6] Could not fetch {url}: {exc}")
    return None


def load_cached_eligibility_rules() -> dict[str, dict]:
    by_slug: dict[str, dict] = {}
    if not ELIGIBILITY_CACHE_JSON.exists():
        ELIGIBILITY_CACHE_JSON.parent.mkdir(parents=True, exist_ok=True)
        cache_urls: list[str] = []
        if HF_DATASET_REPO:
            cache_urls.append(f"https://huggingface.co/datasets/{HF_DATASET_REPO}/resolve/main/state/eligibility_cache.json")
        cache_urls.append(f"https://github.com/{REPO}/releases/download/latest-planetary-v9/eligibility_cache.json")
        for url in cache_urls:
            try:
                r = requests.get(url, timeout=20)
                if r.status_code == 200 and isinstance(r.json(), dict):
                    ELIGIBILITY_CACHE_JSON.write_text(r.text, encoding="utf-8")
                    break
            except Exception:
                continue

    if ELIGIBILITY_CACHE_JSON.exists() and ELIGIBILITY_CACHE_JSON.stat().st_size > 2:
        try:
            cache_obj = json.loads(ELIGIBILITY_CACHE_JSON.read_text(encoding="utf-8"))
            for item in cache_obj.values():
                if isinstance(item, dict) and item.get("slug"):
                    by_slug[item["slug"]] = item
        except Exception:
            pass

    if V7_RULES_NDJSON.exists() and V7_RULES_NDJSON.stat().st_size > 0:
        for line in V7_RULES_NDJSON.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            try:
                item = json.loads(line)
                if item.get("slug"):
                    by_slug[item["slug"]] = item
            except Exception:
                continue
    return by_slug


def iter_elite_seed_records(now_iso: str, seed_csv: Path = SEED_CSV) -> list[dict]:
    if not seed_csv.exists():
        return []
    rules_by_slug = load_cached_eligibility_rules()
    out: list[dict] = []
    with seed_csv.open("r", encoding="utf-8", newline="") as fh:
        for row in csv.DictReader(fh):
            slug = (row.get("slug") or "").strip()
            cname = (row.get("canonical_name") or "").strip()
            org_name = (row.get("org_name") or "Official Portal").strip()
            iso2 = (row.get("country_iso2") or "XX").strip().upper()[:2]
            cat_l1 = (row.get("category_l1") or "scholarships").strip()
            recur = (row.get("recurrence_pattern") or "annual").strip()
            close_m = (row.get("typical_close_month") or "").strip()
            url = (row.get("official_url") or "").strip()
            if not slug or not cname or not url:
                continue

            rule = rules_by_slug.get(slug, {})
            eng_pol = (rule.get("english_test_policy") or "varies").lower()
            ielts_req = "No" if eng_pol in ("not_required", "moi_accepted", "waived_at_application") else "Varies"
            allow_iso = rule.get("eligible_iso2_allow") or []
            egypt_ok = "Yes" if ("ALL" in allow_iso or "EG" in allow_iso or iso2 == "EG") else "Verify"

            tui = rule.get("tuition_pct")
            stipend = rule.get("monthly_stipend_usd")
            if tui == 100 and stipend:
                funding = f"Fully Funded (100% Tuition + ${stipend:,}/mo)"
            elif tui == 100:
                funding = "Fully Funded (100% Tuition Waiver)"
            elif stipend:
                funding = f"Stipend ${stipend:,}/mo"
            else:
                funding = f"Tier-1 {cat_l1.replace('_', ' ').title()} ({org_name})"

            deadline = "Rolling" if recur == "rolling" else f"Annual Cycle (Month {close_m or 'Check Portal'})"
            rec = build_record(
                source_id=f"ELITE-{slug.upper()}",
                title=cname,
                country=iso2,
                iso2=iso2,
                region="Global",
                track=CAT_TO_TRACK.get(cat_l1, cat_l1),
                apply_with=org_name,
                funding=funding,
                deadline=deadline,
                official_url=url,
                ielts_req=ielts_req,
                fee_usd=0.0,
                egypt_eligible=egypt_ok,
                description=f"{cname} by {org_name} ({recur})",
                source_trust=99,
            )
            rec["category_l1"] = cat_l1
            rec["source_provider"] = "elite_wikidata_seed"
            rec = enrich_record(rec)
            rec["category_l1"] = cat_l1
            if rule.get("target_degrees"):
                rec["education_level"] = "|".join(str(d) for d in rule["target_degrees"])
            if tui == 100:
                rec["funding_type"] = "fully_funded"
            rec["ingested_at"] = now_iso
            out.append(rec)
    return out


def enrich_all_raw() -> Path:
    enriched_path = OUT_DIR / "enriched_all.ndjson"
    count = 0
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    with enriched_path.open("w", encoding="utf-8") as out_f:
        for ndjson_file in sorted(RAW_DIR.rglob("*.ndjson")):
            with ndjson_file.open("r", encoding="utf-8") as in_f:
                for line in in_f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        rec = json.loads(line)
                        rec = enrich_record(rec)
                        rec["ingested_at"] = now_iso
                        out_f.write(json.dumps(rec, ensure_ascii=False) + "\n")
                        count += 1
                    except Exception:
                        continue
        seed_recs = iter_elite_seed_records(now_iso)
        for rec in seed_recs:
            out_f.write(json.dumps(rec, ensure_ascii=False) + "\n")
            count += 1
        from connectors.google_sheet_master_bridge import load_drive_deep_sync_records
        drive_recs = load_drive_deep_sync_records()
        for rec in drive_recs:
            rec["ingested_at"] = now_iso
            out_f.write(json.dumps(rec, ensure_ascii=False) + "\n")
            count += 1
    print(f"[layer3-v6] Enriched {count:,} incoming records (including {len(seed_recs):,} elite seed + {len(drive_recs):,} drive_deep_sync) into canonical schema.")
    return enriched_path


def build_lakehouse() -> None:
    enriched = enrich_all_raw()
    if enriched.stat().st_size == 0:
        print("[layer3-v6] No incoming records; keeping existing feeds.")
        return

    con = duckdb.connect()
    con.execute(
        f"""
        CREATE TABLE incoming_raw AS
        SELECT * FROM read_json_auto('{enriched.as_posix()}', ignore_errors=true, union_by_name=true)
        """
    )

    prev_live = download_previous_snapshot("live_opportunities.parquet")
    prev_graph = download_previous_snapshot("funder_and_award_graph.parquet")
    prev_archive = download_previous_snapshot("archive_cycles.parquet")

    prev_keys_sql = "SELECT CAST(NULL AS VARCHAR) AS dedup_key WHERE 1=0"
    if prev_live:
        prev_keys_sql = f"SELECT dedup_key FROM read_parquet('{prev_live.as_posix()}')"
    con.execute(f"CREATE TABLE prev_live_keys AS {prev_keys_sql}")

    union_parts = ["SELECT * FROM incoming_raw"]
    if prev_live:
        union_parts.append(f"SELECT * FROM read_parquet('{prev_live.as_posix()}')")
    if prev_graph:
        union_parts.append(f"SELECT * FROM read_parquet('{prev_graph.as_posix()}')")

    con.execute(
        f"""
        CREATE TABLE all_records AS
        SELECT * FROM (
            {' UNION ALL BY NAME '.join(union_parts)}
        )
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY dedup_key
            ORDER BY COALESCE(opportunity_score, source_trust, 0) DESC, COALESCE(CAST(ingested_at AS VARCHAR), '') DESC
        ) = 1
        """
    )

    con.execute(
        """
        CREATE TABLE normalized_records AS
        SELECT
            dedup_key,
            COALESCE(simhash64, dedup_key) AS simhash64,
            COALESCE(id, dedup_key) AS id,
            COALESCE(source_provider, 'legacy') AS source_provider,
            COALESCE(opportunity_name, 'Untitled Opportunity') AS opportunity_name,
            (
                LOWER(COALESCE(source_provider, '')) = 'clinical_trials'
                OR LOWER(COALESCE(track, '')) IN ('clinical_trial', 'clinical_research_graph')
                OR LOWER(COALESCE(official_url, '')) LIKE '%clinicaltrials.gov%'
                OR (
                    REGEXP_MATCHES(LOWER(COALESCE(opportunity_name, '')), '(randomized\\s+(?:controlled\\s+)?trial|phase\\s+(?:i{1,3}|iv|[1-4])\\b|clinical\\s+trial|placebo|cohort\\s+study|double[- ]blind|^(?:evaluation\\s+of|comparing(?:\\s+of)?|comparison\\s+of|efficacy\\s+of|safety\\s+of|effect\\s+of)\\b)')
                    AND NOT REGEXP_MATCHES(LOWER(COALESCE(opportunity_name, '')), '\\b(scholarship|scholarships|fellowship|fellowships|bursary|tuition waiver|grant funding award)\\b')
                )
            ) AS _is_clinical,
            (
                REGEXP_MATCHES(LOWER(COALESCE(opportunity_name, '')), '\\b(naval medical research|naval research|department of defense|u\\.?s\\.?\\s+army|army research|air force research|darpa|\\bdod\\b|us citizens only|u\\.?s\\.?\\s+citizens only|citizens of the united states only|for u\\.?s\\.?\\s+nationals only|domestic applicants only|u\\.?s\\.?\\s+residents only|federal defense contract)\\b')
                OR (UPPER(COALESCE(eligible_nationalities, '')) = 'US' AND COALESCE(eligible_nationalities, '') NOT LIKE '%ALL%')
            ) AS restricted_domestic,
            CASE
                WHEN category_l1 = 'funder_graph' THEN 'funder_graph'
                WHEN LOWER(COALESCE(source_provider, '')) = 'clinical_trials'
                  OR LOWER(COALESCE(track, '')) IN ('clinical_trial', 'clinical_research_graph')
                  OR LOWER(COALESCE(official_url, '')) LIKE '%clinicaltrials.gov%'
                  OR (
                      REGEXP_MATCHES(LOWER(COALESCE(opportunity_name, '')), '(randomized\\s+(?:controlled\\s+)?trial|phase\\s+(?:i{1,3}|iv|[1-4])\\b|clinical\\s+trial|placebo|cohort\\s+study|double[- ]blind|^(?:evaluation\\s+of|comparing(?:\\s+of)?|comparison\\s+of|efficacy\\s+of|safety\\s+of|effect\\s+of)\\b)')
                      AND NOT REGEXP_MATCHES(LOWER(COALESCE(opportunity_name, '')), '\\b(scholarship|scholarships|fellowship|fellowships|bursary|tuition waiver|grant funding award)\\b')
                  ) THEN 'research_clinical'
                WHEN COALESCE(source_provider, '') IN ('elite_wikidata_seed', 'drive_deep_sync', 'google_sheet_master') AND category_l1 IS NOT NULL THEN category_l1
                WHEN REGEXP_MATCHES(LOWER(COALESCE(opportunity_name, '')), '\\b(scholarship|scholarships|bursary|tuition waiver|undergraduate|master|doctoral|phd funding)\\b') THEN 'scholarships'
                WHEN REGEXP_MATCHES(LOWER(COALESCE(opportunity_name, '')), '\\b(fellowship|fellowships|exchange|erasmus|summer school|residency|visiting)\\b') THEN 'fellowships_exchanges'
                WHEN REGEXP_MATCHES(LOWER(COALESCE(opportunity_name, '')), '\\b(course|courses|mooc|opencourseware|bootcamp|certification|training|academy)\\b') THEN 'courses_training'
                WHEN REGEXP_MATCHES(LOWER(COALESCE(opportunity_name, '')), '\\b(volunteer|volunteering|solidarity corps|civic service|unv)\\b') THEN 'volunteering_humanitarian'
                WHEN REGEXP_MATCHES(LOWER(COALESCE(opportunity_name, '')), '\\b(hackathon|hackathons|olympiad|challenge|prize competition)\\b') THEN 'hackathons_competitions'
                WHEN LOWER(COALESCE(track, '')) IN ('tech_internship', 'new_grad_tech', 'remote_job_internship', 'eu_job_internship', 'internship', 'humanitarian_job', 'jobs_internships')
                  OR REGEXP_MATCHES(LOWER(COALESCE(opportunity_name, '')), '\\b(internship|internships|software engineer|new grad|developer intern|engineering intern)\\b') THEN 'jobs_internships'
                ELSE COALESCE(category_l1, 'grants_funding')
            END AS category_l1,
            COALESCE(track, 'other') AS track,
            COALESCE(fields_of_study, 'all_fields') AS fields_of_study,
            COALESCE(apply_with, 'Official Portal') AS apply_with,
            COALESCE(education_level, 'open_any') AS education_level,
            COALESCE(eligible_nationalities, 'VERIFY') AS eligible_nationalities,
            COALESCE(egypt_eligible, 'Verify') AS _raw_egypt,
            COALESCE(ielts_req, 'Varies') AS ielts_req,
            COALESCE(gpa_heavy, 'No') AS gpa_heavy,
            COALESCE(funding_type, 'varies') AS funding_type,
            COALESCE(funding, 'Varies') AS funding,
            COALESCE(TRY_CAST(fee_usd AS DOUBLE), 0.0) AS fee_usd,
            COALESCE(TRY_CAST(zero_barrier_flag AS BOOLEAN), FALSE) AS _raw_zb,
            COALESCE(country, 'Global') AS country,
            COALESCE(NULLIF(iso2, ''), 'XX') AS iso2,
            COALESCE(region, 'Global') AS region,
            CASE
                WHEN LOWER(COALESCE(track, '')) = 'remote_job_internship'
                  OR LOWER(COALESCE(delivery_mode, '')) = 'remote_online'
                  OR LOWER(COALESCE(source_provider, '')) IN ('remotive', 'remoteok', 'jobicy')
                    THEN 'remote_online'
                ELSE COALESCE(delivery_mode, 'in_person')
            END AS delivery_mode,
            COALESCE(deadline, 'Rolling') AS deadline,
            CAST(deadline_iso AS VARCHAR) AS deadline_iso,
            TRY_CAST(days_to_deadline AS INTEGER) AS days_to_deadline,
            COALESCE(status, 'rolling') AS status,
            COALESCE(official_url, '') AS official_url,
            COALESCE(funder_domain, '') AS funder_domain,
            COALESCE(TRY_CAST(source_trust AS INTEGER), 80) AS source_trust,
            COALESCE(TRY_CAST(opportunity_score AS INTEGER), COALESCE(TRY_CAST(source_trust AS INTEGER), 75)) AS _raw_score,
            COALESCE(CAST(last_verified_utc AS VARCHAR), '') AS last_verified_utc,
            COALESCE(CAST(ingested_at AS VARCHAR), '') AS ingested_at
        FROM all_records
        """
    )

    con.execute(
        """
        CREATE TABLE clean_records AS
        SELECT
            dedup_key,
            simhash64,
            id,
            source_provider,
            opportunity_name,
            category_l1,
            CASE WHEN _is_clinical THEN 'clinical_trial' ELSE track END AS track,
            fields_of_study,
            apply_with,
            education_level,
            CASE WHEN restricted_domestic THEN COALESCE(NULLIF(iso2, 'XX'), 'US') ELSE eligible_nationalities END AS eligible_nationalities,
            CASE
                WHEN restricted_domestic THEN 'No'
                WHEN LOWER(_raw_egypt) = 'no' THEN 'No'
                WHEN LOWER(_raw_egypt) = 'yes' OR UPPER(iso2) = 'EG' OR eligible_nationalities LIKE '%ALL%' OR eligible_nationalities LIKE '%EG%' THEN 'Yes'
                ELSE 'Verify'
            END AS egypt_eligible,
            ielts_req,
            gpa_heavy,
            funding_type,
            funding,
            fee_usd,
            CASE WHEN _is_clinical OR restricted_domestic THEN FALSE ELSE _raw_zb END AS zero_barrier_flag,
            country,
            iso2,
            region,
            delivery_mode,
            deadline,
            deadline_iso,
            days_to_deadline,
            status,
            official_url,
            funder_domain,
            source_trust,
            CASE
                WHEN _is_clinical THEN LEAST(_raw_score, 65)
                WHEN restricted_domestic THEN LEAST(_raw_score, 70)
                ELSE _raw_score
            END AS opportunity_score,
            restricted_domestic,
            CASE
                WHEN _is_clinical THEN 'clinical_trial'
                WHEN restricted_domestic AND category_l1 = 'grants_funding' THEN 'domestic_grant'
                WHEN category_l1 = 'scholarships' THEN 'scholarship'
                WHEN category_l1 = 'fellowships_exchanges' THEN 'fellowship'
                WHEN category_l1 = 'courses_training' THEN 'course'
                WHEN category_l1 = 'hackathons_competitions' THEN 'hackathon'
                WHEN category_l1 = 'volunteering_humanitarian' THEN 'volunteering'
                WHEN category_l1 = 'jobs_internships' THEN 'job_internship'
                WHEN category_l1 = 'research_clinical' THEN 'clinical_research'
                WHEN category_l1 = 'funder_graph' THEN 'funder_graph'
                ELSE 'grant'
            END AS opportunity_type,
            last_verified_utc,
            ingested_at
        FROM normalized_records
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY COALESCE(iso2, 'XX'), COALESCE(simhash64, dedup_key)
            ORDER BY (
                CASE
                    WHEN _is_clinical THEN LEAST(_raw_score, 65)
                    WHEN restricted_domestic THEN LEAST(_raw_score, 70)
                    ELSE _raw_score
                END
            ) DESC
        ) = 1
        """
    )

    live_pq = LAKEHOUSE_DIR / "live_opportunities.parquet"
    graph_pq = LAKEHOUSE_DIR / "funder_and_award_graph.parquet"
    archive_pq = LAKEHOUSE_DIR / "archive_cycles.parquet"

    archive_sources = ["SELECT * FROM clean_records WHERE category_l1 <> 'funder_graph' AND status = 'expired'"]
    if prev_archive:
        archive_sources.append(f"SELECT * FROM read_parquet('{prev_archive.as_posix()}')")
    con.execute(
        f"""
        COPY (
            SELECT * FROM ({' UNION ALL BY NAME '.join(archive_sources)})
            QUALIFY ROW_NUMBER() OVER (PARTITION BY dedup_key ORDER BY COALESCE(CAST(ingested_at AS VARCHAR), '') DESC) = 1
        ) TO '{archive_pq.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    )

    con.execute(
        f"""
        COPY (
            SELECT * FROM clean_records
            WHERE category_l1 <> 'funder_graph'
              AND NOT (source_provider = 'grants_gov' AND status = 'expired')
            ORDER BY opportunity_score DESC, source_trust DESC
        ) TO '{live_pq.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    )
    con.execute(
        f"""
        COPY (
            SELECT * FROM clean_records
            WHERE category_l1 = 'funder_graph'
            ORDER BY source_trust DESC
        ) TO '{graph_pq.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    )

    hive_dir = LAKEHOUSE_DIR / "partitioned"
    if hive_dir.exists():
        shutil.rmtree(hive_dir)
    con.execute(
        f"""
        COPY (
            SELECT *, category_l1 AS part_category
            FROM clean_records
        ) TO '{hive_dir.as_posix()}' (FORMAT PARQUET, PARTITION_BY (part_category), COMPRESSION ZSTD)
        """
    )

    def count_group(col: str) -> dict[str, int]:
        rows = con.execute(
            f"SELECT {col}, COUNT(*) FROM clean_records WHERE category_l1 <> 'funder_graph' GROUP BY 1 ORDER BY 2 DESC"
        ).fetchall()
        return {str(k): int(v) for k, v in rows if k is not None}

    map_counts = count_group("iso2")
    facets = {
        "by_category_l1": count_group("category_l1"),
        "by_funding_type": count_group("funding_type"),
        "by_delivery_mode": count_group("delivery_mode"),
        "by_status": count_group("status"),
        "by_source_provider": count_group("source_provider"),
        "by_track": count_group("track"),
    }

    preview_cols = [
        "id", "opportunity_name", "category_l1", "opportunity_type", "restricted_domestic", "track", "fields_of_study",
        "education_level", "country", "iso2", "delivery_mode", "funding_type",
        "funding", "fee_usd", "ielts_req", "egypt_eligible", "zero_barrier_flag",
        "deadline", "deadline_iso", "status", "official_url", "source_trust",
        "opportunity_score", "source_provider", "ingested_at"
    ]
    preview_rows = con.execute(
        f"""
        SELECT {', '.join(preview_cols)}
        FROM clean_records
        WHERE category_l1 <> 'funder_graph' AND status <> 'expired'
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY source_provider
            ORDER BY opportunity_score DESC, source_trust DESC
        ) <= 100
        ORDER BY opportunity_score DESC, source_trust DESC
        LIMIT 1200
        """
    ).fetchall()
    preview_json = [dict(zip(preview_cols, row)) for row in preview_rows]

    new_today_rows = con.execute(
        f"""
        SELECT {', '.join('c.' + col for col in preview_cols)}
        FROM clean_records c
        LEFT JOIN prev_live_keys p ON c.dedup_key = p.dedup_key
        WHERE p.dedup_key IS NULL
          AND c.category_l1 <> 'funder_graph'
          AND c.status <> 'expired'
        ORDER BY c.opportunity_score DESC
        LIMIT 500
        """
    ).fetchall()
    new_today_json = [dict(zip(preview_cols, row)) for row in new_today_rows]

    egypt_rows = con.execute(
        f"""
        SELECT {', '.join(preview_cols)}
        FROM clean_records
        WHERE category_l1 <> 'funder_graph'
          AND status <> 'expired'
          AND zero_barrier_flag = TRUE
        ORDER BY opportunity_score DESC
        LIMIT 500
        """
    ).fetchall()
    egypt_json = [dict(zip(preview_cols, row)) for row in egypt_rows]

    total_clean = int(con.execute("SELECT COUNT(*) FROM clean_records").fetchone()[0])
    live_cnt = int(con.execute("SELECT COUNT(*) FROM clean_records WHERE category_l1 <> 'funder_graph' AND status <> 'expired'").fetchone()[0])
    archive_cnt = int(con.execute(f"SELECT COUNT(*) FROM read_parquet('{archive_pq.as_posix()}')").fetchone()[0])
    graph_cnt = total_clean - int(con.execute("SELECT COUNT(*) FROM clean_records WHERE category_l1 <> 'funder_graph'").fetchone()[0])
    egypt_cnt = int(
        con.execute("SELECT COUNT(*) FROM clean_records WHERE category_l1 <> 'funder_graph' AND LOWER(egypt_eligible) = 'yes'").fetchone()[0]
    )
    zero_barrier_cnt = int(
        con.execute("SELECT COUNT(*) FROM clean_records WHERE category_l1 <> 'funder_graph' AND zero_barrier_flag = TRUE").fetchone()[0]
    )

    owner, repo_name = REPO.split("/", 1)
    pages_base = f"https://{owner}.github.io/{repo_name}/data"
    stats = {
        "engine_version": "v13.0-sovereign-autonomous-moat",
        "schema_columns": 32,
        "updated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "total_unique_records": total_clean,
        "total_planetary_archive_count": live_cnt + archive_cnt + graph_cnt,
        "archive_cycles_count": archive_cnt,
        "live_opportunities_count": live_cnt,
        "funder_and_award_graph_count": graph_cnt,
        "egypt_eligible_count": egypt_cnt,
        "zero_barrier_egypt_count": zero_barrier_cnt,
        "new_discovered_this_run": len(new_today_json),
        "countries_covered": len(map_counts),
        "provider_diversity": len(facets["by_source_provider"]),
        "by_track": facets["by_track"],
        "by_category_l1": facets["by_category_l1"],
        "parquet_urls": {
            "live_opportunities": f"https://github.com/{REPO}/releases/download/{RELEASE_TAG}/live_opportunities.parquet",
            "archive_cycles": f"https://github.com/{REPO}/releases/download/{RELEASE_TAG}/archive_cycles.parquet",
            "funder_and_award_graph": f"https://github.com/{REPO}/releases/download/{RELEASE_TAG}/funder_and_award_graph.parquet",
        },
        "json_feeds": {
            "stats": f"{pages_base}/stats.json",
            "facets": f"{pages_base}/facets.json",
            "new_today": f"{pages_base}/new_today.json",
            "egypt_top_feed": f"{pages_base}/egypt_top_feed.json",
            "preview_opportunities": f"{pages_base}/preview_opportunities.json",
            "map_counts": f"{pages_base}/map_counts.json",
        },
    }

    for folder in (OUT_DIR, DOCS_DATA_DIR):
        (folder / "map_counts.json").write_text(json.dumps(map_counts, indent=2), encoding="utf-8")
        (folder / "stats.json").write_text(json.dumps(stats, indent=2), encoding="utf-8")
        (folder / "facets.json").write_text(json.dumps(facets, indent=2), encoding="utf-8")
        (folder / "preview_opportunities.json").write_text(json.dumps(preview_json, ensure_ascii=False, default=str), encoding="utf-8")
        (folder / "new_today.json").write_text(json.dumps(new_today_json, ensure_ascii=False, default=str), encoding="utf-8")
        (folder / "egypt_top_feed.json").write_text(json.dumps(egypt_json, ensure_ascii=False, default=str), encoding="utf-8")

    print(f"[layer3-v6] Sovereign Lakehouse Ready: total={total_clean:,}, live={live_cnt:,}, graph={graph_cnt:,}, zero_barrier={zero_barrier_cnt:,}, new_today={len(new_today_json):,}")


if __name__ == "__main__":
    build_lakehouse()
