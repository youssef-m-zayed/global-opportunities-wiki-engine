"""Layer 3 (v4): DuckDB Planetary Lakehouse Builder + GitHub Pages Instant UI Feeds."""
import json
import os
from pathlib import Path
import duckdb
from layer4_quality_engine.classifier_and_scorer import enrich_record

RAW_DIR = Path(os.getenv("RAW_DATA_DIR", "data/raw"))
LAKEHOUSE_DIR = Path(os.getenv("LAKEHOUSE_DIR", "data/lakehouse"))
OUT_DIR = Path(os.getenv("OUT_DATA_DIR", "data/out"))
DOCS_DATA_DIR = Path(os.getenv("DOCS_DATA_DIR", "docs/data"))

for d in (OUT_DIR, LAKEHOUSE_DIR, DOCS_DATA_DIR):
    d.mkdir(parents=True, exist_ok=True)

GRAPH_TRACKS = ("research_funder_graph", "clinical_research_graph", "funder_and_aid_graph")


def pre_enrich_all() -> list[str]:
    enriched_dir = RAW_DIR / "_enriched"
    enriched_dir.mkdir(parents=True, exist_ok=True)
    out_files: list[str] = []
    for src in sorted(RAW_DIR.glob("*.ndjson")):
        if src.stat().st_size == 0:
            continue
        dst = enriched_dir / src.name
        with src.open("r", encoding="utf-8") as fin, dst.open("w", encoding="utf-8") as fout:
            for line in fin:
                line = line.strip()
                if not line:
                    continue
                rec = enrich_record(json.loads(line))
                fout.write(json.dumps(rec, ensure_ascii=False) + "\n")
        if dst.stat().st_size > 0:
            out_files.append(str(dst))
    return out_files


def run_lakehouse() -> dict:
    enriched_files = pre_enrich_all()
    if not enriched_files:
        raise FileNotFoundError(f"No non-empty .ndjson files found in {RAW_DIR}")

    con = duckdb.connect(":memory:")
    con.execute(
        "CREATE TABLE raw_all AS SELECT * FROM read_json_auto(?, format='newline_delimited', union_by_name=true);",
        [enriched_files],
    )

    con.execute(
        """
        CREATE TABLE deduped_all AS
        SELECT * EXCLUDE (rn1, rn2)
        FROM (
            SELECT
                *,
                ROW_NUMBER() OVER (PARTITION BY dedup_key ORDER BY source_trust DESC, last_verified_utc DESC) AS rn1,
                ROW_NUMBER() OVER (PARTITION BY simhash64 ORDER BY source_trust DESC, last_verified_utc DESC) AS rn2
            FROM raw_all
            WHERE official_url IS NOT NULL AND length(trim(official_url)) > 8
        )
        WHERE rn1 = 1 AND rn2 = 1;
        """
    )

    live_pq = LAKEHOUSE_DIR / "live_opportunities.parquet"
    graph_pq = LAKEHOUSE_DIR / "funder_and_award_graph.parquet"
    hive_dir = LAKEHOUSE_DIR / "hive_live"
    hive_dir.mkdir(parents=True, exist_ok=True)

    con.execute(f"COPY (SELECT * FROM deduped_all WHERE track NOT IN {GRAPH_TRACKS}) TO '{live_pq}' (FORMAT PARQUET, COMPRESSION ZSTD);")
    con.execute(f"COPY (SELECT * FROM deduped_all WHERE track IN {GRAPH_TRACKS}) TO '{graph_pq}' (FORMAT PARQUET, COMPRESSION ZSTD);")
    con.execute(
        f"""
        COPY (SELECT * FROM deduped_all WHERE track NOT IN {GRAPH_TRACKS})
        TO '{hive_dir}'
        (FORMAT PARQUET, PARTITION_BY (track, iso2), OVERWRITE_OR_IGNORE 1, COMPRESSION ZSTD);
        """
    )

    # Export top 2,500 highest-trust records as fast JSON for sub-100ms instant GitHub Pages first paint
    preview_cols = [
        "id", "opportunity_name", "country", "iso2", "region", "track",
        "funding", "ielts_req", "fee_usd", "egypt_eligible", "deadline",
        "official_url", "source_trust"
    ]
    cols_sql = ", ".join(preview_cols)
    preview_rows = con.execute(
        f"""
        SELECT {cols_sql}
        FROM deduped_all
        ORDER BY source_trust DESC, last_verified_utc DESC
        LIMIT 2500;
        """
    ).fetchall()
    preview_json = [dict(zip(preview_cols, row)) for row in preview_rows]
    (DOCS_DATA_DIR / "preview_opportunities.json").write_text(
        json.dumps(preview_json, ensure_ascii=False), encoding="utf-8"
    )

    map_rows = con.execute("SELECT iso2, COUNT(*) AS cnt FROM deduped_all GROUP BY iso2 ORDER BY cnt DESC;").fetchall()
    track_rows = con.execute("SELECT track, COUNT(*) AS cnt FROM deduped_all GROUP BY track ORDER BY cnt DESC;").fetchall()
    live_cnt = con.execute(f"SELECT COUNT(*) FROM deduped_all WHERE track NOT IN {GRAPH_TRACKS};").fetchone()[0]
    graph_cnt = con.execute(f"SELECT COUNT(*) FROM deduped_all WHERE track IN {GRAPH_TRACKS};").fetchone()[0]
    egypt_cnt = con.execute("SELECT COUNT(*) FROM deduped_all WHERE lower(egypt_eligible) = 'yes';").fetchone()[0]

    map_counts = {iso2: cnt for iso2, cnt in map_rows}
    stats = {
        "total_unique_records": live_cnt + graph_cnt,
        "live_opportunities_count": live_cnt,
        "funder_and_award_graph_count": graph_cnt,
        "egypt_eligible_count": egypt_cnt,
        "countries_covered": len([k for k in map_counts if k not in ("XX", "GL")]),
        "by_track": {t: c for t, c in track_rows},
        "top_iso2": dict(list(map_counts.items())[:30]),
    }

    for target_dir in (OUT_DIR, DOCS_DATA_DIR):
        (target_dir / "map_counts.json").write_text(json.dumps(map_counts, indent=2), encoding="utf-8")
        (target_dir / "stats.json").write_text(json.dumps(stats, indent=2), encoding="utf-8")

    print(f"[OK] Planetary Lakehouse v4 built: Total={live_cnt + graph_cnt} (Live={live_cnt}, Graph={graph_cnt}, Egypt={egypt_cnt})")
    return stats


if __name__ == "__main__":
    run_lakehouse()
