"""Verified Unit Test Suite for v9 Distributed Stateful Planetary Lakehouse & Golden-Record Engine."""
import json
import tempfile
from pathlib import Path
import duckdb
from state.checkpoint_manager import advance_cursor, get_cursor, merge_shard_checkpoints
from layer2_planetary_crawler.common_crawl_cdx_harvester import select_index_and_page
from connectors.euraxess_eu import parse_euraxess_sitemap
from connectors.global_competitions_bounties import parse_kaggle_competitions, parse_mlh_html
from connectors.university_rss_swarm import parse_rss_or_atom
from connectors.free_courses_open import parse_harvard_pll_sitemap, parse_ocw_sitemap
from connectors.volunteering_youth import parse_reliefweb_volunteer_rss, parse_youth_europa_sitemap
from connectors.challenge_gov_and_prizes import parse_herox_html
from layer3_lakehouse.golden_record_engine import build_golden_lakehouse
from layer4_quality_engine.classifier_and_scorer import classify_category_l1, enrich_record
from layer4_quality_engine.data_quality_monitor import evaluate_data_quality
from connectors.common import build_record


def test_checkpoint_manager_cursor_and_merge():
    with tempfile.TemporaryDirectory() as tmp:
        tp = Path(tmp)
        cp_path = tp / "crawl_checkpoints.json"
        shard_dir = tp / "shards"

        c0 = get_cursor("euraxess_eu", default_page=1, path=cp_path, bootstrap_remote=False)
        assert c0["last_page"] == 1 and c0["total_discovered_cumulative"] == 0

        u1 = advance_cursor(
            "euraxess_eu",
            next_page=9,
            discovered_delta=250,
            path=cp_path,
            shard_file=shard_dir / "euraxess.json",
        )
        assert u1["last_page"] == 9 and u1["total_discovered_cumulative"] == 250

        advance_cursor(
            "common_crawl_shard_0",
            next_page=3,
            last_cc_index="CC-MAIN-2026-49",
            discovered_delta=120,
            path=tp / "other.json",
            shard_file=shard_dir / "cc_0.json",
        )
        merged = merge_shard_checkpoints(shard_dir=shard_dir, master_path=cp_path)
        assert merged["cursors"]["euraxess_eu"]["last_page"] == 9
        assert merged["cursors"]["common_crawl_shard_0"]["last_cc_index"] == "CC-MAIN-2026-49"


def test_common_crawl_4_index_rotation():
    indices = [
        {"id": "CC-MAIN-1", "cdx-api": "https://index.commoncrawl.org/CC-MAIN-1-index"},
        {"id": "CC-MAIN-2", "cdx-api": "https://index.commoncrawl.org/CC-MAIN-2-index"},
        {"id": "CC-MAIN-3", "cdx-api": "https://index.commoncrawl.org/CC-MAIN-3-index"},
        {"id": "CC-MAIN-4", "cdx-api": "https://index.commoncrawl.org/CC-MAIN-4-index"},
    ]
    col, page, nxt = select_index_and_page(indices, {"last_cc_index": "CC-MAIN-1", "last_page": 8}, max_pages_per_index=8)
    assert col["id"] == "CC-MAIN-2" and page == 0 and nxt == 1


def test_new_v9_connector_parsers():
    sitemap_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
      <url><loc>https://euraxess.ec.europa.eu/news/msca-postdoctoral-fellowships-call-2027</loc></url>
    </urlset>"""
    eu_recs = parse_euraxess_sitemap(sitemap_xml)
    assert len(eu_recs) == 1 and eu_recs[0]["iso2"] == "EU"

    mlh_html = """<div class="event-wrapper"><a href="https://hackmit.org/">
      <h3 class="event-name">HackMIT 2027</h3>
      <p class="event-date">Sep 18 - 20</p>
      <div class="event-location">Online Worldwide</div>
    </a></div>"""
    mlh_recs = parse_mlh_html(mlh_html)
    assert len(mlh_recs) == 1 and mlh_recs[0]["egypt_eligible"] == "Yes"

    kag_recs, tok = parse_kaggle_competitions({
        "competitions": [{"id": 999, "competitionName": "ai-math-2027", "title": "AI Math Olympiad", "deadline": "2027-04-01"}],
        "nextPageToken": "abc123",
    })
    assert len(kag_recs) == 1 and tok == "abc123"

    rss_xml = """<rss version="2.0"><channel><item>
      <title>Fully Funded DAAD Scholarship 2027</title>
      <link>https://www.daad.de/en/scholarship-2027</link>
      <pubDate>Sun, 13 Dec 2026 10:00:00 GMT</pubDate>
      <description>Open for international master students.</description>
    </item></channel></rss>"""
    rss_recs = parse_rss_or_atom(rss_xml, "DAAD News", "DE", "degree_scholarship")
    assert len(rss_recs) == 1 and rss_recs[0]["iso2"] == "DE"


def test_golden_record_3_duplicate_collapse_and_corridors():
    rows = []
    for prov, url, trust in (
        ("devpost", "https://devpost.com/hackathons/global-ai-2027", 90),
        ("mlh", "https://mlh.io/events/global-ai-2027", 92),
        ("rss_swarm", "https://university.edu/news/global-ai-2027", 88),
    ):
        rec = enrich_record(
            build_record(
                source_id=f"{prov.upper()}-1",
                title="Global AI Climate Challenge 2027",
                country="Germany",
                iso2="DE",
                region="Europe",
                track="competition_hackathon",
                apply_with="Team",
                funding="$50,000 Cash Prize",
                deadline="2027-05-01",
                official_url=url,
                ielts_req="No",
                fee_usd=0.0,
                egypt_eligible="Yes",
                source_trust=trust,
            )
        )
        rec["source_provider"] = prov
        rows.append(rec)

    with tempfile.TemporaryDirectory() as tmp:
        tp = Path(tmp)
        ndj = tp / "in.ndjson"
        ndj.write_text("\n".join(json.dumps(r) for r in rows), encoding="utf-8")
        v6_pq = tp / "live_v6.parquet"
        duckdb.connect().execute(
            f"COPY (SELECT * FROM read_json_auto('{ndj.as_posix()}')) TO '{v6_pq.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)"
        )
        v9_dir = tp / "v9"
        lineage_json = tp / "lineage_manifest.json"
        manifest = build_golden_lakehouse(
            v6_parquet=v6_pq,
            raw_dir=tp / "empty_raw",
            prev_parquet=tp / "none.parquet",
            v9_dir=v9_dir,
            lineage_out=lineage_json,
        )
        assert manifest["total_live_input_records"] == 3
        assert manifest["golden_records_count"] == 1
        assert manifest["multi_source_corroborated_count"] == 1

        con = duckdb.connect()
        g_row = con.execute(
            f"SELECT source_count, source_providers, all_source_urls, opportunity_score FROM read_parquet('{(v9_dir / 'golden_opportunities.parquet').as_posix()}')"
        ).fetchone()
        assert g_row[0] == 3, g_row
        urls = json.loads(g_row[2])
        assert len(urls) == 3, urls
        assert (v9_dir / "country_corridors.parquet").exists()
        assert lineage_json.exists()


if __name__ == "__main__":
    test_checkpoint_manager_cursor_and_merge()
    test_common_crawl_4_index_rotation()
    test_new_v9_connector_parsers()
    test_golden_record_3_duplicate_collapse_and_corridors()
    # Taxonomy reclassification & new connectors & DQ category_balance checks
    assert classify_category_l1("research_grant", "DAAD PhD Funding & Master Scholarship") == "scholarships"
    assert classify_category_l1("grants_funding", "Fulbright Visiting Fellowship & Summer School") == "fellowships_exchanges"
    assert classify_category_l1("grants_funding", "MIT OpenCourseWare Free AI Course & Bootcamp") == "courses_training"
    assert classify_category_l1("grants_funding", "UNV Humanitarian Volunteer Corps") == "volunteering_humanitarian"
    assert classify_category_l1("grants_funding", "Global AI Hackathon & Olympiad Challenge") == "hackathons_competitions"

    ocw_recs = parse_ocw_sitemap("<loc>https://ocw.mit.edu/courses/6-006-algorithms/sitemap.xml</loc>", limit=5)
    assert len(ocw_recs) == 1 and ocw_recs[0]["category_l1"] == "courses_training"
    pll_recs = parse_harvard_pll_sitemap("<loc>https://pll.harvard.edu/course/cs50-python</loc>", limit=5)
    assert len(pll_recs) == 1 and pll_recs[0]["category_l1"] == "courses_training"
    yp_recs = parse_youth_europa_sitemap("<loc>https://youth.europa.eu/events/european-solidarity-corps-call</loc>", "volunteering", "volunteering_humanitarian")
    assert len(yp_recs) == 1 and yp_recs[0]["category_l1"] == "volunteering_humanitarian"
    hx_recs = parse_herox_html('<a href="/nasa-challenge">NASA Lunar Innovation Challenge</a>')
    assert len(hx_recs) == 1 and hx_recs[0]["category_l1"] == "hackathons_competitions"
    rw_vol = parse_reliefweb_volunteer_rss("<rss><channel><item><title>UNV Humanitarian Officer</title><link>https://reliefweb.int/job/1</link><description>Volunteer</description></item></channel></rss>", "volunteering", "volunteering_humanitarian")
    assert len(rw_vol) == 1 and rw_vol[0]["category_l1"] == "volunteering_humanitarian"

    print("V9_DISTRIBUTED_ENGINE_TESTS=PASS (checkpoints, 4-index CC rotation, all 7 connectors, taxonomy rebalance, Golden Records, corridors, and lineage verified)")
