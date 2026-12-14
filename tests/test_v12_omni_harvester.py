"""Verified Unit Test Suite for v12 Planetary Omni-Harvester ('No Source Left Behind')."""
import inspect
import json
from pathlib import Path
from connectors.country_sovereign_swarm import load_country_tlds, select_country_batch
from connectors.global_aggregators_swarm import VERIFIED_AGGREGATOR_FEEDS, parse_aggregator_feed_xml
from connectors.reddit_github_opportunities import parse_github_markdown_links
from connectors.ror_wikidata_harvester import parse_ror_items
from connectors.telegram_public_channels import parse_telegram_channel_html
from layer2_deep_extractor.official_url_unwrapper import clean_canonical_url, is_rejected_url, unwrap_official_url
from layer4_quality_engine.sync_parquet_to_postgres import prune_stale_hot_opportunities


def test_official_url_unwrapper_and_purity():
    cleaned = clean_canonical_url("https://daad.de/scholarship?id=5&utm_source=tg&fbclid=123#apply")
    assert cleaned == "https://daad.de/scholarship?id=5", cleaned
    assert is_rejected_url("https://www.facebook.com/sharer/sharer.php?u=x") is True
    assert is_rejected_url("https://doubleclick.net/ad") is True

    agg_html = """
    <div class="post">
      <a href="https://facebook.com/sharer/sharer.php">Share</a>
      <a href="https://scholars4dev.com/other-post">Related Post</a>
      <a href="https://ox.ac.uk/admissions/graduate/fees-and-funding/clarendon?utm_medium=agg">Official Website &amp; Apply Now</a>
    </div>
    """
    official, disc, tier = unwrap_official_url(
        "https://www.scholars4dev.com/12345/clarendon/?utm_source=rss",
        page_html_or_text=agg_html,
        follow_redirects=False,
        use_cache=False,
    )
    assert official == "https://ox.ac.uk/admissions/graduate/fees-and-funding/clarendon", official
    assert disc == "https://www.scholars4dev.com/12345/clarendon/", disc
    assert tier == "TIER_1_OFFICIAL", tier


def test_telegram_channels_seed_and_parser():
    cfg = json.loads(Path("seeds/telegram_public_channels.json").read_text(encoding="utf-8"))
    channels = cfg["verified_http_200_channels"]
    assert len(channels) >= 20, len(channels)

    sample_html = """
    <div class="tgme_widget_message" data-post="min7a/4021">
      <div class="tgme_widget_message_text">
        منحة دراسية ممولة بالكامل في جامعة الإسكندرية وألمانيا للطلاب من مصر بدون آيلتس 2026
        <a href="https://daad.de/en/egypt-scholarship/?utm_source=telegram">https://daad.de/en/egypt-scholarship/</a>
      </div>
    </div>
    <div class="tgme_widget_message" data-post="min7a/4010">
      <div class="tgme_widget_message_text">Older scholarship post already seen <a href="https://example.org/old">link</a></div>
    </div>
    """
    recs, max_id = parse_telegram_channel_html(
        sample_html,
        {"handle": "min7a", "region": "MENA", "category_hint": "scholarships"},
        last_seen_msg_id=4015,
        unwrap_links=True,
    )
    assert max_id == 4021
    assert len(recs) == 1, recs
    assert recs[0]["official_url"] == "https://daad.de/en/egypt-scholarship/", recs[0]
    assert recs[0]["discovery_source"] == "https://t.me/min7a/4021", recs[0]
    assert recs[0]["egypt_eligible"] == "Yes", recs[0]
    assert recs[0]["ielts_req"] == "No", recs[0]


def test_aggregators_github_ror_and_195_countries():
    assert len(VERIFIED_AGGREGATOR_FEEDS) >= 12
    rss_xml = """<rss><channel><item><title>MEXT Fully Funded Scholarship Japan</title><link>https://www.scholars4dev.com/mext-2026/</link><description>Worldwide open to international students, no IELTS required. <![CDATA[<a href="https://www.mext.go.jp/a_menu/koutou/ryugaku/">Official Scholarship Page</a>]]></description></item></channel></rss>"""
    items = parse_aggregator_feed_xml(rss_xml, {"id": "scholars4dev", "type": "rss"})
    assert len(items) == 1
    assert "mext.go.jp" in items[0]["content_html"]

    md = """
| Company | Role | Location | Application/Link | Date Posted |
| --- | --- | --- | --- | --- |
| Stripe | Software Engineering Intern | Remote / Global | <a href="https://stripe.com/jobs/intern?utm_source=gh">Apply</a> | Dec 12 |
"""
    gh_recs = parse_github_markdown_links(md, "simplify_test", "jobs_internships")
    assert len(gh_recs) == 1
    assert gh_recs[0]["official_url"] == "https://stripe.com/jobs/intern", gh_recs[0]
    assert gh_recs[0]["egypt_eligible"] == "Yes", gh_recs[0]

    ror_recs = parse_ror_items([
        {
            "id": "https://ror.org/012345",
            "names": [{"value": "Cairo University", "types": ["ror_display"]}],
            "links": [{"type": "website", "value": "https://cu.edu.eg"}],
            "locations": [{"geonames_details": {"country_code": "EG", "country_name": "Egypt"}}],
            "types": ["education"],
        }
    ])
    assert len(ror_recs) == 1 and ror_recs[0]["iso2"] == "EG" and ror_recs[0]["provenance_tier"] == "TIER_1_OFFICIAL"

    countries = load_country_tlds()
    assert len(countries) == 195, len(countries)
    assert len({c["iso2"] for c in countries}) == 195
    batch, nxt = select_country_batch(countries, 185, 20)
    assert len(batch) == 20 and nxt == 10


def test_cold_archive_and_hot_rotation_wiring():
    src_lh = Path("layer3_lakehouse/build_planetary_lakehouse.py").read_text(encoding="utf-8")
    for tok in ("archive_cycles.parquet", "total_planetary_archive_count", "archive_cycles_count"):
        assert tok in src_lh, f"Missing archive token: {tok}"

    sql_prune = inspect.getsource(prune_stale_hot_opportunities)
    assert "DELETE FROM public.opportunities" in sql_prune
    assert "INTERVAL '30 days'" in sql_prune

    wf_fast = Path(".github/workflows/fast_live_ingest_6h.yml").read_text(encoding="utf-8")
    for tok in ("telegram_public_channels", "global_aggregators_swarm", "reddit_github_opportunities", "archive_cycles.parquet"):
        assert tok in wf_fast, f"Missing fast workflow token: {tok}"

    wf_deep = Path(".github/workflows/deep_planetary_backfill_daily.yml").read_text(encoding="utf-8")
    for tok in ("ror_wikidata_harvester.py", "country_sovereign_swarm.py", "archive_cycles.parquet"):
        assert tok in wf_deep, f"Missing deep workflow token: {tok}"


if __name__ == "__main__":
    test_official_url_unwrapper_and_purity()
    test_telegram_channels_seed_and_parser()
    test_aggregators_github_ror_and_195_countries()
    test_cold_archive_and_hot_rotation_wiring()
    print("V12_OMNI_HARVESTER_TESTS=PASS (unwrapper, Telegram AR/EN, Aggregators, GitHub/ROR, 195 countries, Cold Archive & Hot Rotation verified)")
