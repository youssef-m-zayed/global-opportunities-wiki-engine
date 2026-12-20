"""Moat v16B: Immutable Growth Velocity Ledger & Pagination Cursor Observatory ($0)."""
import json
import os
from datetime import datetime, timezone
from pathlib import Path
import requests

LEDGER_PATH = Path(os.getenv("GROWTH_LEDGER_JSON", "data/archive/growth_ledger.json"))
API_VELOCITY_JSON = Path(os.getenv("GROWTH_VELOCITY_API_JSON", "docs/api/v1/growth_velocity.json"))
STATS_JSON = Path(os.getenv("DOCS_STATS_JSON", "docs/data/stats.json"))
LINEAGE_JSON = Path(os.getenv("LINEAGE_MANIFEST_JSON", "docs/data/lineage_manifest.json"))
CORROBORATION_JSON = Path(os.getenv("CORROBORATION_API_JSON", "docs/api/v1/corroboration.json"))
CHECKPOINTS_JSON = Path(os.getenv("CRAWL_CHECKPOINTS_PATH", "state/crawl_checkpoints.json"))
HEALTH_JSON = Path(os.getenv("DOCS_HEALTH_JSON", "docs/data/health.json"))
HF_DATASET_REPO = os.getenv("HF_DATASET_REPO", "").strip()
REPO = os.getenv("GITHUB_REPOSITORY", "youssef-m-zayed/global-opportunities-wiki-engine")
V9_RELEASE_TAG = os.getenv("V9_RELEASE_TAG", "latest-planetary-v9")

TRACKED_CURSORS = (
    "clinical_trials_v15",
    "nih_reporter_v15",
    "eu_funding_tenders_v15",
    "cordis_eu_v15",
    "iati_dportal_v15",
    "openalex_awards_v13",
    "openalex_funders_v13",
    "nsf_awards_offset_v13",
    "euraxess_eu",
    "sitemap_harvester",
    "free_courses_open",
    "volunteering_youth",
    "challenge_gov_and_prizes",
)


def _read_json(path: Path) -> dict:
    if path.exists() and path.stat().st_size > 2:
        try:
            d = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(d, dict):
                return d
        except Exception:
            pass
    return {}


def _bootstrap_remote_ledger(dest: Path) -> None:
    if dest.exists() and dest.stat().st_size > 2:
        return
    dest.parent.mkdir(parents=True, exist_ok=True)
    urls = []
    if HF_DATASET_REPO:
        urls.append(f"https://huggingface.co/datasets/{HF_DATASET_REPO}/resolve/main/archive/growth_ledger.json")
    urls.append(f"https://github.com/{REPO}/releases/download/{V9_RELEASE_TAG}/growth_ledger.json")
    for u in urls:
        try:
            r = requests.get(u, timeout=15)
            if r.status_code == 200:
                parsed = r.json()
                if isinstance(parsed, dict) and isinstance(parsed.get("snapshots"), list):
                    dest.write_text(json.dumps(parsed, indent=2), encoding="utf-8")
                    return
        except Exception:
            continue


def record_growth_snapshot(
    *,
    stats_path: Path = STATS_JSON,
    lineage_path: Path = LINEAGE_JSON,
    corrob_path: Path = CORROBORATION_JSON,
    checkpoints_path: Path = CHECKPOINTS_JSON,
    health_path: Path = HEALTH_JSON,
    ledger_path: Path = LEDGER_PATH,
    api_out: Path = API_VELOCITY_JSON,
    bootstrap_remote: bool = True,
) -> dict:
    if bootstrap_remote:
        _bootstrap_remote_ledger(ledger_path)
    ledger_path.parent.mkdir(parents=True, exist_ok=True)
    api_out.parent.mkdir(parents=True, exist_ok=True)

    ledger = _read_json(ledger_path)
    snapshots: list[dict] = list(ledger.get("snapshots") or [])

    stats = _read_json(stats_path)
    lineage = _read_json(lineage_path)
    corrob = _read_json(corrob_path)
    cps = (_read_json(checkpoints_path).get("cursors")) or {}
    health = _read_json(health_path)

    ts = str(stats.get("updated_at_utc") or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
    total_archive = int(stats.get("total_planetary_archive_count") or stats.get("total_unique_records") or 0)
    live_cnt = int(stats.get("live_opportunities_count") or 0)
    graph_cnt = int(stats.get("funder_and_award_graph_count") or 0)
    egypt_cnt = int(stats.get("egypt_eligible_count") or 0)
    zero_bar_cnt = int(stats.get("zero_barrier_egypt_count") or 0)
    countries_cnt = int(stats.get("countries_covered") or 0)
    providers_cnt = int(stats.get("provider_diversity") or 0)
    collapsed_dups = int(lineage.get("collapsed_duplicate_count") or 0)
    multi_src = int(corrob.get("multi_source_clusters") or lineage.get("multi_source_corroborated_count") or 0)
    conflicts_cnt = int(corrob.get("conflicts_detected_count") or 0)

    prev = snapshots[-1] if snapshots else None
    same_ts = bool(prev and prev.get("at_utc") == ts)
    baseline = (snapshots[-2] if (same_ts and len(snapshots) >= 2) else prev) if prev else None

    entry = {
        "at_utc": ts,
        "total_archive": total_archive,
        "live_opportunities": live_cnt,
        "graph_count": graph_cnt,
        "egypt_eligible": egypt_cnt,
        "zero_barrier_egypt": zero_bar_cnt,
        "countries_covered": countries_cnt,
        "provider_diversity": providers_cnt,
        "collapsed_duplicates": collapsed_dups,
        "multi_source_corroborated": multi_src,
        "conflicts_detected": conflicts_cnt,
        "connectors_healthy": int(health.get("healthy_count") or 0),
        "connectors_total": int(health.get("total_monitored") or 0),
        "net_archive_delta": (total_archive - int(baseline.get("total_archive", total_archive))) if baseline else 0,
        "net_live_delta": (live_cnt - int(baseline.get("live_opportunities", live_cnt))) if baseline else 0,
        "net_graph_delta": (graph_cnt - int(baseline.get("graph_count", graph_cnt))) if baseline else 0,
        "net_egypt_delta": (egypt_cnt - int(baseline.get("egypt_eligible", egypt_cnt))) if baseline else 0,
    }

    if same_ts:
        snapshots[-1] = entry
    else:
        snapshots.append(entry)
    snapshots = snapshots[-180:]

    ledger_out = {
        "version": "v16",
        "updated_at_utc": ts,
        "snapshot_count": len(snapshots),
        "snapshots": snapshots,
    }
    ledger_path.write_text(json.dumps(ledger_out, indent=2), encoding="utf-8")

    cursor_summary = {}
    for ck in TRACKED_CURSORS:
        if ck in cps and isinstance(cps[ck], dict):
            cursor_summary[ck] = {
                "last_page": int(cps[ck].get("last_page", 0)),
                "cumulative": int(cps[ck].get("total_discovered_cumulative", 0)),
                "last_run_utc": cps[ck].get("last_run_utc"),
            }

    velocity = {
        "engine_version": "v16.0-growth-velocity-observatory",
        "generated_at_utc": ts,
        "latest": entry,
        "active_cursors": cursor_summary,
        "history": snapshots[-30:],
    }
    api_out.write_text(json.dumps(velocity, indent=2), encoding="utf-8")
    print(
        f"[velocity-v16] archive={total_archive:,} (delta={entry['net_archive_delta']:+,}) live_delta={entry['net_live_delta']:+,} graph_delta={entry['net_graph_delta']:+,} cursors={len(cursor_summary)}"
    )
    return velocity


if __name__ == "__main__":
    record_growth_snapshot()
