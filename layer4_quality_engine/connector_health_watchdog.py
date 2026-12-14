"""Moat 4 (v13): Self-Healing Connector Health Watchdog & Auto-Quarantine ($0)."""
import json
import os
from datetime import datetime, timezone
from pathlib import Path
import duckdb

LINEAGE_JSON = Path(os.getenv("LINEAGE_MANIFEST_JSON", "docs/data/lineage_manifest.json"))
RAW_DIR = Path(os.getenv("RAW_DATA_DIR", "data/raw"))
LIVE_PQ = Path(os.getenv("LIVE_PARQUET_PATH", "data/lakehouse/live_opportunities.parquet"))
HEALTH_STATE_JSON = Path(os.getenv("CONNECTOR_HEALTH_STATE_JSON", "state/connector_health.json"))
DOCS_HEALTH_JSON = Path(os.getenv("DOCS_HEALTH_JSON", "docs/data/health.json"))
API_HEALTH_JSON = Path(os.getenv("API_HEALTH_JSON", "docs/api/v1/health.json"))

CONSECUTIVE_FAILURE_QUARANTINE = 3


def update_connector_health(
    connector_runs: dict[str, dict] | None = None,
    state_path: Path = HEALTH_STATE_JSON,
    docs_out: Path = DOCS_HEALTH_JSON,
    api_out: Path = API_HEALTH_JSON,
    live_pq: Path = LIVE_PQ,
) -> dict:
    """Record rolling 7-run connector telemetry and auto-quarantine 3-strike failures."""
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    prev_state = {}
    if state_path.exists() and state_path.stat().st_size > 2:
        try:
            prev_state = json.loads(state_path.read_text(encoding="utf-8"))
        except Exception:
            prev_state = {}

    connectors: dict[str, dict] = prev_state.get("connectors", {})

    observed = dict(connector_runs or {})
    if not observed and RAW_DIR.exists():
        for f in sorted(RAW_DIR.glob("*.ndjson")):
            cname = f.stem
            lines = [ln for ln in f.read_text(encoding="utf-8", errors="ignore").splitlines() if ln.strip()]
            t1_cnt = 0
            for ln in lines[:200]:
                try:
                    obj = json.loads(ln)
                    if obj.get("provenance_tier") == "TIER_1_OFFICIAL" or int(obj.get("source_trust") or 0) >= 90:
                        t1_cnt += 1
                except Exception:
                    continue
            t1_ratio = round(t1_cnt / max(1, min(len(lines), 200)), 3)
            observed[cname] = {
                "yield_count": len(lines),
                "http_error_rate": 0.0 if lines else 1.0,
                "duration_sec": 0.0,
                "tier1_ratio": t1_ratio,
            }

    if not observed and live_pq.exists():
        con = duckdb.connect()
        for prov, cnt in con.execute(
            f"SELECT source_provider, COUNT(*) FROM read_parquet('{live_pq.as_posix()}') GROUP BY 1 LIMIT 50"
        ).fetchall():
            observed[str(prov)] = {
                "yield_count": int(cnt),
                "http_error_rate": 0.0,
                "duration_sec": 0.0,
                "tier1_ratio": 0.85,
            }

    for cname, metrics in observed.items():
        entry = connectors.get(cname, {"history": [], "consecutive_failures": 0, "status": "healthy"})
        y = int(metrics.get("yield_count", 0))
        err_rate = float(metrics.get("http_error_rate", 0.0))
        failed = (y == 0 and err_rate >= 0.5) or err_rate >= 0.9

        hist = list(entry.get("history") or [])
        hist.append({
            "at_utc": now_iso,
            "yield_count": y,
            "http_error_rate": round(err_rate, 3),
            "duration_sec": round(float(metrics.get("duration_sec", 0.0)), 2),
            "tier1_ratio": round(float(metrics.get("tier1_ratio", 0.0)), 3),
            "failed": failed,
        })
        hist = hist[-7:]

        consec = 0 if not failed else int(entry.get("consecutive_failures", 0)) + 1
        if consec >= CONSECUTIVE_FAILURE_QUARANTINE:
            st = "degraded"
            diag = f"Auto-quarantined after {consec} consecutive zero-yield/error runs"
        elif failed:
            st = "warning"
            diag = "Transient zero yield or HTTP error detected; monitoring recovery"
        else:
            st = "healthy"
            diag = "OK"

        connectors[cname] = {
            "status": st,
            "consecutive_failures": consec,
            "last_yield": y,
            "last_checked_utc": now_iso,
            "diagnostic": diag,
            "history": hist,
        }

    degraded = sorted([k for k, v in connectors.items() if v.get("status") == "degraded"])
    healthy_cnt = sum(1 for v in connectors.values() if v.get("status") == "healthy")
    overall = "HEALTHY" if not degraded else "DEGRADED_PARTIAL"

    report = {
        "engine_version": "v13.0-watchdog",
        "checked_at_utc": now_iso,
        "overall_status": overall,
        "total_monitored": len(connectors),
        "healthy_count": healthy_cnt,
        "degraded_quarantined_count": len(degraded),
        "quarantined_connectors": degraded,
        "connectors": connectors,
    }

    for out in (state_path, docs_out, api_out):
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(report, indent=2), encoding="utf-8")

    print(f"[watchdog-v13] status={overall} monitored={len(connectors)} healthy={healthy_cnt} quarantined={len(degraded)}")
    return report


def is_connector_quarantined(name: str, state_path: Path = HEALTH_STATE_JSON) -> bool:
    if not state_path.exists():
        return False
    try:
        data = json.loads(state_path.read_text(encoding="utf-8"))
        return (data.get("connectors", {}).get(name, {}).get("status") == "degraded")
    except Exception:
        return False


if __name__ == "__main__":
    update_connector_health()
