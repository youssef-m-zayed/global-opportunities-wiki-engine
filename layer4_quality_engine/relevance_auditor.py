"""Layer 4 (v11): Automated 10-Query Golden Relevance Gate & Snapshot Updater ($0)."""
import json
import os
import re
import time
from datetime import datetime, timezone
from pathlib import Path
from layer4_quality_engine.embed_and_sync import _vec_literal, embed_texts_batch_768

BENCHMARK_DOCS_JSON = Path(os.getenv("RELEVANCE_BENCHMARK_JSON", "docs/data/relevance_benchmark.json"))
BENCHMARK_OUT_JSON = Path(os.getenv("RELEVANCE_OUT_JSON", "data/out/relevance_benchmark.json"))
DQ_REPORT_JSON = Path(os.getenv("DQ_REPORT_JSON", "docs/data/dq_report.json"))
LINEAGE_JSON = Path(os.getenv("LINEAGE_MANIFEST_JSON", "docs/data/lineage_manifest.json"))

TOXIC_MILITARY_RE = re.compile(r"\b(naval medical research|naval research|darpa|department of defense|army research|air force research|\bnct0\d{5,})\b", re.I)

GOLDEN_QUERIES = [
    {
        "query": "nursing medical scholarship egypt",
        "allowed_top5": {"scholarships", "fellowships_exchanges", "courses_training"},
        "min_allowed": 2,
        "forbid_clinical": True,
        "forbid_domestic": True,
    },
    {
        "query": "fully funded undergraduate scholarship egypt",
        "allowed_top5": {"scholarships"},
        "min_allowed": 3,
        "forbid_clinical": True,
        "forbid_domestic": True,
    },
    {
        "query": "free artificial intelligence python course",
        "allowed_top5": {"courses_training"},
        "min_allowed": 3,
        "require_zero_fee": True,
        "forbid_clinical": True,
        "forbid_domestic": True,
    },
    {
        "query": "european solidarity corps youth volunteering",
        "allowed_top5": {"volunteering_humanitarian"},
        "min_allowed": 2,
        "forbid_clinical": True,
        "forbid_domestic": True,
    },
    {
        "query": "global hackathon coding competition prizes",
        "allowed_top5": {"hackathons_competitions"},
        "min_allowed": 3,
        "forbid_clinical": True,
        "forbid_domestic": True,
    },
    {
        "query": "clinical research fellowship",
        "allowed_top5": {"research_clinical", "fellowships_exchanges", "scholarships"},
        "min_allowed": 3,
        "forbid_clinical": False,
        "forbid_domestic": True,
    },
    {
        "query": "master scholarship germany daad",
        "allowed_top5": {"scholarships", "fellowships_exchanges"},
        "min_allowed": 3,
        "forbid_clinical": True,
        "forbid_domestic": True,
    },
    {
        "query": "startup grant africa",
        "allowed_top5": {"grants_funding", "fellowships_exchanges", "scholarships"},
        "min_allowed": 3,
        "forbid_clinical": True,
        "forbid_domestic": True,
    },
    {
        "query": "remote software internship",
        "allowed_top5": {"jobs_internships", "fellowships_exchanges", "courses_training"},
        "min_allowed": 3,
        "forbid_clinical": True,
        "forbid_domestic": True,
    },
    {
        "query": "public health training who",
        "allowed_top5": {"courses_training", "fellowships_exchanges", "scholarships", "grants_funding"},
        "min_allowed": 3,
        "forbid_clinical": True,
        "forbid_domestic": True,
    },
]


def evaluate_query_rows(spec: dict, rows: list[dict]) -> dict:
    """Pure deterministic evaluator shared across CI audit and unit tests."""
    top5 = list(rows or [])[:5]
    reasons: list[str] = []
    if not top5:
        return {"query": spec["query"], "passed": False, "reasons": ["no_results"], "top5": []}

    allowed_set = spec["allowed_top5"]
    allowed_hits = sum(1 for r in top5 if r.get("category_l1") in allowed_set)
    if allowed_hits < spec.get("min_allowed", 1):
        reasons.append(f"allowed_hits={allowed_hits}<{spec.get('min_allowed', 1)}")

    if spec.get("forbid_clinical"):
        clin = [r.get("opportunity_name") for r in top5 if r.get("category_l1") == "research_clinical" or r.get("opportunity_type") == "clinical_trial"]
        if clin:
            reasons.append(f"clinical_leak={len(clin)}")

    if spec.get("forbid_domestic"):
        dom = [
            r.get("opportunity_name")
            for r in top5
            if bool(r.get("restricted_domestic")) or TOXIC_MILITARY_RE.search(r.get("opportunity_name") or "")
        ]
        if dom:
            reasons.append(f"restricted_domestic_leak={len(dom)}")

    if spec.get("require_zero_fee"):
        free_hits = sum(1 for r in top5 if r.get("category_l1") in allowed_set and float(r.get("fee_usd") or 0) == 0.0)
        if free_hits < spec.get("min_allowed", 1):
            reasons.append(f"zero_fee_hits={free_hits}")

    return {
        "query": spec["query"],
        "passed": len(reasons) == 0,
        "reasons": reasons,
        "allowed_hits": allowed_hits,
        "top5": [
            {
                "dedup_key": r.get("dedup_key"),
                "opportunity_name": r.get("opportunity_name"),
                "category_l1": r.get("category_l1"),
                "country": r.get("country"),
                "egypt_eligible": r.get("egypt_eligible"),
                "fee_usd": float(r.get("fee_usd") or 0.0),
                "restricted_domestic": bool(r.get("restricted_domestic")),
                "opportunity_score": int(r.get("opportunity_score") or 0),
                "rrf_score": round(float(r.get("rrf_score") or 0.0), 4),
            }
            for r in top5
        ],
    }


def _collect_connector_health() -> dict:
    health = {"status": "HEALTHY", "dq_status": "UNKNOWN", "active_connectors": 0}
    try:
        if DQ_REPORT_JSON.exists():
            dq = json.loads(DQ_REPORT_JSON.read_text(encoding="utf-8"))
            health["dq_status"] = dq.get("health_status", "HEALTHY")
            health["expired_leak_count"] = dq.get("expired_leak_count", 0)
            health["provider_diversity_count"] = dq.get("provider_diversity_count", 0)
            if dq.get("health_status") == "DEGRADED":
                health["status"] = "DEGRADED"
        if LINEAGE_JSON.exists():
            lin = json.loads(LINEAGE_JSON.read_text(encoding="utf-8"))
            conns = lin.get("connectors") or lin.get("per_connector") or {}
            health["active_connectors"] = len(conns) if isinstance(conns, (dict, list)) else 0
    except Exception:
        pass
    return health


def run_relevance_audit(
    database_url: str = "",
    gemini_key: str = "",
    docs_out: Path = BENCHMARK_DOCS_JSON,
    data_out: Path = BENCHMARK_OUT_JSON,
) -> dict:
    db_url = (database_url or os.getenv("DATABASE_URL", "")).strip()
    g_key = (gemini_key or os.getenv("GEMINI_API_KEY", "")).strip()

    if not db_url:
        print("[relevance-v11] DATABASE_URL not set; skipping live benchmark.")
        return {"skipped": True}

    import psycopg

    q_texts = [spec["query"] for spec in GOLDEN_QUERIES]
    q_vecs = embed_texts_batch_768(q_texts, g_key) if g_key else [None] * len(q_texts)

    query_reports: list[dict] = []
    with psycopg.connect(db_url, autocommit=False) as pg:
        with pg.cursor() as cur:
            for spec, vec in zip(GOLDEN_QUERIES, q_vecs):
                q_lit = _vec_literal(vec) if vec else None
                t0 = time.perf_counter()
                cur.execute(
                    """
                    SELECT dedup_key, opportunity_name, category_l1, country, egypt_eligible,
                           fee_usd, restricted_domestic, opportunity_type, opportunity_score, rrf_score
                    FROM public.hybrid_search_opportunities(%s, %s::halfvec(768), NULL, NULL, FALSE, NULL, FALSE, 5, 0);
                    """,
                    (spec["query"], q_lit),
                )
                elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 1)
                rows = [
                    {
                        "dedup_key": r[0],
                        "opportunity_name": r[1],
                        "category_l1": r[2],
                        "country": r[3],
                        "egypt_eligible": r[4],
                        "fee_usd": float(r[5] or 0.0),
                        "restricted_domestic": bool(r[6]),
                        "opportunity_type": r[7],
                        "opportunity_score": int(r[8] or 0),
                        "rrf_score": float(r[9] or 0.0),
                    }
                    for r in cur.fetchall()
                ]
                res = evaluate_query_rows(spec, rows)
                res["latency_ms"] = elapsed_ms
                query_reports.append(res)

            passed = sum(1 for r in query_reports if r["passed"])
            total = len(query_reports)
            score_label = f"{passed}/{total} PASS"
            conn_health = _collect_connector_health()

            benchmark = {
                "engine_version": "v11.0-self-evolving-precision",
                "audited_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "passed_count": passed,
                "total_queries": total,
                "score_label": score_label,
                "connector_health": conn_health,
                "queries": query_reports,
            }

            cur.execute(
                """
                INSERT INTO public.system_telemetry_snapshot (id, relevance_benchmark_score, relevance_details, connector_health, updated_at)
                VALUES (1, %s, %s::jsonb, %s::jsonb, NOW())
                ON CONFLICT (id) DO UPDATE SET
                    relevance_benchmark_score = EXCLUDED.relevance_benchmark_score,
                    relevance_details = EXCLUDED.relevance_details,
                    connector_health = EXCLUDED.connector_health,
                    updated_at = NOW();
                """,
                (
                    score_label,
                    json.dumps({"passed_count": passed, "total_queries": total, "queries": [{"query": q["query"], "passed": q["passed"], "reasons": q["reasons"], "latency_ms": q["latency_ms"]} for q in query_reports]}),
                    json.dumps(conn_health),
                ),
            )
            cur.execute("SELECT public.refresh_v11_evolution_snapshot();")
            pg.commit()

    for path in (docs_out, data_out):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(benchmark, indent=2, ensure_ascii=False), encoding="utf-8")

    print(f"[relevance-v11] Golden Benchmark: {score_label}")
    for qr in query_reports:
        mark = "PASS" if qr["passed"] else f"FAIL ({','.join(qr['reasons'])})"
        print(f"  - [{mark}] {qr['query']} ({qr['latency_ms']}ms)")
    return benchmark


if __name__ == "__main__":
    run_relevance_audit()
