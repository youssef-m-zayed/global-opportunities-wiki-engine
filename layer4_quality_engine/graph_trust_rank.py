"""Moat 5 (v13): Knowledge Graph TrustRank & Scam-Shield Engine ($0)."""
import json
import os
import re
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
import duckdb

LIVE_V6_PARQUET = Path(os.getenv("LIVE_PARQUET_PATH", "data/lakehouse/live_opportunities.parquet"))
EDGES_PARQUET = Path(os.getenv("V8_EDGES_PARQUET", "data/lakehouse/v8/master_graph_edges.parquet"))
V13_DIR = Path(os.getenv("V13_LAKEHOUSE_DIR", "data/lakehouse/v13"))
API_V1_DIR = Path(os.getenv("API_V1_DIR", "docs/api/v1"))

OFFICIAL_TRUST_TLDS = (".edu", ".gov", ".int", ".europa.eu", ".un.org", ".ac.uk", ".ac.jp", ".edu.eg", ".gov.eg")
SUSPICIOUS_SCAM_RE = re.compile(r"\b(processing fee|guaranteed visa|pay to apply|western union|crypto transfer|registration deposit)\b", re.I)


def compute_pagerank_trust(edges: list[tuple[str, str, float]], trusted_seeds: set[str], iters: int = 12) -> dict[str, float]:
    """Iterative TrustRank seeded by verified Tier-1 official nodes."""
    adj: dict[str, list[str]] = defaultdict(list)
    nodes: set[str] = set(trusted_seeds)
    for src, dst, _ in edges:
        if src and dst:
            adj[src].append(dst)
            nodes.add(src)
            nodes.add(dst)

    if not nodes:
        return {}
    seed_vec = {n: (1.0 / max(1, len(trusted_seeds)) if n in trusted_seeds else 0.0) for n in nodes}
    rank = dict(seed_vec)
    damping = 0.85

    for _ in range(iters):
        nxt = {n: (1.0 - damping) * seed_vec[n] for n in nodes}
        for src, targets in adj.items():
            share = damping * rank.get(src, 0.0) / len(targets)
            for dst in targets:
                nxt[dst] = nxt.get(dst, 0.0) + share
        rank = nxt

    max_r = max(rank.values()) if rank else 1.0
    if max_r <= 0:
        max_r = 1.0
    return {k: round(min(100.0, (v / max_r) * 100.0), 2) for k, v in rank.items()}


def evaluate_scam_risk_flags(row: dict) -> list[str]:
    flags: list[str] = []
    fee = float(row.get("fee_usd") or 0.0)
    tier = (row.get("provenance_tier") or "TIER_2_VERIFIED_AGGREGATOR").upper()
    url = (row.get("official_url") or "").lower()
    name = row.get("opportunity_name") or ""

    if fee > 0 and not any(t in url for t in OFFICIAL_TRUST_TLDS):
        flags.append("nonzero_fee_non_official_domain")
    if tier == "TIER_3_COMMUNITY_LEAD":
        flags.append("unverified_aggregator_lead")
    if SUSPICIOUS_SCAM_RE.search(f"{name} {row.get('funding', '')}"):
        flags.append("suspicious_payment_phrase")
    if url.startswith("http://") and ".edu" not in url and ".gov" not in url:
        flags.append("non_https_link")
    return flags


def build_trust_scores(
    live_pq: Path = LIVE_V6_PARQUET,
    edges_pq: Path = EDGES_PARQUET,
    v13_dir: Path = V13_DIR,
    api_dir: Path = API_V1_DIR,
) -> dict:
    v13_dir.mkdir(parents=True, exist_ok=True)
    api_dir.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()

    edges: list[tuple[str, str, float]] = []
    trusted_seeds: set[str] = set()
    if edges_pq.exists():
        for src, et, dst, w in con.execute(
            f"SELECT source_node, edge_type, target_node, weight FROM read_parquet('{edges_pq.as_posix()}')"
        ).fetchall():
            edges.append((str(src), str(dst), float(w or 1.0)))
            if any(t in str(src).lower() for t in OFFICIAL_TRUST_TLDS) or str(src).startswith("org_"):
                trusted_seeds.add(str(src))

    node_ranks = compute_pagerank_trust(edges, trusted_seeds)
    out_rows: list[dict] = []

    if live_pq.exists():
        cols_present = {r[0] for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{live_pq.as_posix()}')").fetchall()}
        tier_col = "provenance_tier" if "provenance_tier" in cols_present else "'TIER_2_VERIFIED_AGGREGATOR'"
        rows = con.execute(
            f"""
            SELECT dedup_key, opportunity_name, official_url, funder_domain, source_provider,
                   source_trust, fee_usd, funding, {tier_col} AS provenance_tier
            FROM read_parquet('{live_pq.as_posix()}')
            WHERE status <> 'expired' AND category_l1 <> 'funder_graph'
            ORDER BY opportunity_score DESC
            LIMIT 40000
            """
        ).fetchall()

        for dkey, name, url, fdom, prov, st_raw, fee, fund, tier in rows:
            flags = evaluate_scam_risk_flags({
                "opportunity_name": name,
                "official_url": url,
                "fee_usd": fee,
                "funding": fund,
                "provenance_tier": tier,
            })
            base_trust = int(st_raw or 75)
            graph_boost = node_ranks.get(f"org_{fdom}", 0.0) * 0.25 + node_ranks.get(f"opp_{dkey}", 0.0) * 0.25
            tier_bonus = 8 if tier == "TIER_1_OFFICIAL" or any(t in (url or "").lower() for t in OFFICIAL_TRUST_TLDS) else (2 if prov in ("elite_wikidata_seed", "drive_deep_sync") else 0)
            penalty = len(flags) * 18
            trust_rank = int(max(5, min(100, round(base_trust * 0.85 + graph_boost + tier_bonus - penalty))))
            out_rows.append({
                "dedup_key": dkey,
                "trust_rank": trust_rank,
                "scam_risk_flags": flags,
            })

    trust_pq = v13_dir / "trust_scores.parquet"
    nd_tmp = v13_dir / "_trust_tmp.ndjson"
    if out_rows:
        with nd_tmp.open("w", encoding="utf-8") as fh:
            for item in out_rows:
                fh.write(json.dumps(item) + "\n")
        con.execute(f"COPY (SELECT * FROM read_json_auto('{nd_tmp.as_posix()}')) TO '{trust_pq.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)")
        nd_tmp.unlink(missing_ok=True)

    flagged = sum(1 for r in out_rows if r["scam_risk_flags"])
    avg_tr = round(sum(r["trust_rank"] for r in out_rows) / max(1, len(out_rows)), 2)
    summary = {
        "updated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "scored_records": len(out_rows),
        "avg_trust_rank": avg_tr,
        "scam_shield_flagged_count": flagged,
        "graph_nodes_ranked": len(node_ranks),
    }
    (api_dir / "trust_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(f"[trustrank-v13] scored={len(out_rows)}, avg_trust_rank={avg_tr}, flagged={flagged}")
    return summary


if __name__ == "__main__":
    build_trust_scores()
