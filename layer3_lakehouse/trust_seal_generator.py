"""Moat v20: Cryptographic Merkle Root Knowledge Seal ($0 Tamper-Evident Integrity)."""
import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path

SEAL_OUT = Path(os.getenv("TRUST_SEAL_JSON", "docs/api/v1/trust_seal.json"))
SEAL_INPUTS = (
    Path("docs/data/stats.json"),
    Path("docs/api/v1/corroboration.json"),
    Path("docs/api/v1/growth_velocity.json"),
    Path("docs/api/v1/wiki/index.json"),
    Path("docs/api/v1/egypt_digest.json"),
    Path("docs/data/relevance_benchmark.json"),
)


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def compute_merkle_root(hex_leaves: list[str]) -> str:
    if not hex_leaves:
        return _sha256_bytes(b"empty-merkle-tree")
    nodes = list(hex_leaves)
    while len(nodes) > 1:
        if len(nodes) % 2 == 1:
            nodes.append(nodes[-1])
        nxt: list[str] = []
        for i in range(0, len(nodes), 2):
            nxt.append(_sha256_bytes((nodes[i] + "|" + nodes[i + 1]).encode("utf-8")))
        nodes = nxt
    return nodes[0]


def generate_trust_seal(
    *,
    inputs: tuple[Path, ...] = SEAL_INPUTS,
    out_path: Path = SEAL_OUT,
) -> dict:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    leaves: list[dict] = []
    leaf_hashes: list[str] = []
    total_archive = 0

    for p in inputs:
        if not p.exists():
            continue
        raw = p.read_bytes()
        h = _sha256_bytes(raw)
        leaves.append({"artifact": p.name, "bytes": len(raw), "sha256": h})
        leaf_hashes.append(h)
        if p.name == "stats.json":
            try:
                total_archive = int(json.loads(raw.decode("utf-8")).get("total_planetary_archive_count") or 0)
            except Exception:
                pass

    root = compute_merkle_root(leaf_hashes)
    seal = {
        "seal_version": "v20-merkle-knowledge-seal",
        "sealed_at_utc": now_iso,
        "merkle_root_sha256": root,
        "total_records_sealed": total_archive,
        "leaves_count": len(leaves),
        "leaves": leaves,
    }
    out_path.write_text(json.dumps(seal, indent=2), encoding="utf-8")
    print(f"[trust-seal-v20] merkle_root={root[:16]}... leaves={len(leaves)} records={total_archive:,}")
    return seal


if __name__ == "__main__":
    generate_trust_seal()
