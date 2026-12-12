"""Layer 4: High-concurrency async HTTP liveness verifier (flags 404/410 dead links)."""
import asyncio
import json
import os
from pathlib import Path
import aiohttp

CONCURRENCY = int(os.getenv("LIVENESS_CONCURRENCY", "50"))
TIMEOUT_SEC = int(os.getenv("LIVENESS_TIMEOUT_SEC", "10"))


async def check_one(session: aiohttp.ClientSession, sem: asyncio.Semaphore, url: str) -> tuple[str, int]:
    async with sem:
        try:
            async with session.head(url, allow_redirects=True, timeout=TIMEOUT_SEC) as resp:
                if resp.status == 405:
                    async with session.get(url, allow_redirects=True, timeout=TIMEOUT_SEC) as gresp:
                        return url, gresp.status
                return url, resp.status
        except Exception:
            return url, 0


async def verify_urls(urls: list[str]) -> dict[str, int]:
    sem = asyncio.Semaphore(CONCURRENCY)
    headers = {"User-Agent": "GlobalOpportunitiesWikiBot/3.0 (+https://github.com/youssef-m-zayed/global-opportunities-wiki-engine)"}
    connector = aiohttp.TCPConnector(limit=CONCURRENCY, ssl=False)
    async with aiohttp.ClientSession(headers=headers, connector=connector) as session:
        tasks = [check_one(session, sem, u) for u in set(urls)]
        results = await asyncio.gather(*tasks)
    return dict(results)


def main() -> None:
    sample_path = Path(os.getenv("LIVENESS_INPUT_JSON", "data/out/sample_urls.json"))
    if not sample_path.exists():
        print(f"[INFO] No URL list at {sample_path}; skipping liveness check.")
        return
    urls = json.loads(sample_path.read_text(encoding="utf-8"))
    statuses = asyncio.run(verify_urls(urls))
    alive = sum(1 for code in statuses.values() if 200 <= code < 400)
    out = Path("data/out/liveness_report.json")
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps({"checked": len(statuses), "alive": alive, "statuses": statuses}, indent=2), encoding="utf-8")
    print(f"[OK] Checked {len(statuses)} URLs: {alive} alive.")


if __name__ == "__main__":
    main()
