"""Moat v19: Standalone SEO-Ready Static HTML Wikipedia Pages + Autonomous Egypt Action Digest ($0 CDN).

Turns pre-compiled v18 JSON Wiki Articles into real crawlable HTML pages:
  - docs/wiki/<dedup_key>.html   (Top 100 flagship opportunities, Schema.org JSON-LD, AR RTL + EN, Direct Apply)
  - docs/wiki/index.html         (Fast browseable encyclopedia directory)
  - docs/sitemap_wiki.xml        (Upgraded to real .html URLs for Google indexing)
  - docs/api/v1/egypt_digest.json (Top 25 zero-barrier Egypt-eligible opportunities with AR/EN digest copy)
"""
import html
import json
import os
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path

WIKI_JSON_DIR = Path(os.getenv("WIKI_OUT_DIR", "docs/api/v1/wiki"))
WIKI_HTML_DIR = Path(os.getenv("WIKI_HTML_DIR", "docs/wiki"))
SITEMAP_OUT = Path(os.getenv("WIKI_SITEMAP_XML", "docs/sitemap_wiki.xml"))
DIGEST_OUT = Path(os.getenv("EGYPT_DIGEST_JSON", "docs/api/v1/egypt_digest.json"))
SITE_BASE = os.getenv("PAGES_SITE_BASE", "https://youssef-m-zayed.github.io/global-opportunities-wiki-engine")
MAX_HTML_PAGES = int(os.getenv("WIKI_MAX_HTML_PAGES", "100"))


def _e(val) -> str:
    return html.escape("" if val is None else str(val), quote=True)


def render_article_html(doc: dict, site_base: str = SITE_BASE) -> str:
    dk = str(doc.get("dedup_key") or "")
    ib = doc.get("infobox") or {}
    art = doc.get("article") or {}
    ver = doc.get("verification") or {}
    clauses = list(doc.get("policy_clauses") or [])
    title = str(ib.get("title") or "Global Opportunity")
    apply_url = str(doc.get("direct_apply_url") or "#")
    overview_en = str(art.get("overview_en") or "")
    overview_ar = str(art.get("overview_ar") or "")
    why_en = str(art.get("why_it_matters_en") or "")
    why_ar = str(art.get("why_it_matters_ar") or "")
    steps_en = [str(s) for s in (art.get("steps_en") or [])]
    steps_ar = [str(s) for s in (art.get("steps_ar") or [])]
    fee_val = float(ib.get("fee_usd") or 0.0)
    fee_txt = "$0 (Free)" if fee_val == 0 else f"${fee_val:g}"
    jsonld = json.dumps(doc.get("schema_org_jsonld") or {}, ensure_ascii=False)
    corrob = ver.get("corroboration") or {}
    corrob_txt = f"{corrob.get('corroboration_score')}/100 ({corrob.get('source_count')} sources)" if corrob else "Single verified source"

    clauses_html = "".join(
        f'<div class="clause"><div class="clause-lbl">{_e(c.get("section_label"))} · {_e(c.get("doc_type"))}</div><p>{_e(c.get("chunk_text"))}</p></div>'
        for c in clauses[:5]
    ) or '<p class="muted">Direct portal verified — run live Edge AI extraction in the Studio for deeper PDF clauses.</p>'

    steps_ar_li = "".join(f"<li>{_e(s)}</li>" for s in steps_ar)
    steps_en_li = "".join(f"<li>{_e(s)}</li>" for s in steps_en)

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>{_e(title)} — Global Opportunities Wikipedia</title>
  <meta name="description" content="{_e(overview_en[:160])}" />
  <meta property="og:title" content="{_e(title)}" />
  <meta property="og:description" content="{_e(overview_en[:180])}" />
  <link rel="canonical" href="{_e(site_base)}/wiki/{_e(dk)}.html" />
  <script type="application/ld+json">{jsonld}</script>
  <style>
    body{{margin:0;font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif;background:#070b14;color:#e2e8f0;line-height:1.65}}
    .wrap{{max-width:1040px;margin:0 auto;padding:24px 16px}}
    .top{{display:flex;flex-wrap:wrap;justify-content:space-between;align-items:center;gap:12px;margin-bottom:20px}}
    a.brand{{color:#7dd3fc;text-decoration:none;font-weight:700}}
    .btn{{display:inline-block;padding:10px 18px;border-radius:10px;text-decoration:none;font-weight:600;font-size:14px}}
    .btn-apply{{background:#059669;color:#fff}}
    .btn-sec{{background:#1e293b;color:#cbd5e1;border:1px solid #334155}}
    .grid{{display:grid;grid-template-columns:1fr 310px;gap:20px}}
    @media(max-width:820px){{.grid{{grid-template-columns:1fr}}}}
    .card{{background:#0f172a;border:1px solid #1e293b;border-radius:14px;padding:18px;margin-bottom:16px}}
    h1{{margin:0 0 8px;font-size:24px;color:#fff}}
    h2{{margin:0 0 10px;font-size:16px;color:#7dd3fc}}
    .rtl{{direction:rtl;text-align:right}}
    table.info{{width:100%;border-collapse:collapse;font-size:13px}}
    table.info td{{padding:7px 4px;border-bottom:1px solid #1e293b;vertical-align:top}}
    table.info td.k{{color:#94a3b8;width:44%}}
    .badge{{display:inline-block;padding:2px 8px;border-radius:999px;font-size:11px;font-weight:600;background:#0c4a6e;color:#bae6fd;margin-right:6px}}
    .clause{{background:#020617;border:1px solid #1e293b;border-radius:8px;padding:10px;margin-bottom:8px;font-size:13px}}
    .clause-lbl{{color:#22d3ee;font-weight:600;font-size:12px;margin-bottom:4px}}
    .muted{{color:#94a3b8;font-size:13px}}
    ol{{padding-left:20px;margin:6px 0}}
    .rtl ol{{padding-left:0;padding-right:20px}}
  </style>
</head>
<body>
  <div class="wrap">
    <div class="top">
      <a class="brand" href="../">← Global Opportunities Wikipedia</a>
      <div>
        <a class="btn btn-sec" href="./index.html">Wiki Directory</a>
        <a class="btn btn-apply" href="{_e(apply_url)}" target="_blank" rel="noopener">Apply Officially ↗</a>
      </div>
    </div>
    <div class="grid">
      <main>
        <div class="card">
          <div>
            <span class="badge">{_e(ib.get("category_l1"))}</span>
            <span class="badge">{_e(ib.get("provenance_tier"))}</span>
            <span class="badge">TrustRank {_e(ib.get("trust_rank"))}/100</span>
          </div>
          <h1>{_e(title)}</h1>
          <p class="muted">Canonical Wiki ID: <code>{_e(dk)}</code> · Source: {_e(ib.get("source_provider"))} · Generated: {_e(doc.get("generated_at_utc"))}</p>
          <a class="btn btn-apply" href="{_e(apply_url)}" target="_blank" rel="noopener">Open Official Application Portal ↗</a>
        </div>

        <div class="card rtl">
          <h2>الملخص الشامل (عربي)</h2>
          <p>{_e(overview_ar)}</p>
          <p style="color:#6ee7b7;font-size:13px"><strong>لماذا هذه الفرصة مميزة:</strong> {_e(why_ar)}</p>
          <h2>خطوات التقديم العملية</h2>
          <ol>{steps_ar_li}</ol>
        </div>

        <div class="card">
          <h2>Executive Overview (English)</h2>
          <p>{_e(overview_en)}</p>
          <p style="color:#6ee7b7;font-size:13px"><strong>Why it matters:</strong> {_e(why_en)}</p>
          <h2>Step-by-Step Application Playbook</h2>
          <ol>{steps_en_li}</ol>
        </div>

        <div class="card">
          <h2>Cited Official Policy &amp; PDF Clauses</h2>
          {clauses_html}
        </div>
      </main>
      <aside>
        <div class="card">
          <h2>Fact Infobox</h2>
          <table class="info">
            <tr><td class="k">Host</td><td>{_e(ib.get("host"))}</td></tr>
            <tr><td class="k">Country</td><td>{_e(ib.get("country"))} ({_e(ib.get("iso2"))})</td></tr>
            <tr><td class="k">Funding</td><td>{_e(ib.get("funding"))}</td></tr>
            <tr><td class="k">Application Fee</td><td>{_e(fee_txt)}</td></tr>
            <tr><td class="k">Egypt Eligible</td><td><strong>{_e(ib.get("egypt_eligible"))}</strong></td></tr>
            <tr><td class="k">English / IELTS</td><td>{_e(ib.get("english_policy"))}</td></tr>
            <tr><td class="k">Deadline</td><td>{_e(ib.get("deadline"))}</td></tr>
            <tr><td class="k">Status</td><td>{_e(ib.get("status"))}</td></tr>
            <tr><td class="k">Corroboration</td><td>{_e(corrob_txt)}</td></tr>
            <tr><td class="k">Revisions Tracked</td><td>{_e(ver.get("revisions_count", 0))}</td></tr>
          </table>
          <div style="margin-top:14px">
            <a class="btn btn-sec" style="width:100%;box-sizing:border-box;text-align:center" href="../#wiki={_e(dk)}">Open Interactive Dossier ⚡</a>
          </div>
        </div>
      </aside>
    </div>
  </div>
</body>
</html>"""


def render_wiki_html_bundle(
    *,
    json_dir: Path = WIKI_JSON_DIR,
    html_dir: Path = WIKI_HTML_DIR,
    sitemap_out: Path = SITEMAP_OUT,
    digest_out: Path = DIGEST_OUT,
    site_base: str = SITE_BASE,
    max_pages: int = MAX_HTML_PAGES,
) -> dict:
    html_dir.mkdir(parents=True, exist_ok=True)
    digest_out.parent.mkdir(parents=True, exist_ok=True)
    index_file = json_dir / "index.json"
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    if not index_file.exists():
        return {"rendered_html_pages": 0, "digest_items": 0}

    idx = json.loads(index_file.read_text(encoding="utf-8"))
    items = list(idx.get("items") or [])
    rendered_items: list[dict] = []

    for it in items:
        if len(rendered_items) >= max_pages:
            break
        dk = str(it.get("dedup_key") or "")
        doc_path = json_dir / f"{dk}.json"
        if not dk or not doc_path.exists():
            continue
        doc = json.loads(doc_path.read_text(encoding="utf-8"))
        (html_dir / f"{dk}.html").write_text(render_article_html(doc, site_base=site_base), encoding="utf-8")
        rendered_items.append(it)

    # Standalone Wiki Directory index.html
    cards = "".join(
        f'<a class="item" href="./{_e(it["dedup_key"])}.html">'
        f'<div class="t">{_e(it["title"])}</div>'
        f'<div class="m">{_e(it["category_l1"])} · {_e(it["country"])} ({_e(it["iso2"])}) · EG: {_e(it["egypt_eligible"])} · Fee: ${_e(it["fee_usd"])} · TR {_e(it["trust_rank"])}</div>'
        f'</a>'
        for it in rendered_items
    )
    dir_html = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Global Opportunities Wikipedia — Directory ({len(rendered_items)} Compiled Pages)</title>
  <style>
    body{{margin:0;font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif;background:#070b14;color:#e2e8f0}}
    .wrap{{max-width:980px;margin:0 auto;padding:24px 16px}}
    a.brand{{color:#7dd3fc;text-decoration:none;font-weight:700}}
    h1{{color:#fff;font-size:24px;margin:14px 0 6px}}
    .sub{{color:#94a3b8;font-size:13px;margin-bottom:20px}}
    a.item{{display:block;padding:13px 16px;margin-bottom:10px;background:#0f172a;border:1px solid #1e293b;border-radius:12px;text-decoration:none;color:#e2e8f0}}
    a.item:hover{{border-color:#38bdf8}}
    .t{{font-weight:600;color:#fff;font-size:15px}}
    .m{{color:#94a3b8;font-size:12px;margin-top:4px}}
  </style>
</head>
<body>
  <div class="wrap">
    <a class="brand" href="../">← Back to Live Search Studio</a>
    <h1>Global Opportunities Wikipedia Directory</h1>
    <div class="sub">{len(rendered_items)} standalone SEO-indexed bilingual articles (AR/EN) · Updated {_e(now_iso)}</div>
    {cards}
  </div>
</body>
</html>"""
    (html_dir / "index.html").write_text(dir_html, encoding="utf-8")

    # Upgrade SEO XML sitemap to point to real .html pages
    urlset = ET.Element("urlset", xmlns="http://www.sitemaps.org/schemas/sitemap/0.9")
    for loc, prio in ((f"{site_base}/", "1.0"), (f"{site_base}/wiki/index.html", "0.9")):
        u = ET.SubElement(urlset, "url")
        ET.SubElement(u, "loc").text = loc
        ET.SubElement(u, "lastmod").text = now_iso[:10]
        ET.SubElement(u, "priority").text = prio
    for it in rendered_items:
        u = ET.SubElement(urlset, "url")
        ET.SubElement(u, "loc").text = f"{site_base}/wiki/{it['dedup_key']}.html"
        ET.SubElement(u, "lastmod").text = now_iso[:10]
        ET.SubElement(u, "priority").text = "0.8"
    ET.ElementTree(urlset).write(sitemap_out, encoding="utf-8", xml_declaration=True)

    # Autonomous Egypt Zero-Barrier Action Digest (Top 25)
    eg_zero = [
        it for it in items
        if str(it.get("egypt_eligible") or "").lower() == "yes"
        and float(it.get("fee_usd") or 0) == 0.0
    ]
    top_digest = sorted(
        eg_zero,
        key=lambda x: (-int(x.get("trust_rank") or 0), -int(x.get("policy_clauses_count") or 0), x.get("title") or ""),
    )[:25]
    digest_doc = {
        "engine_version": "v19.0-egypt-action-digest",
        "generated_at_utc": now_iso,
        "total_items": len(top_digest),
        "items": [
            {
                **it,
                "wiki_html_url": f"{site_base}/wiki/{it['dedup_key']}.html" if it in rendered_items else f"{site_base}/#wiki={it['dedup_key']}",
                "share_ar": f"🎓 {it['title']} ({it['country']}) — رسوم $0 · مؤهلة لمصر · موثوقية {it['trust_rank']}/100 · قدّم: {it['official_url']}",
                "share_en": f"{it['title']} ({it['country']}) — $0 fee · Egypt Eligible · TrustRank {it['trust_rank']}/100 · Apply: {it['official_url']}",
            }
            for it in top_digest
        ],
    }
    digest_out.write_text(json.dumps(digest_doc, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"[wiki-html-v19] rendered={len(rendered_items)} sitemap={sitemap_out} digest={len(top_digest)}")
    return {"rendered_html_pages": len(rendered_items), "digest_items": len(top_digest)}


if __name__ == "__main__":
    render_wiki_html_bundle()
