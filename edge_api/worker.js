// Stage 3: Cloudflare Workers Global Edge API ($0 — 100K req/day + Edge Cache)
export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const cors = {
      "Access-Control-Allow-Origin": "*",
      "Content-Type": "application/json; charset=utf-8",
      "Cache-Control": "public, max-age=300",
    };

    const base = env.PAGES_BASE || "https://youssef-m-zayed.github.io/global-opportunities-wiki-engine/data";
    if (url.pathname === "/api/stats") {
      const r = await fetch(`${base}/stats.json`, { cf: { cacheTtl: 300 } });
      return new Response(await r.text(), { headers: cors });
    }
    if (url.pathname === "/api/facets") {
      const r = await fetch(`${base}/facets.json`, { cf: { cacheTtl: 300 } });
      return new Response(await r.text(), { headers: cors });
    }

    const feed = url.searchParams.get("feed") === "new" ? "new_today.json"
      : url.searchParams.get("feed") === "egypt" ? "egypt_top_feed.json"
      : "preview_opportunities.json";

    const r = await fetch(`${base}/${feed}`, { cf: { cacheTtl: 300 } });
    let rows = await r.json();

    const cat = (url.searchParams.get("category") || "").toLowerCase();
    const q = (url.searchParams.get("q") || "").toLowerCase();
    const egypt = url.searchParams.get("egypt") === "1";
    const zero = url.searchParams.get("zero_barrier") === "1";
    const limit = Math.min(Number(url.searchParams.get("limit") || 50), 500);

    rows = rows.filter((x) => {
      if (cat && String(x.category_l1 || "").toLowerCase() !== cat) return false;
      if (egypt && String(x.egypt_eligible || "").toLowerCase() !== "yes") return false;
      if (zero && !x.zero_barrier_flag) return false;
      if (q && !`${x.opportunity_name || ""} ${x.country || ""} ${x.fields_of_study || ""}`.toLowerCase().includes(q)) return false;
      return true;
    });

    return new Response(JSON.stringify({ count: rows.length, items: rows.slice(0, limit) }), { headers: cors });
  },
};
