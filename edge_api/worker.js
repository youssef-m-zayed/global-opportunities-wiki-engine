// SS Global Opportunities Wikipedia v14 — Edge Deep Search, Neural Reranker & Dossier Worker ($0/mo)

function corsHeaders(extra = {}) {
  return {
    "Access-Control-Allow-Origin": "*",
    "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
    "Access-Control-Allow-Headers": "Content-Type, Authorization",
    "Content-Type": "application/json; charset=utf-8",
    ...extra,
  };
}

async function timingSafeBearerCheck(authHeader, secret) {
  if (!authHeader || !secret) return false;
  const token = authHeader.replace(/^Bearer\s+/i, "").trim();
  if (!token) return false;
  const enc = new TextEncoder();
  const [aHash, bHash] = await Promise.all([
    crypto.subtle.digest("SHA-256", enc.encode(token)),
    crypto.subtle.digest("SHA-256", enc.encode(secret)),
  ]);
  const a = new Uint8Array(aHash);
  const b = new Uint8Array(bHash);
  let diff = 0;
  for (let i = 0; i < a.length; i++) diff |= a[i] ^ b[i];
  return diff === 0;
}

async function shaHex(input) {
  const buf = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(input));
  return [...new Uint8Array(buf)].map((b) => b.toString(16).padStart(2, "0")).join("").slice(0, 32);
}

function isComplexOrArabicQuery(q) {
  if (!q) return false;
  if (/[\u0600-\u06FF]/.test(q)) return true;
  const words = q.trim().split(/\s+/);
  return words.length >= 4 || /(no ielts|without ielts|age|under|gpa|fully funded|egypt|منحة|بدون|تمويل|سنة)/i.test(q);
}

function arabicDeterministicFallback(q) {
  const s = String(q || "");
  const kw = [];
  const topicMap = [
    [/(تمريض|nursing)/i, "nursing"],
    [/(صحة عامة|public health)/i, "public health"],
    [/(طب|طبي|medicine|medical)/i, "medical"],
    [/(هندسة|engineering)/i, "engineering"],
    [/(ذكاء اصطناعي|artificial intelligence|\bai\b)/i, "artificial intelligence"],
    [/(برمجة|حاسبات|computer science|software)/i, "computer science"],
    [/(بيانات|data science)/i, "data science"],
    [/(أعمال|إدارة|business|mba)/i, "business"],
    [/(منحة|منح|scholarship)/i, "scholarship"],
    [/(زمالة|fellowship)/i, "fellowship"],
    [/(تدريب|internship)/i, "internship"],
    [/(كورس|دورة|course)/i, "course"],
    [/(تطوع|volunteer)/i, "volunteer"],
    [/(بكالوريوس|undergraduate)/i, "undergraduate"],
    [/(ماجستير|master)/i, "master"],
    [/(دكتوراه|phd)/i, "phd"],
  ];
  for (const [re, term] of topicMap) {
    if (re.test(s) && !kw.includes(term)) kw.push(term);
  }
  const countryMap = [
    [/(ألمانيا|المانيا|germany)/i, "DE"],
    [/(بريطانيا|انجلترا|uk|britain)/i, "GB"],
    [/(أمريكا|امريكا|usa|united states)/i, "US"],
    [/(اليابان|japan)/i, "JP"],
    [/(كندا|canada)/i, "CA"],
    [/(فرنسا|france)/i, "FR"],
    [/(تركيا|turkey)/i, "TR"],
  ];
  let filter_country = null;
  for (const [re, iso] of countryMap) {
    if (re.test(s)) { filter_country = iso; break; }
  }
  let filter_category = null;
  if (/(منحة|منح|scholarship)/i.test(s)) filter_category = "scholarships";
  else if (/(زمالة|fellowship)/i.test(s)) filter_category = "fellowships_exchanges";
  else if (/(كورس|دورة|course)/i.test(s)) filter_category = "courses_training";
  else if (/(تطوع|volunteer)/i.test(s)) filter_category = "volunteering_humanitarian";
  else if (/(تدريب|عمل|internship|job)/i.test(s)) filter_category = "jobs_internships";

  const hasArabic = /[\u0600-\u06FF]/.test(s);
  const asciiWords = s.replace(/[\u0600-\u06FF]/g, " ").replace(/\s+/g, " ").trim();
  const english_query = (kw.length ? kw.join(" ") : (asciiWords || "scholarship"))
    .replace(/\b(no|without)?\s*(ielts|toefl)\b/gi, " ")
    .replace(/\s+/g, " ")
    .trim();
  return {
    english_query: hasArabic ? english_query : s,
    filter_category,
    filter_country,
    no_ielts_only: /(no ielts|without ielts|بدون آيلتس|بدون ايلتس)/i.test(s),
    only_egypt: /(egypt|egyptian|مصر|مصري)/i.test(s),
    max_fee_usd: /(free|\$0|zero fee|مجاني|مجاناً)/i.test(s) ? 0 : null,
  };
}

async function decomposeQueryBilingual(q, env) {
  const fallback = arabicDeterministicFallback(q);
  if (!isComplexOrArabicQuery(q)) return fallback;

  const cacheKey = `v14d:decomp:${await shaHex(q.toLowerCase())}`;
  if (env.SS_EDGE_CACHE) {
    const cached = await env.SS_EDGE_CACHE.get(cacheKey, "json");
    if (cached && !/[\u0600-\u06FF]/.test(String(cached.english_query || ""))) {
      return { ...fallback, ...cached };
    }
  }

  let parsed = null;
  if (env.AI) {
    try {
      const prompt = [
        "Extract structured search parameters from the user's scholarship/opportunity query.",
        "Return ONLY valid JSON with keys: english_query (concise translated English topic keywords ONLY; do NOT include negative filter words like IELTS, free, without, no, or country names if captured in filter_country),",
        "filter_category (one of scholarships, fellowships_exchanges, grants_funding, jobs_internships, hackathons_competitions, volunteering_humanitarian, courses_training, research_clinical, or null),",
        "filter_country (2-letter uppercase ISO2 host country code if user asked for a specific host country like DE, GB, US, JP, EG, or null),",
        "only_egypt (boolean), no_ielts_only (boolean), max_fee_usd (0 or null).",
      ].join(" ");
      const res = await env.AI.run("@cf/meta/llama-3.1-8b-instruct-fast", {
        messages: [
          { role: "system", content: prompt },
          { role: "user", content: q.slice(0, 300) },
        ],
        max_tokens: 180,
      });
      const raw = String(res?.response || "");
      const m = raw.match(/\{[\s\S]*\}/);
      if (m) parsed = JSON.parse(m[0]);
    } catch {}
  }

  let engQ = String((parsed && parsed.english_query) || fallback.english_query).replace(/[,;|_]+/g, " ").replace(/\s+/g, " ").trim();
  if (/[\u0600-\u06FF]/.test(engQ)) {
    engQ = fallback.english_query;
  }
  const isNoIelts = typeof parsed?.no_ielts_only === "boolean" ? parsed.no_ielts_only : fallback.no_ielts_only;
  if (isNoIelts) {
    engQ = engQ.replace(/\b(no|without)?\s*(ielts|toefl)\b/gi, " ").replace(/\s+/g, " ").trim();
  }
  const out = {
    ...fallback,
    ...(parsed && typeof parsed === "object" ? {
      english_query: engQ || fallback.english_query,
      filter_category: parsed.filter_category || fallback.filter_category,
      filter_country: parsed.filter_country ? String(parsed.filter_country).toUpperCase().slice(0, 2) : fallback.filter_country,
      only_egypt: typeof parsed.only_egypt === "boolean" ? parsed.only_egypt : fallback.only_egypt,
      no_ielts_only: isNoIelts,
      max_fee_usd: parsed.max_fee_usd === 0 ? 0 : fallback.max_fee_usd,
    } : {}),
  };
  if (env.SS_EDGE_CACHE && !/[\u0600-\u06FF]/.test(out.english_query)) {
    await env.SS_EDGE_CACHE.put(cacheKey, JSON.stringify(out), { expirationTtl: 3600 });
  }
  return out;
}

async function generateQueryEmbedding384(text, env) {
  if (!text) return null;
  const cacheKey = `v14:emb384:${await shaHex(text.toLowerCase())}`;
  if (env.SS_EDGE_CACHE) {
    const cached = await env.SS_EDGE_CACHE.get(cacheKey, "json");
    if (Array.isArray(cached) && cached.length === 384) return cached;
  }

  if (env.GEMINI_API_KEY) {
    try {
      const r = await fetch(
        `https://generativelanguage.googleapis.com/v1beta/models/gemini-embedding-001:embedContent?key=${env.GEMINI_API_KEY}`,
        {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            model: "models/gemini-embedding-001",
            content: { parts: [{ text: text.slice(0, 1000) }] },
            outputDimensionality: 384,
          }),
        }
      );
      if (r.ok) {
        const data = await r.json();
        const vals = data?.embedding?.values;
        if (Array.isArray(vals) && vals.length === 384) {
          if (env.SS_EDGE_CACHE) {
            await env.SS_EDGE_CACHE.put(cacheKey, JSON.stringify(vals), { expirationTtl: 3600 });
          }
          return vals;
        }
      }
    } catch {}
  }
  return null;
}

async function callSupabaseRpc(env, fnName, payload) {
  const sbUrl = env.SUPABASE_URL;
  const sbKey = env.SUPABASE_ANON_KEY;
  if (!sbUrl || !sbKey) {
    throw new Error("Supabase bindings not configured on Worker");
  }
  const resp = await fetch(`${sbUrl}/rest/v1/rpc/${fnName}`, {
    method: "POST",
    headers: {
      apikey: sbKey,
      Authorization: `Bearer ${sbKey}`,
      "Content-Type": "application/json",
    },
    body: JSON.stringify(payload),
  });
  if (!resp.ok) {
    const errTxt = await resp.text();
    throw new Error(`Supabase ${fnName} HTTP ${resp.status}: ${errTxt.slice(0, 200)}`);
  }
  return resp.json();
}

async function neuralRerank(query, rows, env) {
  if (!query || !env.AI || !Array.isArray(rows) || rows.length <= 1) return rows;
  const topN = rows.slice(0, 15);
  try {
    const contexts = topN.map((r) => ({
      text: `${r.opportunity_name || ""} | ${r.category_l1 || ""} | ${r.country || ""} | ${r.funding || ""} | ${r.evidence_snippet || ""}`.slice(0, 480),
    }));
    const rr = await env.AI.run("@cf/baai/bge-reranker-base", { query: query.slice(0, 240), contexts });
    const scores = rr?.response;
    if (!Array.isArray(scores) || !scores.length) return rows;

    const scoreMap = new Map();
    for (const item of scores) {
      if (typeof item?.id === "number" && typeof item?.score === "number") {
        // Sigmoid normalization to [0, 1]
        const sig = 1 / (1 + Math.exp(-item.score));
        scoreMap.set(item.id, sig);
      }
    }
    const rerankedTop = topN
      .map((r, idx) => {
        const nScore = scoreMap.has(idx) ? scoreMap.get(idx) : 0.5;
        const baseRrf = Number(r.rrf_score || 0);
        const blended = baseRrf * 0.72 + nScore * 0.28;
        return { ...r, neural_rerank_score: Number(nScore.toFixed(4)), v14_blended_score: Number(blended.toFixed(5)) };
      })
      .sort((a, b) => b.v14_blended_score - a.v14_blended_score);
    return [...rerankedTop, ...rows.slice(15)];
  } catch {
    return rows;
  }
}

export default {
  async fetch(request, env, ctx) {
    try {
      return await handleRequest(request, env, ctx);
    } catch (err) {
      return new Response(
        JSON.stringify({ error: String(err?.message || err), stack: String(err?.stack || "").slice(0, 400) }),
        { status: 500, headers: corsHeaders() }
      );
    }
  },
};

async function handleRequest(request, env, ctx) {
    if (request.method === "OPTIONS") {
      return new Response(null, { status: 204, headers: corsHeaders() });
    }

    const url = new URL(request.url);
    const base = env.PAGES_BASE || "https://youssef-m-zayed.github.io/global-opportunities-wiki-engine/data";

    if (url.pathname === "/api/v14/architecture") {
      let sbTel = null;
      try {
        sbTel = await callSupabaseRpc(env, "get_v14_architecture_telemetry", {});
      } catch (e) {
        sbTel = { error: String(e) };
      }
      return new Response(
        JSON.stringify({
          engine: "SS Global Opportunities Wikipedia v14",
          bindings: {
            workers_ai: Boolean(env.AI),
            vectorize_index: env.VECTORIZE ? "ss-opp-vectors (384-dim cosine)" : null,
            edge_kv_cache: Boolean(env.SS_EDGE_CACHE),
            gemini_query_embedding: Boolean(env.GEMINI_API_KEY),
            supabase_rpc: Boolean(env.SUPABASE_URL && env.SUPABASE_ANON_KEY),
          },
          supabase_telemetry: sbTel,
        }),
        { headers: corsHeaders({ "Cache-Control": "public, max-age=60" }) }
      );
    }

    if (url.pathname === "/api/v14/vectorize-ingest" && request.method === "POST") {
      const ok = await timingSafeBearerCheck(request.headers.get("Authorization") || "", env.INGEST_SECRET || "");
      if (!ok) {
        return new Response(JSON.stringify({ error: "Unauthorized" }), { status: 401, headers: corsHeaders() });
      }
      if (!env.VECTORIZE) {
        return new Response(JSON.stringify({ error: "VECTORIZE binding missing" }), { status: 500, headers: corsHeaders() });
      }
      const body = await request.json();
      const vectors = Array.isArray(body?.vectors) ? body.vectors : [];
      if (!vectors.length) {
        return new Response(JSON.stringify({ ok: true, upserted: 0 }), { headers: corsHeaders() });
      }
      const clean = vectors
        .filter((v) => v?.id && Array.isArray(v?.values) && v.values.length === 384)
        .map((v) => ({ id: String(v.id), values: v.values, metadata: v.metadata || {} }));
      const res = await env.VECTORIZE.upsert(clean);
      console.log(JSON.stringify({ event: "vectorize_ingest", count: clean.length }));
      return new Response(JSON.stringify({ ok: true, upserted: clean.length, mutation: res }), { headers: corsHeaders() });
    }

    if (url.pathname === "/api/v14/deep-search") {
      const t0 = Date.now();
      let body = {};
      if (request.method === "POST") {
        try { body = await request.json(); } catch {}
      }
      const sp = url.searchParams;
      const rawQ = String(body.query_text ?? sp.get("q") ?? "").trim();
      const decomp = await decomposeQueryBilingual(rawQ, env);
      const effectiveQ = decomp.english_query || rawQ;
      const fCat = body.filter_category ?? (sp.get("category") || decomp.filter_category || null);
      const fCountry = body.filter_country ?? (sp.get("country") || decomp.filter_country || null);
      const onlyEgypt = Boolean(body.only_egypt ?? (sp.get("egypt") === "1" || decomp.only_egypt));
      const maxFee = body.max_fee_usd !== undefined ? body.max_fee_usd : (sp.get("max_fee") !== null ? Number(sp.get("max_fee")) : decomp.max_fee_usd);
      const noIelts = Boolean(body.no_ielts_only ?? (sp.get("no_ielts") === "1" || decomp.no_ielts_only));
      const pNat = String(body.profile_nationality ?? sp.get("nationality") ?? "EG").toUpperCase().slice(0, 2);
      const pAge = body.profile_age ? Number(body.profile_age) : (sp.get("age") ? Number(sp.get("age")) : null);
      const pDegree = body.profile_degree ?? sp.get("degree") ?? null;
      const pGpa = body.profile_gpa ? Number(body.profile_gpa) : null;
      const limitCount = Math.min(Math.max(Number(body.limit_count ?? sp.get("limit") ?? 25), 1), 100);
      const offsetCount = Math.max(Number(body.offset_count ?? sp.get("offset") ?? 0), 0);

      const reqCacheKey = `v14d:ds:${await shaHex(JSON.stringify({ effectiveQ, fCat, fCountry, onlyEgypt, maxFee, noIelts, pNat, pAge, pDegree, limitCount, offsetCount }))}`;
      if (env.SS_EDGE_CACHE) {
        const cachedResp = await env.SS_EDGE_CACHE.get(reqCacheKey, "json");
        if (cachedResp) {
          return new Response(JSON.stringify({ ...cachedResp, edge_cache: "HIT" }), {
            headers: corsHeaders({ "Cache-Control": "public, max-age=120" }),
          });
        }
      }

      const qVec = effectiveQ ? await generateQueryEmbedding384(effectiveQ, env) : null;
      const vecLiteral = qVec ? `[${qVec.map((x) => Number(x).toFixed(6)).join(",")}]` : null;

      const sbPromise = callSupabaseRpc(env, "ss_deep_search_v14", {
        query_text: effectiveQ,
        query_embedding_384: vecLiteral,
        filter_category: fCat || null,
        filter_country: fCountry || null,
        only_egypt: onlyEgypt,
        max_fee_usd: maxFee,
        no_ielts_only: noIelts,
        profile_nationality: pNat,
        profile_age: pAge,
        profile_degree: pDegree,
        profile_gpa: pGpa,
        limit_count: limitCount,
        offset_count: offsetCount,
      });

      const vzPromise = (qVec && env.VECTORIZE)
        ? env.VECTORIZE.query(qVec, { topK: 10, returnMetadata: "all" }).catch(() => ({ matches: [] }))
        : Promise.resolve({ matches: [] });

      const [sbRows, vzRes] = await Promise.all([sbPromise, vzPromise]);
      const vzIds = new Set((vzRes?.matches || []).map((m) => m.id));
      const annotated = (Array.isArray(sbRows) ? sbRows : []).map((r) => ({
        ...r,
        vectorize_edge_hit: vzIds.has(r.dedup_key),
      }));
      const items = await neuralRerank(effectiveQ, annotated, env);

      const responseObj = {
        engine: "v14-edge-deep-search",
        edge_cache: "MISS",
        latency_ms: Date.now() - t0,
        decomposed: decomp,
        used_query_vector_384: Boolean(qVec),
        vectorize_matches_count: (vzRes?.matches || []).length,
        total_matched: items.length ? Number(items[0].total_matched || items.length) : 0,
        items,
      };
      if (env.SS_EDGE_CACHE && items.length) {
        ctx.waitUntil(env.SS_EDGE_CACHE.put(reqCacheKey, JSON.stringify(responseObj), { expirationTtl: 300 }));
      }
      console.log(JSON.stringify({ event: "deep_search_v14", q: effectiveQ.slice(0, 60), vec: Boolean(qVec), count: items.length, ms: responseObj.latency_ms }));
      return new Response(JSON.stringify(responseObj), {
        headers: corsHeaders({ "Cache-Control": "public, max-age=120" }),
      });
    }

    if (url.pathname === "/api/v14/dossier") {
      let body = {};
      if (request.method === "POST") {
        try { body = await request.json(); } catch {}
      }
      const sp = url.searchParams;
      const dedupKey = String(body.dedup_key ?? sp.get("dedup_key") ?? "").trim();
      if (!dedupKey) {
        return new Response(JSON.stringify({ error: "dedup_key is required" }), { status: 400, headers: corsHeaders() });
      }
      const pNat = String(body.nationality ?? sp.get("nationality") ?? "EG").toUpperCase().slice(0, 2);
      const pAge = body.age ? Number(body.age) : (sp.get("age") ? Number(sp.get("age")) : null);
      const pDegree = body.degree ?? sp.get("degree") ?? null;
      const pGpa = body.gpa ? Number(body.gpa) : null;

      const dossier = await callSupabaseRpc(env, "get_opportunity_dossier_v14", {
        p_dedup_key: dedupKey,
        p_nationality: pNat,
        p_age: pAge,
        p_degree: pDegree,
        p_gpa: pGpa,
      });

      let aiBrief = null;
      if (env.AI && dossier?.opportunity) {
        try {
          const clausesTxt = (dossier.policy_clauses || []).slice(0, 4).map((c) => `[${c.section_label}] ${c.chunk_text}`).join("\n");
          const sys = "Summarize ONLY the verified facts below into 4 crisp bullets: (1) Who is eligible, (2) Funding value, (3) English/Documents check, (4) Actionable tip. Do not invent facts.";
          const userMsg = `Title: ${dossier.opportunity.opportunity_name}\nProof: ${JSON.stringify(dossier.eligibility_proof)}\nClauses:\n${clausesTxt}`;
          const aiRes = await env.AI.run("@cf/meta/llama-3.1-8b-instruct-fast", {
            messages: [{ role: "system", content: sys }, { role: "user", content: userMsg.slice(0, 1800) }],
            max_tokens: 260,
          });
          aiBrief = aiRes?.response || null;
        } catch {}
      }

      return new Response(JSON.stringify({ ...dossier, ai_executive_brief: aiBrief }), {
        headers: corsHeaders({ "Cache-Control": "public, max-age=180" }),
      });
    }

    // v16 Planetary Corroboration & Growth Velocity Observatory endpoints
    if (url.pathname === "/api/v16/corroboration") {
      const apiBase = base.replace(/\/data\/?$/, "/api/v1");
      const r = await fetch(`${apiBase}/corroboration.json`, { cf: { cacheTtl: 180 } });
      return new Response(await r.text(), { headers: corsHeaders({ "Cache-Control": "public, max-age=180" }) });
    }
    if (url.pathname === "/api/v16/velocity") {
      const apiBase = base.replace(/\/data\/?$/, "/api/v1");
      const r = await fetch(`${apiBase}/growth_velocity.json`, { cf: { cacheTtl: 180 } });
      return new Response(await r.text(), { headers: corsHeaders({ "Cache-Control": "public, max-age=180" }) });
    }

    // Legacy v6/v10 Edge endpoints preserved
    if (url.pathname === "/api/stats") {
      const r = await fetch(`${base}/stats.json`, { cf: { cacheTtl: 300 } });
      return new Response(await r.text(), { headers: corsHeaders({ "Cache-Control": "public, max-age=300" }) });
    }
    if (url.pathname === "/api/facets") {
      const r = await fetch(`${base}/facets.json`, { cf: { cacheTtl: 300 } });
      return new Response(await r.text(), { headers: corsHeaders({ "Cache-Control": "public, max-age=300" }) });
    }

    const feed = url.searchParams.get("feed") === "new" ? "new_today.json"
      : url.searchParams.get("feed") === "egypt" ? "egypt_top_feed.json"
      : "preview_opportunities.json";

    const r = await fetch(`${base}/${feed}`, { cf: { cacheTtl: 300 } });
    let rows = await r.json();

    const cat = (url.searchParams.get("category") || "").toLowerCase();
    const q = (url.searchParams.get("q") || "").toLowerCase();
    const fundingType = (url.searchParams.get("funding_type") || "").toLowerCase();
    const educationLevel = (url.searchParams.get("education_level") || "").toLowerCase();
    const deliveryMode = (url.searchParams.get("delivery_mode") || "").toLowerCase();
    const status = (url.searchParams.get("status") || "").toLowerCase();
    const iso2 = (url.searchParams.get("iso2") || "").toUpperCase();
    const egypt = url.searchParams.get("egypt") === "1";
    const zero = url.searchParams.get("zero_barrier") === "1";
    const limit = Math.min(Number(url.searchParams.get("limit") || 50), 500);

    rows = rows.filter((x) => {
      if (cat && String(x.category_l1 || "").toLowerCase() !== cat) return false;
      if (fundingType && String(x.funding_type || "").toLowerCase() !== fundingType) return false;
      if (educationLevel && !String(x.education_level || "").toLowerCase().includes(educationLevel)) return false;
      if (deliveryMode && String(x.delivery_mode || "").toLowerCase() !== deliveryMode) return false;
      if (status && String(x.status || "").toLowerCase() !== status) return false;
      if (iso2 && String(x.iso2 || "").toUpperCase() !== iso2) return false;
      if (egypt && String(x.egypt_eligible || "").toLowerCase() !== "yes") return false;
      if (zero && !x.zero_barrier_flag) return false;
      if (q && !`${x.opportunity_name || ""} ${x.country || ""} ${x.fields_of_study || ""}`.toLowerCase().includes(q)) return false;
      return true;
    });

    return new Response(JSON.stringify({ count: rows.length, items: rows.slice(0, limit) }), {
      headers: corsHeaders({ "Cache-Control": "public, max-age=300" }),
    });
}
