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
        return new Response(
          JSON.stringify({
            engine: "SS Global Opportunities Wikipedia v14",
            endpoint: "/api/v14/dossier",
            usage: "GET /api/v14/dossier?dedup_key=<ID>&nationality=EG&degree=undergraduate",
            sample_dossier_url: `${url.origin}/api/v14/dossier?dedup_key=5fd2ca7deb052e9e&nationality=EG&degree=undergraduate`,
          }, null, 2),
          { headers: corsHeaders({ "Cache-Control": "public, max-age=300" }) }
        );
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

function buildDeterministicWikiFallback(dossier) {
  const opp = dossier?.opportunity || {};
  const org = dossier?.organization || null;
  const proof = dossier?.eligibility_proof || {};
  const cat = String(opp.category_l1 || "scholarships").toLowerCase();
  const title = opp.opportunity_name || "Global Opportunity";
  const host = org?.canonical_name || opp.funder_domain || opp.country || "Official Host";
  const country = opp.country || "Global";
  const funding = opp.funding || "Check official portal";
  const fee = Number(opp.fee_usd || 0);
  const feeLabel = fee === 0 ? "$0 (Free)" : `$${fee}`;
  const feeLabelAr = fee === 0 ? "0$ (مجاني)" : `${fee}$`;
  const deadline = opp.deadline || "Rolling / Check Portal";
  const egypt = String(opp.egypt_eligible || "Verify");
  const eng = proof.english_policy || opp.ielts_req || "Varies";

  const trackDocs = {
    scholarships: ["Official academic transcript", "Passport / National ID", "CV / Resume", "Statement of Purpose / Motivation Letter", "1–2 Recommendation letters", "Language certificate or MOI letter"],
    fellowships_exchanges: ["CV / Resume", "Motivation letter / Essay", "Proof of leadership or community impact", "Recommendation letter", "Passport copy"],
    courses_training: ["Email registration on official platform", "Optional profile bio (no fee for audit/access)"],
    volunteering_humanitarian: ["CV / Profile", "Short motivation statement", "Availability dates", "Passport (for international mobility)"],
    hackathons_competitions: ["Team/solo registration", "Project idea / GitHub repo", "Short demo pitch / README"],
    jobs_internships: ["Updated CV / Resume", "Portfolio / GitHub / LinkedIn", "Short cover note"],
    grants_funding: ["Project proposal / Pitch deck", "Budget breakdown", "Legal/team profile", "Prior impact metrics"],
  };
  const verifiedDocs = Array.isArray(proof.required_documents) ? proof.required_documents : [];
  const docList = verifiedDocs.length
    ? verifiedDocs.map((d) => ({ item: String(d), source: "verified_official_rule" }))
    : (trackDocs[cat] || trackDocs.scholarships).map((d) => ({ item: d, source: "typical_for_track" }));

  const stepsEn = [
    `Confirm your eligibility verdict (${proof.verdict || "UNVERIFIED"}) and nationality/degree rules on the official portal.`,
    `Prepare the required documents checklist (${docList.length} items) in PDF format before starting the form.`,
    `Verify the English requirement (${eng}) — check whether MOI or waiver applies if IELTS is unavailable.`,
    `Submit directly through the verified official link before the deadline (${deadline}). Application fee: ${feeLabel}.`,
  ];
  const stepsAr = [
    `تأكد من حكم الأهلية (${proof.verdict || "UNVERIFIED"}) وشروط الجنسية والدرجة العلمية على الصفحة الرسمية.`,
    `جهّز قائمة المستندات المطلوبة (${docList.length} عناصر) بصيغة PDF قبل بدء التقديم.`,
    `راجع شرط اللغة الإنجليزية (${eng}) وتأكد من قبول خطاب الدراسة بالإنجليزية (MOI) إن لم يتوفر IELTS.`,
    `قدّم مباشرة عبر الرابط الرسمي الموثق قبل الموعد النهائي (${deadline}) — رسوم التقديم: ${feeLabelAr}.`,
  ];

  return {
    overview_en: `${title} is a verified ${cat.replace(/_/g, " ")} opportunity hosted via ${host} (${country}). Listed funding: ${funding}. Current Egypt eligibility status: ${egypt}.`,
    overview_ar: `${title} هي فرصة موثقة ضمن فئة (${cat.replace(/_/g, " ")}) مقدمة عبر ${host} (${country}). التمويل المذكور: ${funding}. حالة الأهلية لمصر: ${egypt}.`,
    why_it_matters_en: `Verified directly against ${opp.provenance_tier || "official source"} (TrustRank ${opp.trust_rank ?? opp.source_trust ?? 80}/100) with ${feeLabel} application fee.`,
    why_it_matters_ar: `موثقة مباشرة وفق مستوى موثوقية (${opp.provenance_tier || "مصدر رسمي"} — درجة ثقة ${opp.trust_rank ?? opp.source_trust ?? 80}/100) وبرسوم تقديم ${feeLabelAr}.`,
    steps_en: stepsEn,
    steps_ar: stepsAr,
    watchouts_en: (proof.blockers || []).length ? proof.blockers : [`Always verify final dates (${deadline}) on the official application page before applying.`],
    watchouts_ar: (proof.blockers || []).length ? proof.blockers : [`تحقق دائمًا من الموعد النهائي (${deadline}) على البوابة الرسمية قبل إرسال الطلب.`],
    documents: docList,
  };
}

async function synthesizeWikiArticle(dossier, env) {
  const base = buildDeterministicWikiFallback(dossier);
  const opp = dossier?.opportunity || {};
  if (!env.AI || !opp.opportunity_name) {
    return { ...base, synthesized_by: "deterministic_grounded" };
  }
  try {
    const clausesTxt = (dossier.policy_clauses || []).slice(0, 4).map((c) => `[${c.section_label}] ${c.chunk_text}`).join("\n");
    const sys = [
      "You are the Chief Editor of the Global Opportunities Wikipedia.",
      "Using ONLY the verified JSON facts and official policy clauses provided (NEVER invent dollar amounts, dates, or requirements not in the input),",
      "return ONLY valid JSON with keys:",
      "overview_en (2 crisp sentences clearer than an official portal),",
      "overview_ar (2 clear Modern Standard Arabic sentences),",
      "why_it_matters_en (1 sentence),",
      "why_it_matters_ar (1 Arabic sentence),",
      "steps_en (array of 4 concrete application steps),",
      "steps_ar (array of 4 concrete Arabic application steps),",
      "watchouts_en (array of 2 honest caveats/checks),",
      "watchouts_ar (array of 2 Arabic caveats/checks).",
    ].join(" ");
    const userPayload = `OPPORTUNITY: ${JSON.stringify({
      name: opp.opportunity_name,
      category: opp.category_l1,
      country: opp.country,
      funding: opp.funding,
      fee_usd: opp.fee_usd,
      egypt_eligible: opp.egypt_eligible,
      ielts_req: opp.ielts_req,
      deadline: opp.deadline,
      trust_rank: opp.trust_rank,
      org: dossier?.organization?.canonical_name || opp.funder_domain,
    })}\nELIGIBILITY_PROOF: ${JSON.stringify(dossier.eligibility_proof || {})}\nCLAUSES:\n${clausesTxt}`.slice(0, 2400);

    const res = await env.AI.run("@cf/meta/llama-3.1-8b-instruct-fast", {
      messages: [
        { role: "system", content: sys },
        { role: "user", content: userPayload },
      ],
      response_format: { type: "json_object" },
      max_tokens: 600,
    });
    const raw = String(res?.response || "");
    const m = raw.match(/\{[\s\S]*\}/);
    if (m) {
      const p = JSON.parse(m[0]);
      return {
        overview_en: String(p.overview_en || base.overview_en),
        overview_ar: String(p.overview_ar || base.overview_ar),
        why_it_matters_en: String(p.why_it_matters_en || base.why_it_matters_en),
        why_it_matters_ar: String(p.why_it_matters_ar || base.why_it_matters_ar),
        steps_en: Array.isArray(p.steps_en) && p.steps_en.length ? p.steps_en.slice(0, 6).map(String) : base.steps_en,
        steps_ar: Array.isArray(p.steps_ar) && p.steps_ar.length ? p.steps_ar.slice(0, 6).map(String) : base.steps_ar,
        watchouts_en: Array.isArray(p.watchouts_en) && p.watchouts_en.length ? p.watchouts_en.slice(0, 4).map(String) : base.watchouts_en,
        watchouts_ar: Array.isArray(p.watchouts_ar) && p.watchouts_ar.length ? p.watchouts_ar.slice(0, 4).map(String) : base.watchouts_ar,
        documents: base.documents,
        synthesized_by: "edge_ai_llama_3_1_grounded",
      };
    }
  } catch {}
  return { ...base, synthesized_by: "deterministic_grounded" };
}

    // v17 Sovereign Wikipedia Article Engine (Bilingual AR/EN Grounded Article + Playbook + Direct Apply)
    if (url.pathname === "/api/v17/wiki-article") {
      let body = {};
      if (request.method === "POST") {
        try { body = await request.json(); } catch {}
      }
      const sp = url.searchParams;
      const dedupKey = String(body.dedup_key ?? sp.get("dedup_key") ?? "").trim();
      if (!dedupKey) {
        return new Response(
          JSON.stringify({
            engine: "SS Global Opportunities Wikipedia v18",
            endpoint: "/api/v17/wiki-article",
            usage: "GET /api/v17/wiki-article?dedup_key=<ID>&nationality=EG&degree=undergraduate",
            sample_article_url: `${url.origin}/api/v17/wiki-article?dedup_key=5fd2ca7deb052e9e&nationality=EG&degree=undergraduate`,
            compiled_wiki_index_url: `${url.origin}/api/v18/wiki/index`,
            deep_search_url: `${url.origin}/api/v14/deep-search?q=nursing+medical+scholarship+egypt`,
          }, null, 2),
          { headers: corsHeaders({ "Cache-Control": "public, max-age=300" }) }
        );
      }
      const pNat = String(body.nationality ?? sp.get("nationality") ?? "EG").toUpperCase().slice(0, 2);
      const pAge = body.age ? Number(body.age) : (sp.get("age") ? Number(sp.get("age")) : null);
      const pDegree = body.degree ?? sp.get("degree") ?? null;
      const pGpa = body.gpa ? Number(body.gpa) : null;

      const cacheKey = `v17:wiki:${await shaHex(`${dedupKey}|${pNat}|${pAge || ""}|${pDegree || ""}`)}`;
      if (env.SS_EDGE_CACHE) {
        const hit = await env.SS_EDGE_CACHE.get(cacheKey, "json");
        if (hit) {
          return new Response(JSON.stringify({ ...hit, edge_cache: "HIT" }), {
            headers: corsHeaders({ "Cache-Control": "public, max-age=300" }),
          });
        }
      }

      const dossier = await callSupabaseRpc(env, "get_opportunity_dossier_v14", {
        p_dedup_key: dedupKey,
        p_nationality: pNat,
        p_age: pAge,
        p_degree: pDegree,
        p_gpa: pGpa,
      });
      const opp = dossier?.opportunity || null;
      if (!opp) {
        // Fallback to pre-compiled v18 CDN static Wiki Article JSON (Cold/Archive safe)
        try {
          const apiBase = base.replace(/\/data\/?$/, "/api/v1/wiki");
          const staticRes = await fetch(`${apiBase}/${encodeURIComponent(dedupKey)}.json`, { cf: { cacheTtl: 600 } });
          if (staticRes.ok) {
            return new Response(await staticRes.text(), { headers: corsHeaders({ "Cache-Control": "public, max-age=600" }) });
          }
        } catch {}
        return new Response(JSON.stringify({ error: "Opportunity not found in Hot Tier or Compiled Wiki", dedup_key: dedupKey }), {
          status: 404,
          headers: corsHeaders(),
        });
      }
      const article = await synthesizeWikiArticle(dossier, env);
      const payload = {
        wiki_version: "v17",
        edge_cache: "MISS",
        dedup_key: dedupKey,
        permalink_hash: `#wiki=${encodeURIComponent(dedupKey)}`,
        direct_apply_url: opp.official_url || null,
        infobox: {
          title: opp.opportunity_name,
          host: dossier?.organization?.canonical_name || opp.funder_domain || opp.country,
          category_l1: opp.category_l1,
          country: opp.country,
          iso2: opp.iso2,
          funding: opp.funding,
          fee_usd: Number(opp.fee_usd || 0),
          egypt_eligible: opp.egypt_eligible,
          english_policy: dossier?.eligibility_proof?.english_policy || opp.ielts_req || "Varies",
          deadline: opp.deadline,
          deadline_iso: opp.deadline_iso,
          predicted_next_open_month: opp.predicted_next_open_month || null,
          status: opp.status,
          provenance_tier: opp.provenance_tier || "TIER_2_VERIFIED_AGGREGATOR",
          trust_rank: opp.trust_rank ?? opp.source_trust ?? 80,
          source_provider: opp.source_provider,
          financial_breakdown: dossier?.eligibility_proof?.financial_breakdown || {},
        },
        article,
        eligibility_proof: dossier?.eligibility_proof || null,
        policy_clauses: dossier?.policy_clauses || [],
        graph_edges: dossier?.graph_edges || [],
        organization: dossier?.organization || null,
        program_cycles: dossier?.program_cycles || [],
        revisions: dossier?.revisions || [],
        change_log: dossier?.change_log || [],
        community_stats: dossier?.community_stats || null,
        schema_org_jsonld: {
          "@context": "https://schema.org",
          "@type": "EducationalOccupationalProgram",
          name: opp.opportunity_name,
          description: article.overview_en,
          url: opp.official_url,
          identifier: dedupKey,
          provider: dossier?.organization ? { "@type": "Organization", name: dossier.organization.canonical_name, url: dossier.organization.official_url } : undefined,
          applicationDeadline: opp.deadline_iso || opp.deadline,
        },
      };
      if (env.SS_EDGE_CACHE) {
        ctx.waitUntil(env.SS_EDGE_CACHE.put(cacheKey, JSON.stringify(payload), { expirationTtl: 21600 }));
      }
      return new Response(JSON.stringify(payload), {
        headers: corsHeaders({ "Cache-Control": "public, max-age=300" }),
      });
    }

    // v20 Community Verification Gateway + 3-Horizon Pathway Planner + Merkle Trust Seal
    if (url.pathname === "/api/v20/trust-seal") {
      const apiBase = base.replace(/\/data\/?$/, "/api/v1");
      const r = await fetch(`${apiBase}/trust_seal.json`, { cf: { cacheTtl: 300 } });
      if (!r.ok) {
        return new Response(JSON.stringify({ seal_version: "v20", status: "pending_next_pages_deploy" }), { status: 200, headers: corsHeaders() });
      }
      return new Response(await r.text(), { headers: corsHeaders({ "Cache-Control": "public, max-age=300" }) });
    }
    if (url.pathname === "/api/v20/pathway") {
      let body = {};
      if (request.method === "POST") {
        try { body = await request.json(); } catch {}
      }
      const sp = url.searchParams;
      const pNat = String(body.nationality ?? sp.get("nationality") ?? "EG").toUpperCase().slice(0, 2);
      const pAge = Number(body.age ?? sp.get("age") ?? 22);
      const pDeg = String(body.degree ?? sp.get("degree") ?? "undergraduate");
      const pMaxFee = body.max_fee !== undefined ? Number(body.max_fee) : (sp.get("max_fee") !== null ? Number(sp.get("max_fee")) : 0);
      const pNoIelts = Boolean(body.no_ielts ?? (sp.get("no_ielts") !== "0"));
      const pField = String(body.field_query ?? sp.get("field") ?? "nursing medical scholarship").slice(0, 120);

      const cKey = `v20:path:${await shaHex(`${pNat}|${pAge}|${pDeg}|${pMaxFee}|${pNoIelts}|${pField}`)}`;
      if (env.SS_EDGE_CACHE) {
        const hit = await env.SS_EDGE_CACHE.get(cKey, "json");
        if (hit) return new Response(JSON.stringify({ ...hit, edge_cache: "HIT" }), { headers: corsHeaders({ "Cache-Control": "public, max-age=300" }) });
      }
      const plan = await callSupabaseRpc(env, "build_v20_pathway_plan", {
        p_nationality: pNat,
        p_age: pAge,
        p_degree: pDeg,
        p_gpa: null,
        p_max_fee: pMaxFee,
        p_no_ielts: pNoIelts,
        p_field_query: pField,
      });
      if (env.SS_EDGE_CACHE && plan) {
        ctx.waitUntil(env.SS_EDGE_CACHE.put(cKey, JSON.stringify(plan), { expirationTtl: 900 }));
      }
      return new Response(JSON.stringify({ ...plan, edge_cache: "MISS" }), { headers: corsHeaders({ "Cache-Control": "public, max-age=300" }) });
    }
    if (url.pathname === "/api/v20/signal") {
      if (request.method === "GET") {
        const dk = String(url.searchParams.get("dedup_key") || "").trim();
        if (!dk) {
          return new Response(JSON.stringify({ engine: "v20-community-signal", usage: "GET ?dedup_key=... or POST {dedup_key, signal_type|outcome_status}" }), { headers: corsHeaders() });
        }
        const summary = await callSupabaseRpc(env, "get_v20_signal_summary", { p_dedup_key: dk });
        return new Response(JSON.stringify(summary), { headers: corsHeaders() });
      }
      if (request.method === "POST") {
        const body = await request.json();
        const dk = String(body.dedup_key || "").trim();
        if (!dk) return new Response(JSON.stringify({ error: "dedup_key required" }), { status: 400, headers: corsHeaders() });
        const ip = request.headers.get("CF-Connecting-IP") || "anon";
        const ua = request.headers.get("User-Agent") || "ua";
        const reporterHash = await shaHex(`ss-v20-salt:${ip}:${ua.slice(0, 40)}`);
        if (env.SS_EDGE_CACHE) {
          const rlKey = `v20:rl:${reporterHash.slice(0, 16)}`;
          const used = Number((await env.SS_EDGE_CACHE.get(rlKey)) || 0);
          if (used >= 15) {
            return new Response(JSON.stringify({ ok: false, error: "rate_limit_exceeded" }), { status: 429, headers: corsHeaders() });
          }
          ctx.waitUntil(env.SS_EDGE_CACHE.put(rlKey, String(used + 1), { expirationTtl: 3600 }));
        }
        if (body.outcome_status) {
          const out = await callSupabaseRpc(env, "submit_v20_community_outcome", {
            p_dedup_key: dk,
            p_iso2: String(body.iso2 || "EG").toUpperCase().slice(0, 2),
            p_outcome_status: String(body.outcome_status).toLowerCase(),
            p_gpa_band: body.gpa_band || null,
            p_english_score: body.english_score || null,
            p_notes: body.notes || null,
          });
          return new Response(JSON.stringify(out), { headers: corsHeaders() });
        }
        const sig = await callSupabaseRpc(env, "submit_v20_verification_signal", {
          p_dedup_key: dk,
          p_signal_type: String(body.signal_type || "verified_legit").toLowerCase(),
          p_reporter_hash: reporterHash,
          p_evidence_url: body.evidence_url || null,
        });
        return new Response(JSON.stringify(sig), { headers: corsHeaders() });
      }
    }

    // v19 Side-by-Side Opportunity Comparator & Autonomous Egypt Action Digest
    if (url.pathname === "/api/v19/digest") {
      const apiBase = base.replace(/\/data\/?$/, "/api/v1");
      const r = await fetch(`${apiBase}/egypt_digest.json`, { cf: { cacheTtl: 300 } });
      if (!r.ok) {
        return new Response(JSON.stringify({ engine: "v19", status: "warming_up", items: [] }), { status: 200, headers: corsHeaders() });
      }
      return new Response(await r.text(), { headers: corsHeaders({ "Cache-Control": "public, max-age=300" }) });
    }
    if (url.pathname === "/api/v19/compare") {
      let keys = [];
      if (request.method === "POST") {
        try {
          const b = await request.json();
          if (Array.isArray(b?.keys)) keys = b.keys;
        } catch {}
      }
      const qp = url.searchParams.get("keys") || "";
      if (!keys.length && qp) keys = qp.split(",");
      keys = [...new Set(keys.map((k) => String(k || "").trim()).filter(Boolean))].slice(0, 4);
      if (!keys.length) {
        return new Response(
          JSON.stringify({
            engine: "SS Global Opportunities Wikipedia v19",
            endpoint: "/api/v19/compare",
            usage: "GET /api/v19/compare?keys=<id1>,<id2> (up to 4)",
            sample_compare_url: `${url.origin}/api/v19/compare?keys=5fd2ca7deb052e9e,20f4becd7c4770a0`,
          }, null, 2),
          { headers: corsHeaders({ "Cache-Control": "public, max-age=300" }) }
        );
      }
      const pNat = String(url.searchParams.get("nationality") || "EG").toUpperCase().slice(0, 2);
      const settled = await Promise.all(
        keys.map(async (dk) => {
          try {
            const d = await callSupabaseRpc(env, "get_opportunity_dossier_v14", {
              p_dedup_key: dk,
              p_nationality: pNat,
              p_age: null,
              p_degree: null,
              p_gpa: null,
            });
            const opp = d?.opportunity || null;
            if (!opp) return null;
            return {
              dedup_key: dk,
              title: opp.opportunity_name,
              category_l1: opp.category_l1,
              country: opp.country,
              iso2: opp.iso2,
              funding: opp.funding,
              fee_usd: Number(opp.fee_usd || 0),
              egypt_eligible: opp.egypt_eligible,
              verdict: d?.eligibility_proof?.verdict || "UNVERIFIED",
              english_policy: d?.eligibility_proof?.english_policy || opp.ielts_req || "Varies",
              deadline: opp.deadline,
              trust_rank: Number(opp.trust_rank ?? opp.source_trust ?? 80),
              provenance_tier: opp.provenance_tier || "TIER_2_VERIFIED_AGGREGATOR",
              policy_clauses_count: (d?.policy_clauses || []).length,
              direct_apply_url: opp.official_url,
            };
          } catch {
            return null;
          }
        })
      );
      const items = settled.filter(Boolean);
      const ranked = [...items].sort((a, b) => (a.fee_usd - b.fee_usd) || (b.trust_rank - a.trust_rank) || (b.policy_clauses_count - a.policy_clauses_count));
      return new Response(
        JSON.stringify({
          engine: "v19-comparator",
          count: items.length,
          best_zero_barrier_pick: ranked[0]?.dedup_key || null,
          items,
        }),
        { headers: corsHeaders({ "Cache-Control": "public, max-age=180" }) }
      );
    }

    // v18 Pre-Compiled Static Wiki CDN Endpoints (7-Engine Fused Articles)
    if (url.pathname === "/api/v18/wiki/index") {
      const apiBase = base.replace(/\/data\/?$/, "/api/v1/wiki");
      const r = await fetch(`${apiBase}/index.json`, { cf: { cacheTtl: 300 } });
      if (!r.ok) {
        return new Response(JSON.stringify({ wiki_version: "v18", status: "pending_next_pages_deploy", items: [] }), { status: 200, headers: corsHeaders() });
      }
      return new Response(await r.text(), { headers: corsHeaders({ "Cache-Control": "public, max-age=300" }) });
    }
    if (url.pathname.startsWith("/api/v18/wiki/") && url.pathname.length > "/api/v18/wiki/".length) {
      const key = decodeURIComponent(url.pathname.slice("/api/v18/wiki/".length)).replace(/[^a-zA-Z0-9_-]/g, "");
      const apiBase = base.replace(/\/data\/?$/, "/api/v1/wiki");
      const r = await fetch(`${apiBase}/${encodeURIComponent(key)}.json`, { cf: { cacheTtl: 600 } });
      if (r.ok) {
        return new Response(await r.text(), { headers: corsHeaders({ "Cache-Control": "public, max-age=600" }) });
      }
      return new Response(JSON.stringify({ error: "Compiled wiki page not found", dedup_key: key }), { status: 404, headers: corsHeaders() });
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
