// ─────────────────────────────────────────────────────────────
//  성경앱 Worker  (praylist)
//   · 기도제목 공유   : GET ?group=목장명 / POST {group, text}
//   · 성경 용어 사전  : GET ?dict=검색어          → 첫 항목 주소 반환
//   · 진단            : GET ?dict=검색어&debug=1  → 네이버가 준 내용 확인
//   · 사용량 집계     : GET ?stat=7               → 최근 7일 실제 수치 (2026-12-25)
//  KV 바인딩 변수명: PRAYER   (네임스페이스: prayer-kv)
// ─────────────────────────────────────────────────────────────

const CORS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
  'Access-Control-Allow-Headers': 'Content-Type'
};

function json(obj, status, extraHeaders) {
  return new Response(JSON.stringify(obj), {
    status: status || 200,
    headers: { ...CORS, 'Content-Type': 'application/json; charset=utf-8', ...(extraHeaders || {}) }
  });
}

// ─────────────────────────────────────────────────────────────
//  사용량 집계
//
//  왜 모아서 쓰나
//    KV 쓰기 한도가 하루 1,000건이다. 요청마다 한 건씩 적으면
//    200명이 쓰는 날 그것만으로 600건을 먹는다.
//    isolate 안에 쌓아 두었다가 10건이 모이거나 90초가 지나면 한 번만 적는다.
//    대략 하루 수십 건으로 끝난다.
//
//  정확도
//    isolate 가 중간에 내려가면 쌓여 있던 몇 건이 날아간다.
//    한도에 얼마나 가까운지 보는 눈금이므로 그 정도 오차는 받아들인다.
//    정확한 값은 Cloudflare 대시보드에 있다.
//
//  무엇을 적나
//    req    이 Worker 가 받은 요청 수
//    get    Worker 가 KV 에서 읽은 횟수   (한도 10만/일)
//    put    Worker 가 KV 에 쓰거나 지운 횟수 (한도 1,000/일)
//    ids    그날 다녀간 기기 번호 (앱이 보내는 임의의 번호. 사람 수를 세려고 쓴다)
//    groups 목장별 읽기 횟수
// ─────────────────────────────────────────────────────────────

const STAT_PREFIX  = '__stat__';
const STAT_TTL     = 60 * 24 * 3600;   // 60일 뒤 저절로 사라진다
const FLUSH_COUNT  = 20;               // 이만큼 쌓이면 적는다
const FLUSH_MS     = 60 * 1000;        // 또는 이만큼 지나면 적는다
const MAX_IDS      = 600;              // 기기 번호는 이만큼까지만 모은다
const MAX_GROUPS   = 120;

const LIMITS = { req: 100000, get: 100000, put: 1000 };

function dayKey(d) {
  // 한국 시간 기준 날짜. Worker 는 UTC 로 도니 9시간을 더한다.
  const t = new Date((d || Date.now()) + 9 * 3600 * 1000);
  return t.toISOString().slice(0, 10);
}

// isolate 하나가 들고 있는 임시 장부
let buf = null;
let lastFlush = 0;

function bufFor(day) {
  if (!buf || buf.day !== day) {
    buf = { day, req: 0, get: 0, put: 0, ids: new Set(), groups: {}, n: 0 };
    lastFlush = Date.now();
  }
  return buf;
}

function note(ev) {
  const b = bufFor(dayKey());
  b.req += (ev.req || 0);
  b.get += (ev.get || 0);
  b.put += (ev.put || 0);
  if (ev.id && b.ids.size < MAX_IDS) b.ids.add(String(ev.id).slice(0, 24));
  if (ev.group) {
    const g = String(ev.group).slice(0, 24);
    if (b.groups[g] || Object.keys(b.groups).length < MAX_GROUPS) {
      b.groups[g] = (b.groups[g] || 0) + 1;
    }
  }
  b.n++;
}

function shouldFlush() {
  if (!buf || buf.n === 0) return false;
  return buf.n >= FLUSH_COUNT || (Date.now() - lastFlush) >= FLUSH_MS;
}

async function flush(env) {
  if (!buf || buf.n === 0) return;
  const b = buf;
  buf = null;                       // 먼저 비워 둔다 (적는 동안 들어오는 건 다음 판에)
  lastFlush = Date.now();
  const key = STAT_PREFIX + b.day;
  let cur = { req: 0, get: 0, put: 0, ids: [], groups: {} };
  try {
    const raw = await env.PRAYER.get(key);
    if (raw) cur = JSON.parse(raw);
  } catch (e) { /* 못 읽으면 처음부터 */ }

  cur.req = (cur.req || 0) + b.req;              // 받은 요청 수 (집계 자신은 요청이 아니다)
  cur.get = (cur.get || 0) + b.get + 1;          // 집계가 방금 한 읽기도 센다
  cur.put = (cur.put || 0) + b.put + 1;          // 집계가 곧 할 쓰기도 센다

  const ids = new Set(cur.ids || []);
  b.ids.forEach(x => { if (ids.size < MAX_IDS) ids.add(x); });
  cur.ids = Array.from(ids);

  cur.groups = cur.groups || {};
  for (const g of Object.keys(b.groups)) {
    if (cur.groups[g] || Object.keys(cur.groups).length < MAX_GROUPS) {
      cur.groups[g] = (cur.groups[g] || 0) + b.groups[g];
    }
  }

  try {
    await env.PRAYER.put(key, JSON.stringify(cur), { expirationTtl: STAT_TTL });
  } catch (e) { /* 집계가 실패해도 앱은 그대로 돌아야 한다 */ }
}

// 최근 n일치를 돌려준다. 아직 적히지 않고 쌓여 있는 몫도 오늘 칸에 더해 보여 준다.
async function readStats(env, n) {
  const days = [];
  const today = dayKey();
  for (let i = 0; i < n; i++) {
    const day = dayKey(Date.now() - i * 86400000);
    let rec = { req: 0, get: 0, put: 0, ids: [], groups: {} };
    try {
      const raw = await env.PRAYER.get(STAT_PREFIX + day);
      if (raw) rec = JSON.parse(raw);
    } catch (e) { /* 없으면 0 */ }
    const row = {
      day,
      req: rec.req || 0,
      get: rec.get || 0,
      put: rec.put || 0,
      people: (rec.ids || []).length,
      groups: rec.groups || {}
    };
    if (day === today && buf && buf.day === today) {   // 아직 안 적힌 몫
      row.req += buf.req; row.get += buf.get; row.put += buf.put;
      row.pending = buf.n;
    }
    days.push(row);
  }
  return { days, limits: LIMITS, tz: 'Asia/Seoul' };
}

const UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36';
function naverHeaders() {
  return {
    'User-Agent': UA,
    'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
    'Accept-Language': 'ko-KR,ko;q=0.9,en;q=0.8',
    'Referer': 'https://terms.naver.com/',
    'Upgrade-Insecure-Requests': '1'
  };
}

// 성경 관련 사전을 우선
const PREFERRED = ['라이프성경사전', '교회용어사전', '성경백과', '성경사전', '기독교', '성서'];

const BASE = 'https://terms.naver.com';
const abs = (href) => href.startsWith('http') ? href : BASE + href;

// ── 방법 1 (현재 네이버) : feed_item 카드 안의 항목 링크 ──
function findFeed(html) {
  const out = [];
  const parts = html.split('class="feed_item"');
  for (let i = 1; i < parts.length && out.length < 15; i++) {
    const block = parts[i].slice(0, 6000);
    const hrefs = [];
    const re = /href="([^"]+)"/g;
    let m;
    while ((m = re.exec(block)) !== null) hrefs.push(m[1].replace(/&amp;/g, '&'));
    const href = hrefs.find(h =>
      h.startsWith('/') && !h.startsWith('//') && !h.startsWith('/~') &&
      h.indexOf('-') !== -1 && h.indexOf('#') !== 0);
    if (!href) continue;
    if (out.some(h => h.href === href)) continue;
    out.push({ href, url: abs(href), block, how: 'feed' });
  }
  return out;
}

// ── 방법 2 : 예전 방식 entry.naver?docId=... ──
function findClassic(html) {
  const out = [];
  const re = /entry\.naver\?([^"'\s>\\]+)/g;
  let m;
  while ((m = re.exec(html)) !== null && out.length < 15) {
    const qs = m[1].replace(/&amp;/g, '&');
    const g = (k) => { const x = qs.match(new RegExp('(?:^|&)' + k + '=([^&]+)')); return x ? x[1] : ''; };
    const docId = g('docId'); if (!docId) continue;
    let u = BASE + '/entry.naver?docId=' + docId;
    if (g('cid')) u += '&cid=' + g('cid');
    if (g('categoryId')) u += '&categoryId=' + g('categoryId');
    if (out.some(h => h.url === u)) continue;
    out.push({ href: u, url: u, block: html.slice(m.index, m.index + 2500), how: 'classic' });
  }
  return out;
}

// ── 방법 3 : 제목-ID 형태의 링크를 통째로 훑기 ──
function findSlug(html) {
  const out = [];
  const re = /href="(\/(?!~)[^"\/#?]*-[A-Za-z0-9]{8,}[^"]*)"/g;
  let m;
  while ((m = re.exec(html)) !== null && out.length < 15) {
    const href = m[1].replace(/&amp;/g, '&');
    if (out.some(h => h.href === href)) continue;
    out.push({ href, url: abs(href), block: html.slice(Math.max(0, m.index - 300), m.index + 2500), how: 'slug' });
  }
  return out;
}

function findEntries(html) {
  let hits = findFeed(html);
  if (!hits.length) hits = findClassic(html);
  if (!hits.length) hits = findSlug(html);
  return hits;
}

async function fetchSearch(query, host) {
  const url = 'https://' + host + '/search.naver?query=' + encodeURIComponent(query);
  const res = await fetch(url, { headers: naverHeaders() });
  return { url, status: res.status, html: await res.text() };
}

async function lookupDict(query) {
  for (const host of ['terms.naver.com', 'm.terms.naver.com']) {
    let r;
    try { r = await fetchSearch(query, host); } catch (e) { continue; }
    if (r.status !== 200) continue;
    const hits = findEntries(r.html);
    if (!hits.length) continue;
    // 찾은 말이 실제로 들어 있는 항목만 쓴다. 전에는 첫 항목을 그냥 집어,
    // 지식백과에 없는 성경 이름이 엉뚱한 것으로 이어졌다
    // (여호하난 → 호남정맥, 베레기야 → 벼랑). (2026-12-28)
    const sure = hits.filter(h => h.block.includes(query));
    for (const name of PREFERRED) {
      for (const h of sure) if (h.block.includes(name)) return { url: h.url, source: name, how: h.how };
    }
    if (sure.length) return { url: sure[0].url, source: '', how: sure[0].how };
    return null;        // 맞는 것이 없으면 앱이 '찾기 목록'을 보여 준다
  }
  return null;
}

// ── 진단 ──
async function debugDict(query) {
  const report = { query, tries: [] };
  for (const host of ['terms.naver.com', 'm.terms.naver.com']) {
    const t = { host };
    try {
      const r = await fetchSearch(query, host);
      t.status = r.status;
      t.htmlLength = r.html.length;
      t.counts = { feed: findFeed(r.html).length, classic: findClassic(r.html).length, slug: findSlug(r.html).length };
      t.entries = findEntries(r.html).slice(0, 4).map(h => ({ how: h.how, url: h.url }));
      const pick = await (async () => { try { return await lookupDict(query); } catch (e) { return null; } })();
      t.chosen = pick;
      const i = r.html.indexOf('class="feed_item"');
      t.firstCard = (i !== -1) ? r.html.slice(i, i + 1400) : '(feed_item 없음)';
    } catch (e) {
      t.error = String((e && e.message) || e);
    }
    report.tries.push(t);
    if (t.counts && (t.counts.feed || t.counts.classic || t.counts.slug)) break;
  }
  return report;
}

export default {
  async fetch(request, env, ctx) {
    if (request.method === 'OPTIONS') return new Response(null, { status: 204, headers: CORS });
    const url = new URL(request.url);
    const id = (url.searchParams.get('id') || '').trim();      // 앱이 보내는 기기 번호
    const g  = (url.searchParams.get('g')  || '').trim();      // 목장 이름 (집계용)

    // 집계를 적어 두는 일은 앱을 기다리게 하지 않는다
    const later = (p) => { try { ctx && ctx.waitUntil(p); } catch (e) {} };

    try {
      if (request.method === 'GET') {
        // ── 사용량 보기 ── (집계에 넣지 않는다. 관리자만 가끔 본다)
        const stat = url.searchParams.get('stat');
        if (stat) {
          const n = Math.max(1, Math.min(31, parseInt(stat, 10) || 7));
          return json(await readStats(env, n));
        }

        const dict = (url.searchParams.get('dict') || '').trim();
        if (dict) {
          if (url.searchParams.get('debug')) return json(await debugDict(dict));
          note({ req: 1, id, group: g });
          if (shouldFlush()) later(flush(env));
          let hit = null;
          try { hit = await lookupDict(dict); } catch (e) { hit = null; }
          if (!hit) return json({ url: '', reason: 'not_found' });
          return json({ url: hit.url, source: hit.source },
                      200, { 'Cache-Control': 'public, max-age=86400' });
        }

        const group = (url.searchParams.get('group') || '').trim();
        if (!group) return json({ error: 'group 파라미터 필요' }, 400);
        const text = (await env.PRAYER.get(group)) ?? '';
        note({ req: 1, get: 1, id, group: g });
        if (shouldFlush()) later(flush(env));
        return json({ text });
      }

      if (request.method === 'POST') {
        const body = await request.json();
        const group = (body.group || '').trim();
        const text = (body.text || '').trim();
        if (!group) return json({ error: 'group 필드 필요' }, 400);
        if (text === '') await env.PRAYER.delete(group);
        else await env.PRAYER.put(group, text);
        note({ req: 1, put: 1, id: id || body.id, group: g || body.g });
        if (shouldFlush()) later(flush(env));
        return json({ ok: true });
      }

      return json({ error: 'Method not allowed' }, 405);
    } catch (e) {
      return json({ error: e.message }, 500);
    }
  }
};
