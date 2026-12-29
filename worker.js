/* 메트로홈 실시간 지하철 중계 — Cloudflare Worker
 *
 * 왜 필요한가
 *   서울 열린데이터광장의 실시간 지하철 API는 http://swopenapi.seoul.go.kr 만 열려 있고(443 없음),
 *   https 페이지(GitHub Pages)에서는 브라우저가 혼합 콘텐츠로 막습니다. 이 Worker가 https 문을 열어 줍니다.
 *   인증키는 Worker 비밀값(SEOUL_KEY)에만 두므로 방문자 페이지 소스에 노출되지 않습니다.
 *
 * 엔드포인트
 *   1) GET /?station=<서울 열린데이터광장 역명>   (또는 /api/arrivals?station=...)
 *      → realtimeStationArrival 응답(JSON)을 그대로 돌려줍니다(역별 15초 캐시).
 *   2) GET /api/positions?all=1                   (또는 /api/positions)
 *      → realtimePosition(실시간 열차 위치) 19개 노선을 한 번에 묶어 반환(60초 캐시).
 *   3) GET /api/positions?line=3호선              (또는 ?lines=3호선,경의중앙선)
 *      → 지정한 노선만 반환(노선별 캐시).
 *
 * 하루 호출 한도 (서울 열린데이터광장 실시간 지하철 키 = 하루 1,000회, 도착·위치 API가 한도를 같이 씀)
 *   · 실시간 도착(?station=)을 위해 최소 250회는 남겨 둔다 → 위치 API 예산은 기본 600회/일.
 *   · 위치 스캔 1회 = 19호출. 예산 절반까지는 60초 TTL(2026-12-29 120→60: 실시간 도착 타이밍을
 *     절반 더 촘촘히 맞추려고), 그 뒤로는 남은 시간·예산에 맞춰
 *     TTL을 늘려(최대 900초) 하루 예산을 넘기지 않는다. 예산이 바닥나면 마지막 스냅샷을
 *     stale 표시로 내려 주고 다음 자정(KST)까지 새 호출을 멈춘다.
 *   · 새벽 01:00~05:00 (KST) 운행 종료 시간대에는 호출 0회 · 빈 목록을 돌려준다.
 *   · 스캔 결과·한도 카운터는 Cache API에 둔다(같은 데이터센터 안에서 공유).
 *   · 한도 카운터는 위치·도착 API 호출을 모두 세므로, 도착 API의 실제 사용량만큼 위치 예산이 줄어든다.
 */

const TTL = 15;              // 초 — 같은 역은 15초에 한 번만 서울 API를 부릅니다
const UPSTREAM = 'http://swopenapi.seoul.go.kr/api/subway';
const ROWS = 100;            // 한 역에서 받을 최대 행 수(서울 API 최대 허용 범위 안)

/* 실시간 열차 위치(realtimePosition)가 실제로 응답하는 노선 이름 (2026-12-28 실측) */
const POS_LINES = ['1호선', '2호선', '3호선', '4호선', '5호선', '6호선', '7호선', '8호선', '9호선',
  '경의중앙선', '수인분당선', '경춘선', '신분당선', '우이신설선', '경강선', '서해선', '신림선', '공항철도', 'GTX-A'];
const POS_ALIAS = {
  '1': '1호선', '2': '2호선', '3': '3호선', '4': '4호선', '5': '5호선', '6': '6호선', '7': '7호선', '8': '8호선', '9': '9호선',
  '경의': '경의중앙선', '경의중앙': '경의중앙선', '분당': '수인분당선', '수인분당': '수인분당선',
  '경춘': '경춘선', '신분당': '신분당선', '우이': '우이신설선', '우이신설': '우이신설선',
  '경강': '경강선', '서해': '서해선', '신림': '신림선', '공항': '공항철도', 'GTX북': 'GTX-A', 'GTX남': 'GTX-A', 'GTX-A': 'GTX-A',
};
const POS_ROWS = 200;        // 노선 하나에서 받을 최대 행 수(가장 긴 1호선이 70여 행)
const POS_STALE_SEC = 180;   // 초 — 이보다 오래된 스냅샷(ageSec)은 stale:true 로 표시한다(클라이언트는 recptnDt 180초 초과 열차를 숨긴다)
const POS_TTL_MIN = 60;      // 초 — 기본 새로고침 간격 (2026-12-29: 120→60. 예산 절반(300회=15.8스캔)까지 이 간격)
const POS_TTL_MAX = 900;     // 초 — 예산이 빠듯할 때 늘려 쓰는 최대 간격
const DAY_LIMIT = 1000;      // 서울 실시간 지하철 키 하루 한도
const ARRIVALS_RESERVE = 250;// 도착 API를 위해 남겨 둘 몫
const POS_HARD_CAP = DAY_LIMIT - ARRIVALS_RESERVE;   // 위치 API가 쓸 수 있는 전체 상한(기본 750)

const CORS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET,OPTIONS',
  'Access-Control-Allow-Headers': 'Content-Type',
};
const INTERNAL = 'https://metrohome-live.internal';

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (request.method === 'OPTIONS') return new Response(null, { status: 204, headers: CORS });

    const path = url.pathname.replace(/\/+$/, '');
    if (path === '/api/positions') return positions(request, env, ctx, url);

    /* 기존 실시간 도착(?station=...) — 그대로 유지. /api/arrivals 경로도 받아 준다. */
    return arrivals(request, env, ctx, url);
  },
};

/* ===================== 실시간 도착 (기존) ===================== */
async function arrivals(request, env, ctx, url) {
  const station = (url.searchParams.get('station') || '').trim();
  if (!station) return json({ ok: false, reason: 'station_required' }, 400);

  const key = env.SEOUL_KEY || '';
  if (!key) return json({ ok: false, reason: 'key_missing' }, 500);

  const cache = caches.default;
  const cacheKey = new Request(url.origin + '/arrivals/' + encodeURIComponent(station), { method: 'GET' });
  const hit = await cache.match(cacheKey);
  if (hit) {
    const r = new Response(hit.body, hit);
    r.headers.set('X-Cache', 'HIT');
    Object.entries(CORS).forEach(([k, v]) => r.headers.set(k, v));
    return r;
  }

  const kst = kstParts(Date.now());
  const q = await readQuota(cache, kst.day);
  await writeQuota(cache, ctx, kst.day, Object.assign({}, q, { arr: (q.arr || 0) + 1 }));

  const qq = encodeURIComponent(station);
  const up = `${UPSTREAM}/${encodeURIComponent(key)}/json/realtimeStationArrival/0/${ROWS}/${qq}`;
  let body = '';
  try {
    const res = await fetch(up, { headers: { 'User-Agent': 'metrohome-live/1.2' } });
    body = await res.text();
  } catch (e) {
    return json({ ok: false, reason: 'upstream_error', detail: String(e).slice(0, 120) }, 502);
  }

  const out = new Response(body, {
    status: 200,
    headers: {
      'Content-Type': 'application/json; charset=utf-8',
      'Cache-Control': `public, max-age=${TTL}`,
      'X-Cache': 'MISS',
      ...CORS,
    },
  });
  ctx.waitUntil(cache.put(cacheKey, out.clone()));
  return out;
}

/* ===================== 실시간 열차 위치 ===================== */
async function positions(request, env, ctx, url) {
  const key = env.SEOUL_KEY || '';
  if (!key) return json({ ok: false, reason: 'key_missing' }, 500);

  const nowMs = Date.now();
  const kst = kstParts(nowMs);
  const cache = caches.default;
  const isAll = url.searchParams.get('all') === '1' || (!url.searchParams.get('line') && !url.searchParams.get('lines'));
  let reqLines;
  if (isAll) {
    reqLines = POS_LINES.slice();
  } else {
    const raw = (url.searchParams.get('lines') || url.searchParams.get('line') || '').split(',').map(s => s.trim()).filter(Boolean);
    const picked = [];
    raw.forEach(s => {
      const name = POS_ALIAS[s] || s;
      if (POS_LINES.indexOf(name) > -1 && picked.indexOf(name) < 0) picked.push(name);
    });
    if (!picked.length) return json({ ok: false, reason: 'unknown_line', supported: POS_LINES }, 400);
    reqLines = picked;
  }
  const tag = isAll ? 'all' : reqLines.slice().sort().join(',');
  const cacheKey = new Request(INTERNAL + '/positions/v1/' + encodeURIComponent(tag), { method: 'GET' });

  const hit = await cache.match(cacheKey);
  let staleHit = null;
  if (hit) {
    try {
      const d = await hit.json();
      const age = Math.max(0, Math.round((nowMs - Date.parse(d.updatedAt)) / 1000));
      d.cached = true;
      d.ageSec = age;
      /* 오래된 캐시를 신선한 것처럼 돌려주지 않는다 — 180초를 넘으면 stale:true (가장 오래된 열차 recptnDt 도 180초 이상)
         오프아워 빈 응답(offHours)은 stale 을 붙이지 않는다 */
      d.stale = age >= POS_STALE_SEC || !!d.stale;
      d.staleAfterSec = POS_STALE_SEC;
      if (!d.stale || d.offHours) {
        /* 신선한 캐시 — 다음 요청은 자료가 만료(180초)되는 때에 맞춘다 */
        d.retryAfterSec = Math.max(20, Math.min(d.ttlSec - age, Math.max(20, POS_STALE_SEC - age)));
        return jsonWith(d, 200, 'HIT');
      }
      /* 만료된 캐시 — 예산이 남으면 아래에서 새로 스캔하고, 아니면 이 만료 값(stale:true)을 그대로 돌려준다 */
      d.retryAfterSec = Math.max(20, Math.min(d.ttlSec - age, POS_STALE_SEC));
      staleHit = d;
    } catch (e) { /* 깨진 캐시는 무시하고 새로 받는다 */ }
  }

  /* 운행 종료 시간대(KST 01:00~05:00) — 서울 API 호출 0회 */
  if (kst.min >= 60 && kst.min < 300) {
    const to5 = Math.max(30, (300 - kst.min) * 60 - kst.sec);
    return jsonWith({
      ok: true, updatedAt: new Date(nowMs).toISOString(), ttlSec: to5, retryAfterSec: Math.min(to5, 600),
      offHours: true, cached: false, lines: {}, errors: {}, count: 0,
    }, 200, 'OFFHOURS');
  }

  /* 같은 스캔이 동시에 들어오면 한 번만 나가게(in-flight dedup) */
  const flightKey = tag;
  globalThis.__posFlight = globalThis.__posFlight || {};
  if (globalThis.__posFlight[flightKey]) {
    try {
      const d = await globalThis.__posFlight[flightKey];
      const copy = Object.assign({}, d, { cached: true });
      return jsonWith(copy, 200, 'SHARED');
    } catch (e) { /* 아래에서 새로 시도 */ }
  }

  const budget = clampInt(env.POS_DAILY_BUDGET, 100, POS_HARD_CAP, 600);
  const quota = await readQuota(cache, kst.day);
  const posUsed = quota.pos || 0;
  const arrUsed = quota.arr || 0;
  const remain = Math.min(budget - posUsed, POS_HARD_CAP - arrUsed - posUsed);
  const n = reqLines.length;

  if (remain < n) {
    /* 예산 소진 — 방금 읽은 만료 캐시가 있으면 그대로(stale:true) 돌려준다 */
    if (staleHit) {
      const toMid = Math.max(120, (1440 - kst.min) * 60 - kst.sec);
      staleHit.retryAfterSec = Math.min(toMid, 600);
      return jsonWith(staleHit, 200, 'HIT-STALE');
    }
    /* 하루 예산 소진 — 마지막 스냅샷을 stale 로 내려 주고 자정(KST)까지 새 호출을 멈춘다 */
    const last = await cache.match(new Request(INTERNAL + '/positions/v1/all-last', { method: 'GET' }));
    let lastD = null;
    if (last) { try { lastD = await last.json(); } catch (e) {} }
    const toMidnight = Math.max(120, (1440 - kst.min) * 60 - kst.sec);
    if (lastD && (isAll || reqLines.every(l => lastD.lines && lastD.lines[l]))) {
      const lines = {};
      reqLines.forEach(l => { if (lastD.lines[l]) lines[l] = lastD.lines[l]; });
      return jsonWith({
        ok: true, updatedAt: lastD.updatedAt, ttlSec: toMidnight, retryAfterSec: toMidnight,
        cached: true, stale: true, staleAfterSec: POS_STALE_SEC, ageSec: Math.max(0, Math.round((nowMs - Date.parse(lastD.updatedAt)) / 1000)),
        quotaLimited: true, lines: lines, errors: {},
        count: Object.keys(lines).reduce((s, k) => s + lines[k].length, 0),
        quota: { used: posUsed, arrUsed: arrUsed, budget: budget, limited: true },
      }, 200, 'QUOTA');
    }
    return jsonWith({
      ok: false, reason: 'quota_limited', updatedAt: null, ttlSec: toMidnight, retryAfterSec: toMidnight,
      cached: false, quotaLimited: true, lines: {}, errors: {}, count: 0,
      quota: { used: posUsed, arrUsed: arrUsed, budget: budget, limited: true },
    }, 200, 'QUOTA');
  }

  /* 이번에 부를 호출 수를 미리 예약(다른 요청과 겹쳐도 예산을 넘기지 않게) */
  await writeQuota(cache, ctx, kst.day, Object.assign({}, quota, { pos: posUsed + n }));

  const ttlSec = computeTtl(kst, budget, posUsed + n, arrUsed, n);
  const work = (async () => {
    const lines = {}, errors = {};
    let okCount = 0;
    await Promise.all(reqLines.map(async (line) => {
      try {
        const up = `${UPSTREAM}/${encodeURIComponent(key)}/json/realtimePosition/0/${POS_ROWS}/${encodeURIComponent(line)}`;
        const res = await fetch(up, { headers: { 'User-Agent': 'metrohome-live/1.2' } });
        const d = await res.json();
        const em = d && d.errorMessage;
        const code = (em && em.code) || (d && d.code) || '';
        if (code === 'INFO-000') {
          const rows = compactRows(d.realtimePositionList || []);
          lines[line] = rows;
          okCount++;
        } else if (code === 'INFO-200') {
          lines[line] = [];
          okCount++;
        } else {
          errors[line] = code || ('status_' + (d && d.status));
        }
      } catch (e) {
        errors[line] = 'upstream_error';
      }
    }));
    const out = {
      ok: okCount > 0 || Object.keys(errors).length === 0,
      updatedAt: new Date().toISOString(),
      ttlSec: ttlSec,
      retryAfterSec: Math.min(ttlSec, POS_STALE_SEC),   /* 클라이언트는 자료가 만료되는 때(180초)에 다시 묻는다 */
      cached: false,
      ageSec: 0,
      stale: false,
      staleAfterSec: POS_STALE_SEC,
      offHours: false,
      lines: lines,
      errors: errors,
      count: Object.keys(lines).reduce((s, k) => s + (lines[k] ? lines[k].length : 0), 0),
      quota: { used: posUsed + n, arrUsed: arrUsed, budget: budget, limited: false },
    };
    return out;
  })();
  globalThis.__posFlight[flightKey] = work;
  let out;
  try { out = await work; } finally { delete globalThis.__posFlight[flightKey]; }

  const res = jsonWith(out, 200, 'MISS');
  ctx.waitUntil(cache.put(cacheKey, new Response(JSON.stringify(Object.assign({}, out, { cached: false })), {
    status: 200,
    headers: { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': `public, max-age=${ttlSec}` },
  })));
  if (isAll && out.count > 0) {
    ctx.waitUntil(cache.put(new Request(INTERNAL + '/positions/v1/all-last', { method: 'GET' }), new Response(JSON.stringify(out), {
      status: 200,
      headers: { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'public, max-age=86400' },
    })));
  }
  return res;
}

/* 서울 API 행 → { no, st, updn, status, dest, express, recptnDt } 로 줄이고, 같은 열차번호는 최신 수신만 남긴다 */
function compactRows(list) {
  const byNo = {}, order = [];
  (list || []).forEach(r => {
    if (!r) return;
    const no = String(r.trainNo == null ? '' : r.trainNo).trim();
    const row = {
      no: no,
      st: r.statnNm || '',
      updn: String(r.updnLine == null ? '' : r.updnLine),
      status: String(r.trainSttus == null ? '' : r.trainSttus),
      dest: r.statnTnm || '',
      express: String(r.directAt == null ? '0' : r.directAt),
      recptnDt: r.recptnDt || '',
    };
    if (!no) { order.push(row); return; }
    if (!(no in byNo)) { byNo[no] = order.length; order.push(row); return; }
    const prev = order[byNo[no]];
    if (String(row.recptnDt) > String(prev.recptnDt)) order[byNo[no]] = row;
  });
  return order;
}

/* 예산이 넉넉하면 60초, 절반을 넘겨 쓰면 남은 시간·예산에 맞춰 최대 900초까지 늘린다 */
function computeTtl(kst, budget, used, arrUsed, n) {
  if (used < budget * 0.5) return POS_TTL_MIN;
  const secLeftDay = Math.max(60, (1440 - kst.min) * 60 - kst.sec);
  const secLeftSvc = Math.max(60, (1500 - kst.min) * 60 - kst.sec);
  const secLeft = Math.min(secLeftDay, secLeftSvc);
  const remain = Math.max(1, Math.min(budget - used, POS_HARD_CAP - arrUsed - used));
  const pace = Math.ceil(secLeft * n / remain);
  return Math.max(POS_TTL_MIN, Math.min(POS_TTL_MAX, pace));
}

/* ===================== 한도 카운터 (Cache API) ===================== */
async function readQuota(cache, day) {
  const mem = globalThis.__quotaMem;
  const memHit = mem && mem.day === day ? mem.v : null;
  try {
    const r = await cache.match(new Request(INTERNAL + '/quota/v1/' + day, { method: 'GET' }));
    if (r) {
      const v = await r.json();
      globalThis.__quotaMem = { day: day, v: v };
      if (memHit && (memHit.pos || 0) > (v.pos || 0)) return memHit;   /* 같은 데이터센터의 더 최신 메모리 값 */
      return v;
    }
  } catch (e) { /* 캐시를 못 쓰면 메모리 값만 */ }
  return memHit || { pos: 0, arr: 0 };
}
async function writeQuota(cache, ctx, day, v) {
  globalThis.__quotaMem = { day: day, v: v };
  try {
    await cache.put(new Request(INTERNAL + '/quota/v1/' + day, { method: 'GET' }), new Response(JSON.stringify(v), {
      status: 200,
      headers: { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'public, max-age=90000' },
    }));
  } catch (e) { /* 무시 */ }
}

/* KST 기준 날짜·분·초 */
function kstParts(ms) {
  const d = new Date(ms + 9 * 3600 * 1000);
  const day = d.getUTCFullYear() + (d.getUTCMonth() + 1 < 10 ? '0' : '') + (d.getUTCMonth() + 1) + (d.getUTCDate() < 10 ? '0' : '') + d.getUTCDate();
  return { day: day, min: d.getUTCHours() * 60 + d.getUTCMinutes(), sec: d.getUTCSeconds() };
}
function clampInt(v, lo, hi, dflt) {
  const n = parseInt(v, 10);
  if (!isFinite(n)) return dflt;
  return n < lo ? lo : (n > hi ? hi : n);
}

function jsonWith(obj, status, cacheState) {
  return new Response(JSON.stringify(obj), {
    status: status || 200,
    headers: {
      'Content-Type': 'application/json; charset=utf-8',
      'X-Cache': cacheState || '',
      ...CORS,
    },
  });
}
function json(obj, status) {
  return new Response(JSON.stringify(obj), {
    status: status || 200,
    headers: { 'Content-Type': 'application/json; charset=utf-8', ...CORS },
  });
}
