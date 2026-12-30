/* 메트로홈 실시간 지하철 중계 — Cloudflare Worker (2026-12-29 개편)

 * 왜 필요한가
 *   서울 열린데이터광장의 실시간 지하철 API는 http://swopenapi.seoul.go.kr 만 열려 있고(443 없음),
 *   https 페이지(GitHub Pages)에서는 브라우저가 혼합 콘텐츠로 막습니다. 이 Worker가 https 문을 열어 줍니다.
 *   인증키는 Worker 비밀값(SEOUL_KEY)에만 두므로 방문자 페이지 소스에 노출되지 않습니다.
 *
 * 엔드포인트
 *   1) GET /?station=<역명>  (또는 /api/arrivals?station=...)
 *      → realtimeStationArrival/ALL 한 번의 호출로 받은 전 역 스냅샷에서 그 역 행만 골라 돌려줍니다.
 *        (예전: 역마다 1회 호출 → 이제: 전 역 1회 호출. 도착 API 호출 수가 역 수와 무관)
 *   2) GET /api/positions?all=1   (또는 /api/positions)
 *      → realtimePosition(실시간 열차 위치) 19개 노선을 한 번에 묶어 반환(기본 60초 캐시).
 *   3) GET /api/positions?line=3호선   (또는 ?lines=3호선,경의중앙선)
 *
 * 하루 호출 한도 (서울 열린데이터광장 실시간 지하철 키 = 인증키 1개당 1일 1,000회. 모든 실시간 지하철 API가 한도를 같이 씀)
 *   · env.DAILY_LIMIT 로 조정(기본 1000). 0 = 무제한(활용사례(갤러리) 등록으로 제한이 풀린 키).
 *   · 한도가 있으면 도착(ALL) 예산 50% · 위치 예산 50% 로 나눠 쓴다.
 *     - 도착 ALL: 기본 15초 TTL(전 역 동시). 예산 절반을 넘기면 남은 시간·예산에 맞춰 최대 180초까지 늘린다.
 *     - 위치: 19호출/스캔. 기본 60초 TTL. 예산 절반을 넘기면 남은 시간·예산에 맞춰 최대 900초까지 늘린다.
 *   · 서울 API 가 ERROR-337(데이터요청은 일일 호출 건수 초과)을 주면 그날은 곧바로
 *     {ok:false, reason:'quota_limited'} 를 돌려주고 자정(KST)까지 서울 API 를 더 부르지 않는다.
 *   · 새벽 01:00~05:00 (KST) 운행 종료 시간대에는 호출 0회 · 빈 목록을 돌려준다.
 *   · 한도 카운터는 Cache API + isolate 메모리에 둔다(같은 데이터센터 안에서 공유 — 콜로별로 따로 셀 수 있어
 *     최종 한도는 서울 API 의 ERROR-337 이 알려 준다).
 */

const ARR_TTL_MIN = 15;      // 초 — 전 역 도착 스냅샷(realtimeStationArrival/ALL) 기본 갱신 간격
const ARR_TTL_MAX = 180;     // 초 — 예산이 빠듯할 때 늘려 쓰는 최대 간격
const POS_TTL_MIN = 60;      // 초 — 실시간 열차 위치 기본 갱신 간격
const POS_TTL_MAX = 3600;    // 초 — 하루 예산 페이싱 간격 상한(1시간)
const POS_STALE_SEC = 180;   // 초 — 이보다 오래된 스냅샷(ageSec)은 stale:true 로 표시
/* 2026-12-30 — 하루 예산 페이싱(공정 분배 + 버스트 크레딧).
   예전: 예산 절반을 쓰기 전까지 60초 TTL → 보기 시작 13분 만에 절반 소진, 그 뒤 180초 stale 재스캔이
   TTL 을 무시해 남은 절반도 1시간 안에 소진 → 오후엔 quota_limited(자정까지 끊김).
   이제: 서비스 시간(05:00~01:00 KST)에 비례해 오늘 쓸 수 있는 호출 수가 조금씩 쌓이고(fair share),
   그 위에 '지금 보고 있을 때 바로 보여 주는' 버스트 크레딧(19호선 스캔 6회분)을 얹는다. */
const SVC_START_MIN = 300;        // 05:00 KST
const SVC_END_MIN = 1500;         // 다음 날 01:00 KST
const POS_BURST_CREDIT = 114;     // 호출 수 — 19호선 스캔 6회분(60초 갱신 6분)
const POS_CACHE_KEEP = 86400;     // 초 — 페이싱으로 쉬는 동안에도 마지막 스냅샷을 돌려줄 수 있게 캐시 보관
const UPSTREAM = 'http://swopenapi.seoul.go.kr/api/subway';
const ROWS = 100;            // (옛 역별 도착 호출용 — 지금은 쓰지 않음)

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
    return arrivals(request, env, ctx, url);
  },
};

/* ============ 서울 API 응답 코드 해석 (ERROR-337 = 일일 호출 한도 초과) ============ */
function upstreamCode(d) {
  if (!d || typeof d !== 'object') return '';
  return String((d.errorMessage && d.errorMessage.code) || d.code || '');
}
function isQuotaErr(code) { return code === 'ERROR-337'; }

async function markExhausted(cache, ctx, day) {
  globalThis.__mhExhausted = day;
  try {
    await cache.put(new Request(INTERNAL + '/exhausted/' + day, { method: 'GET' }), new Response('1', {
      status: 200, headers: { 'Content-Type': 'text/plain', 'Cache-Control': 'public, max-age=90000' },
    }));
  } catch (e) { /* 무시 */ }
}
async function isExhausted(cache, day) {
  if (globalThis.__mhExhausted === day) return true;
  try {
    const r = await cache.match(new Request(INTERNAL + '/exhausted/' + day, { method: 'GET' }));
    if (r) { globalThis.__mhExhausted = day; return true; }
  } catch (e) { /* 무시 */ }
  return false;
}

/* ===================== 실시간 도착 (realtimeStationArrival/ALL 원문 스냅샷) =====================
 * 전 역 1회 호출(ALL, 약 2MB)을 그대로 Cache API 에 저장해 두고(파싱·가공 없음 → CPU 거의 0),
 * 역 요청(?station=)마다 원문에서 그 역 행({…"statnNm":"역"…})만 정규식으로 뽑아 JSON.parse 합니다.
 * 2MB 를 매번 JSON.parse 하면 Workers 무료 CPU 한도(10ms)에 걸릴 수 있어 정규식으로 필요한 행만 읽는다. */
async function arrivals(request, env, ctx, url) {
  const station = (url.searchParams.get('station') || '').trim();
  if (!station) return json({ ok: false, reason: 'station_required' }, 400);

  const key = env.SEOUL_KEY || '';
  if (!key) return json({ ok: false, reason: 'key_missing' }, 500);

  const nowMs = Date.now();
  const kst = kstParts(nowMs);
  const cache = caches.default;
  const dayLimit = clampInt(env.DAILY_LIMIT, 0, 1000000, 1000);     /* 0 = 무제한(제한 해제된 키) */
  const arrCap = dayLimit > 0 ? Math.floor(dayLimit * 0.5) : 0;
  const rawKey = new Request(INTERNAL + '/arrivals-all/raw/v2', { method: 'GET' });

  if (await isExhausted(cache, kst.day)) return quotaArrival();

  const hit = await cache.match(rawKey);
  if (hit) {
    try {
      const text = await hit.text();
      const fetchedAt = hit.headers.get('X-Fetched-At') || new Date(nowMs).toISOString();
      const ttlSec = Number(hit.headers.get('X-Ttl-Sec') || ARR_TTL_MIN);
      const age = Math.max(0, Math.round((nowMs - Date.parse(fetchedAt)) / 1000));
      const rows = extractStationRows(text, station);
      return json({
        status: 200, code: rows.length ? 'INFO-000' : 'INFO-200', ok: true, station: station,
        realtimeArrivalList: rows, list_total_count: rows.length,
        fetchedAt: fetchedAt, ttlSec: ttlSec, ageSec: age, cached: true, source: 'ALL',
        retryAfterSec: Math.max(5, Math.min(ttlSec - age, ARR_TTL_MIN)),
      }, 200);
    } catch (e) { /* 깨진 캐시는 무시하고 새로 받는다 */ }
  }

  /* 운행 종료 시간대(KST 01:00~05:00) — 서울 API 호출 0회 */
  if (kst.min >= 60 && kst.min < 300) {
    return json({ status: 200, code: 'INFO-000', ok: true, offHours: true, realtimeArrivalList: [], list_total_count: 0, fetchedAt: new Date(nowMs).toISOString(), station: station }, 200);
  }

  const quota = await readQuota(cache, kst.day);
  const arrUsed = quota.arr || 0;
  const posUsed = quota.pos || 0;
  if (arrCap > 0 && ((arrUsed >= arrCap) || (dayLimit > 0 && arrUsed + posUsed >= dayLimit))) {
    return json({ ok: false, reason: 'quota_daily', status: 500, code: 'ERROR-337', message: '오늘 호출 예산을 다 썼어요. 자정에 다시 열려요.', realtimeArrivalList: [] }, 200);
  }

  await writeQuota(cache, ctx, kst.day, Object.assign({}, quota, { arr: arrUsed + 1 }));

  const ttlSec = computeArrTtl(kst, arrCap, arrUsed + 1);
  const up = `${UPSTREAM}/${encodeURIComponent(key)}/json/realtimeStationArrival/ALL`;
  let text = '';
  try {
    const res = await fetch(up, { headers: { 'User-Agent': 'metrohome-live/1.3' } });
    text = await res.text();
  } catch (e) {
    return json({ ok: false, reason: 'upstream_error', detail: String(e).slice(0, 120), realtimeArrivalList: [] }, 502);
  }
  /* 오류 응답은 작다(수백 바이트) — 그때만 JSON.parse 로 코드를 본다 */
  if (text.length < 5000) {
    let d = null;
    try { d = JSON.parse(text); } catch (e) { d = null; }
    const code = upstreamCode(d);
    if (isQuotaErr(code)) { await markExhausted(cache, ctx, kst.day); return quotaArrival(); }
    if (code && code !== 'INFO-000' && code !== 'INFO-200') {
      return json({ ok: false, reason: 'upstream_error', code: code, message: (d && ((d.errorMessage && d.errorMessage.message) || d.message)) || '', realtimeArrivalList: [] }, 200);
    }
  }
  if (text.indexOf('"realtimeArrivalList"') < 0) {
    return json({ ok: false, reason: 'upstream_error', detail: 'unexpected_body', realtimeArrivalList: [] }, 200);
  }

  const fetchedAt = new Date(nowMs).toISOString();
  ctx.waitUntil(cache.put(rawKey, new Response(text, {
    status: 200, headers: {
      'Content-Type': 'application/json; charset=utf-8',
      'Cache-Control': `public, max-age=${ttlSec}`,
      'X-Fetched-At': fetchedAt, 'X-Ttl-Sec': String(ttlSec),
    },
  })));

  const rows = extractStationRows(text, station);
  return json({
    status: 200, code: rows.length ? 'INFO-000' : 'INFO-200', ok: true, station: station,
    realtimeArrivalList: rows, list_total_count: rows.length,
    fetchedAt: fetchedAt, ttlSec: ttlSec, ageSec: 0, cached: false, source: 'ALL',
    retryAfterSec: Math.max(5, Math.min(ttlSec, ARR_TTL_MIN)),
  }, 200);
}

/* 원문(ALL 응답 텍스트)에서 한 역의 행만 꺼낸다. 이름이 정확히 없으면 '역'을 떼고/붙여 한 번 더 본다. */
var KEYS_ARR = ['subwayId', 'updnLine', 'trainLineNm', 'statnNm', 'statnId', 'statnFid', 'statnTid',
  'btrainSttus', 'btrainNo', 'bstatnNm', 'bstatnId', 'barvlDt', 'arvlMsg2', 'arvlMsg3', 'arvlCd',
  'recptnDt', 'ordkey', 'lstcarAt'];
function extractStationRows(text, station) {
  let rows = matchRows(text, station);
  if (!rows.length) {
    const s2 = station.replace(/역$/, '');
    if (s2 !== station) rows = matchRows(text, s2);
    if (!rows.length) rows = matchRows(text, s2 + '역');
  }
  return rows;
}
function matchRows(text, name) {
  if (!name) return [];
  const esc = String(name).replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  const re = new RegExp('\\{[^{}]*"statnNm"\\s*:\\s*"' + esc + '"[^{}]*\\}', 'g');
  const m = text.match(re);
  if (!m || !m.length) return [];
  const out = [];
  for (let i = 0; i < m.length; i++) {
    try {
      const r = JSON.parse(m[i]);
      const row = {};
      for (let k = 0; k < KEYS_ARR.length; k++) { const f = KEYS_ARR[k]; if (r[f] !== undefined) row[f] = r[f]; }
      out.push(row);
    } catch (e) { /* 조각이 깨졌으면 그 행만 건너뛴다 */ }
  }
  return out;
}

function quotaArrival() {
  return json({
    ok: false, reason: 'quota_limited', status: 500, code: 'ERROR-337',
    message: '서울시 실시간 지하철 API 일일 호출 한도(1,000회)를 넘었어요. 자정에 다시 열려요.',
    realtimeArrivalList: [],
  }, 200);
}

/* ===================== 실시간 열차 위치 ===================== */
async function positions(request, env, ctx, url) {
  const key = env.SEOUL_KEY || '';
  if (!key) return json({ ok: false, reason: 'key_missing' }, 500);

  const nowMs = Date.now();
  const kst = kstParts(nowMs);
  const cache = caches.default;
  const dayLimit = clampInt(env.DAILY_LIMIT, 0, 1000000, 1000);
  const posCap = dayLimit > 0 ? Math.floor(dayLimit * 0.5) : 0;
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
  const cacheKey = new Request(INTERNAL + '/positions/v2/' + encodeURIComponent(tag), { method: 'GET' });

  const exhausted = await isExhausted(cache, kst.day);

  /* 2026-12-30 — 스냅샷 캐시는 POS_CACHE_KEEP(24시간) 동안 보관하고, 새 스캔 여부는 d.ttlSec 로 정한다.
     (예전: max-age=ttlSec 이라 만료되면 캐시가 사라져, 예산이 없을 때 곧바로 quota_limited 로 떨어졌다) */
  const hit = await cache.match(cacheKey);
  let prev = null, prevAge = 0;
  if (hit) {
    try {
      prev = await hit.json();
      prevAge = Math.max(0, Math.round((nowMs - Date.parse(prev.updatedAt)) / 1000));
    } catch (e) { prev = null; }
  }
  if (prev && (prevAge < Number(prev.ttlSec || POS_TTL_MIN) || prev.offHours)) {
    const d = Object.assign({}, prev, { cached: true, ageSec: prevAge, stale: prevAge >= POS_STALE_SEC, staleAfterSec: POS_STALE_SEC });
    d.retryAfterSec = Math.max(20, Math.min(Math.max(20, d.ttlSec - prevAge), 600));
    return jsonWith(d, 200, 'HIT');
  }

  if (exhausted) return quotaPositions(prev, prevAge, nowMs, kst);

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

  const quota = await readQuota(cache, kst.day);
  const posUsed = quota.pos || 0;
  const arrUsed = quota.arr || 0;
  const remain = posCap > 0 ? Math.min(posCap - posUsed, dayLimit - arrUsed - posUsed) : 9999;
  const n = reqLines.length;

  /* 하루 예산 페이싱 — 지금까지 쌓인 몫(공정 분배 + 버스트 크레딧)을 넘으면 스캔하지 않고 마지막 스냅샷을 돌려준다 */
  if (posCap > 0) {
    const allowed = fairAllowed(posCap, kst, POS_BURST_CREDIT);
    if (posUsed + n > allowed) {
      const waitSec = secondsUntilAllowed(posCap, posUsed, kst, POS_BURST_CREDIT, n);
      return pacedPositions(prev, prevAge, nowMs, kst, waitSec);
    }
  }
  if (remain < n) return quotaPositions(prev, prevAge, nowMs, kst);

  /* 이번에 부를 호출 수를 미리 예약(다른 요청과 겹쳐도 예산을 넘기지 않게) */
  await writeQuota(cache, ctx, kst.day, Object.assign({}, quota, { pos: posUsed + n }));

  const ttlSec = computeTtl(kst, posCap, posUsed + n, n);
  const work = (async () => {
    const lines = {}, errors = {};
    let okCount = 0, quotaHit = false;
    await Promise.all(reqLines.map(async (line) => {
      try {
        const up = `${UPSTREAM}/${encodeURIComponent(key)}/json/realtimePosition/0/${POS_ROWS}/${encodeURIComponent(line)}`;
        const res = await fetch(up, { headers: { 'User-Agent': 'metrohome-live/1.3' } });
        const d = await res.json();
        const code = upstreamCode(d);
        if (code === 'INFO-000') {
          const rows = compactRows(d.realtimePositionList || []);
          lines[line] = rows;
          okCount++;
        } else if (code === 'INFO-200') {
          lines[line] = [];
          okCount++;
        } else if (isQuotaErr(code)) {
          quotaHit = true;
          errors[line] = code;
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
      retryAfterSec: Math.min(ttlSec, POS_STALE_SEC),
      cached: false,
      ageSec: 0,
      stale: false,
      staleAfterSec: POS_STALE_SEC,
      offHours: false,
      lines: lines,
      errors: errors,
      quotaHit: quotaHit,
      count: Object.keys(lines).reduce((s, k) => s + (lines[k] ? lines[k].length : 0), 0),
      quota: { used: posUsed + n, arrUsed: arrUsed, budget: posCap, limited: false },
    };
    return out;
  })();
  globalThis.__posFlight[flightKey] = work;
  let out;
  try { out = await work; } finally { delete globalThis.__posFlight[flightKey]; }

  if (out.quotaHit) {
    await markExhausted(cache, ctx, kst.day);
    return quotaPositions(prev, prevAge, nowMs, kst);
  }

  const res = jsonWith(out, 200, 'MISS');
  ctx.waitUntil(cache.put(cacheKey, new Response(JSON.stringify(Object.assign({}, out, { cached: false })), {
    status: 200,
    headers: { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': `public, max-age=${POS_CACHE_KEEP}` },
  })));
  if (isAll && out.count > 0) {
    ctx.waitUntil(cache.put(new Request(INTERNAL + '/positions/v1/all-last', { method: 'GET' }), new Response(JSON.stringify(out), {
      status: 200,
      headers: { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'public, max-age=86400' },
    })));
  }
  return res;
}

/* 일일 한도 소진 — 새 스냅샷을 주지 않는다. 마지막 스냅샷이 있으면 stale:true 로만 내려 준다. */
function quotaPositions(prev, prevAge, nowMs, kst) {
  const toMid = Math.max(120, (1440 - kst.min) * 60 - kst.sec);
  if (prev) {
    const d = Object.assign({}, prev, { cached: true, ageSec: prevAge, stale: prevAge >= POS_STALE_SEC, staleAfterSec: POS_STALE_SEC,
      retryAfterSec: Math.min(toMid, 600), quotaLimited: true, quotaReason: 'quota_limited' });
    return jsonWith(d, 200, 'HIT-STALE');
  }
  return jsonWith({
    ok: false, reason: 'quota_limited', quotaLimited: true, updatedAt: null,
    ttlSec: toMid, retryAfterSec: Math.min(toMid, 600), cached: false, stale: true,
    lines: {}, errors: {}, count: 0,
  }, 200, 'QUOTA');
}

/* 하루 예산 페이싱 — 2026-12-30.
   서비스 시간(05:00~01:00 KST)에 비례해 오늘 쓸 수 있는 호출 수가 쌓이고(fair share), 그 위에 버스트 크레딧을 얹는다.
   · 보기 시작하면 크레딧·쌓인 몫만큼은 60초 갱신으로 바로 보여 주고, 그 뒤에는 남은 시간에 맞춰 간격이 벌어진다.
   · 예산이 없을 때는 새 스캔 대신 마지막 스냅샷을 그대로 돌려주고 retryAfterSec 으로 다음에 물을 시각을 알려 준다.
   · 19호선 스캔 한 번 = 19호출. 하루 1,000호출(도착 500·위치 500)을 오후에 다 태우지 않는다. */
function svcFrac(kst) {
  const t = kst.min * 60 + kst.sec;
  const s0 = SVC_START_MIN * 60, s1 = SVC_END_MIN * 60;
  const el = Math.max(0, Math.min(s1 - s0, t - s0));
  return el / (s1 - s0);
}
function fairAllowed(cap, kst, credit) { return Math.floor(cap * svcFrac(kst)) + credit; }
function secondsUntilAllowed(cap, used, kst, credit, n) {
  if (cap <= 0) return 0;
  const need = (used + n - credit) / cap;
  if (need <= svcFrac(kst)) return 0;
  if (need >= 1) return 1800;
  const targetSec = SVC_START_MIN * 60 + need * (SVC_END_MIN - SVC_START_MIN) * 60;
  return Math.max(0, Math.ceil(targetSec - (kst.min * 60 + kst.sec)));
}
/* 페이싱으로 새 스캔을 쉬는 동안 — 마지막 스냅샷을 유지하고 다음 요청 시각만 알려 준다 */
function pacedPositions(prev, prevAge, nowMs, kst, waitSec) {
  const retry = Math.max(60, Math.min(1800, (waitSec > 0 && isFinite(waitSec)) ? waitSec : 600));
  if (prev) {
    const d = Object.assign({}, prev, { cached: true, ageSec: prevAge, stale: prevAge >= POS_STALE_SEC, staleAfterSec: POS_STALE_SEC,
      paced: true, ttlSec: retry, retryAfterSec: retry });
    return jsonWith(d, 200, 'HIT-PACED');
  }
  return jsonWith({
    ok: false, reason: 'quota_limited', quotaLimited: true, paced: true, updatedAt: null,
    ttlSec: retry, retryAfterSec: retry, cached: false, stale: true,
    lines: {}, errors: {}, count: 0,
  }, 200, 'QUOTA');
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

/* 위치 TTL — 2026-12-30: 다음 스캔이 허용될 때까지의 시간(공정 분배)을 그대로 TTL 로 쓴다.
   예전의 '예산 절반까지는 60초' 규칙은 보기 시작 13분 만에 절반을 태워 버려 없앴다. */
function computeTtl(kst, budget, used, n) {
  if (budget <= 0) return POS_TTL_MIN;               /* 무제한(제한 해제된 키) */
  const wait = secondsUntilAllowed(budget, used, kst, POS_BURST_CREDIT, n);
  if (!isFinite(wait) || wait <= 0) return POS_TTL_MIN;
  return Math.max(POS_TTL_MIN, Math.min(POS_TTL_MAX, wait));
}
/* 도착 ALL TTL — 넉넉하면 15초, 절반을 넘기면 남은 시간·예산에 맞춰 최대 180초까지 */
function computeArrTtl(kst, cap, used) {
  if (cap <= 0) return ARR_TTL_MIN;
  if (used < cap * 0.5) return ARR_TTL_MIN;
  const secLeft = Math.max(60, Math.min((1440 - kst.min) * 60 - kst.sec, (1500 - kst.min) * 60 - kst.sec));
  const remain = Math.max(1, cap - used);
  return Math.max(ARR_TTL_MIN, Math.min(ARR_TTL_MAX, Math.ceil(secLeft / remain)));
}

/* ===================== 한도 카운터 (Cache API + isolate 메모리) ===================== */
async function readQuota(cache, day) {
  const mem = globalThis.__quotaMem;
  const memHit = mem && mem.day === day ? mem.v : null;
  try {
    const r = await cache.match(new Request(INTERNAL + '/quota/v1/' + day, { method: 'GET' }));
    if (r) {
      const v = await r.json();
      globalThis.__quotaMem = { day: day, v: v };
      if (memHit && (memHit.pos || 0) + (memHit.arr || 0) > (v.pos || 0) + (v.arr || 0)) return memHit;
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
