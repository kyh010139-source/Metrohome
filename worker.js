/* 메트로홈 실시간 도착 중계 — Cloudflare Worker
 *
 * 왜 필요한가
 *   서울 열린데이터광장의 실시간 지하철 도착정보는 http://swopenapi.seoul.go.kr 만 열려 있고(443 없음),
 *   https 페이지(GitHub Pages)에서는 브라우저가 혼합 콘텐츠로 막습니다. 이 Worker가 https 문을 열어 줍니다.
 *   인증키는 Worker 비밀값(SEOUL_KEY)에만 두므로 방문자 페이지 소스에 노출되지 않습니다.
 *
 * 배포 (둘 중 하나)
 *   1) 대시보드: Cloudflare → Workers & Pages → Create Worker → 이 파일 내용 붙여넣기 → Deploy
 *      → Settings → Variables and Secrets → Add → 이름 SEOUL_KEY, 값: 실시간 지하철 인증키 → Encrypt
 *   2) wrangler: npm i -g wrangler && wrangler deploy worker.js --name metrohome-live
 *      wrangler secret put SEOUL_KEY
 *
 * 쓰는 법 (페이지에서)
 *   GET https://<이름>.<계정>.workers.dev/?station=<서울 열린데이터광장 역명>
 *   → swopenapi 의 realtimeStationArrival 응답(JSON)을 그대로 돌려줍니다(15초 캐시).
 *   역명은 보낸 그대로 넘깁니다(예: '서울', '총신대입구(이수)', '신촌(경의중앙선)', '4.19 민주묘지').
 *   API가 역명을 정확히 일치시켜 찾기 때문에 괄호 부기나 띄어쓰기를 떼지 않습니다.
 *   행 수는 0/100 으로 넉넉히 받아 서울역(20행 이상)·청량리·김포공항처럼 붐비는 역에서
 *   노선·방향이 잘려 나가지 않게 합니다.
 *
 * 하루 호출 한도
 *   서울 열린데이터광장 실시간 키는 하루 1,000회입니다. 역별 15초 캐시 + 엣지 캐시로
 *   같은 역을 여러 사람이 봐도 상류 호출은 15초에 1번만 나갑니다.
 */

const TTL = 15;              // 초 — 같은 역은 15초에 한 번만 서울 API를 부릅니다
const UPSTREAM = 'http://swopenapi.seoul.go.kr/api/subway';
const ROWS = 100;            // 한 역에서 받을 최대 행 수(서울 API 최대 허용 범위 안)

const CORS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET,OPTIONS',
  'Access-Control-Allow-Headers': 'Content-Type',
};

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (request.method === 'OPTIONS') return new Response(null, { status: 204, headers: CORS });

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

    const q = encodeURIComponent(station);
    const up = `${UPSTREAM}/${encodeURIComponent(key)}/json/realtimeStationArrival/0/${ROWS}/${q}`;
    let body = '';
    try {
      const res = await fetch(up, { headers: { 'User-Agent': 'metrohome-live/1.1' } });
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
  },
};

function json(obj, status) {
  return new Response(JSON.stringify(obj), {
    status: status || 200,
    headers: { 'Content-Type': 'application/json; charset=utf-8', ...CORS },
  });
}
