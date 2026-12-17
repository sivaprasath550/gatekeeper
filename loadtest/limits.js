// Correctness under load: many clients share one free-tier API key while
// requests are spread across both gateway instances by nginx. The free tier is
// a token bucket of 100/min with bursts of 20, so over 60 seconds about
// 20 + 100 = 120 requests should succeed, no matter how many instances serve
// them or how hard we push.
//
//   docker compose --profile loadtest run --rm k6 run /scripts/limits.js
import http from 'k6/http';
import { Counter } from 'k6/metrics';

const TARGET = __ENV.TARGET || 'http://localhost';
const allowed = new Counter('allowed_200');
const limited = new Counter('rate_limited_429');
const other = new Counter('other_status');

http.setResponseCallback(http.expectedStatuses(200, 429));

export const options = {
  vus: 50,
  duration: '60s',
  thresholds: {
    // ~120 expected; the margin covers refill during the last second.
    allowed_200: ['count>=110', 'count<=125'],
    other_status: ['count==0'],
  },
};

export default function () {
  const res = http.get(`${TARGET}/orders/1`, { headers: { 'X-API-Key': 'demo-free-key' } });
  if (res.status === 200) allowed.add(1);
  else if (res.status === 429) limited.add(1);
  else other.add(1);
}
