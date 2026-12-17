// Throughput and latency test. Ramps up to RATE requests/second and holds it.
// Every request goes through nginx, a gateway, a Redis rate limit check, and
// an upstream service.
//
//   docker compose --profile loadtest run --rm -e RATE=5000 k6 run /scripts/throughput.js
import http from 'k6/http';
import { check } from 'k6';

const TARGET = __ENV.TARGET || 'http://localhost';
const RATE = parseInt(__ENV.RATE || '2000', 10);
const HOLD = __ENV.HOLD || '1m';

export const options = {
  scenarios: {
    load: {
      executor: 'ramping-arrival-rate',
      startRate: Math.max(1, Math.floor(RATE / 10)),
      timeUnit: '1s',
      preAllocatedVUs: 200,
      maxVUs: 3000,
      stages: [
        { target: RATE, duration: '20s' }, // ramp up
        { target: RATE, duration: HOLD },  // hold
      ],
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(99)<100'],
  },
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const id = Math.floor(Math.random() * 10000);
  const res = http.get(`${TARGET}/users/${id}`, { headers: { 'X-API-Key': 'loadtest-key' } });
  check(res, { 'status is 200': (r) => r.status === 200 });
}
