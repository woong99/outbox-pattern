// POST /v2/orders 에 고정 비율(RATE req/s)로 DURATION 동안 요청을 보낸다.
import http from 'k6/http';
import { check } from 'k6';

const RATE = Number(__ENV.RATE || 200);
const DURATION = __ENV.DURATION || '60s';

export const options = {
  scenarios: {
    orders: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: 50,
      maxVUs: 200,
    },
  },
  summaryTrendStats: ['avg', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const res = http.post(
    `${__ENV.BASE_URL || 'http://127.0.0.1:8080'}/v2/orders`,
    JSON.stringify({ productId: Math.floor(Math.random() * 1000) + 1, quantity: 1 }),
    { headers: { 'Content-Type': 'application/json' } },
  );
  check(res, { 'status is 201': (r) => r.status === 201 });
}
