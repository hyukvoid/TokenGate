import http from 'k6/http';
import { Counter } from 'k6/metrics';
import { BASE_URL, pickApiKey } from './common.js';

export const status200 = new Counter('tokengate_http_200');
export const status503 = new Counter('tokengate_http_503');
export const status500 = new Counter('tokengate_http_500');

export const options = {
  scenarios: {
    steady_100rps: {
      executor: 'constant-arrival-rate',
      rate: 100,
      timeUnit: '1s',
      duration: __ENV.DURATION || '60s',
      preAllocatedVUs: 50,
      maxVUs: 150
    }
  },
  summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max']
};

export default function () {
  const apiKey = pickApiKey();
  const payload = JSON.stringify({
    model: 'gpt-4o-mini-mock',
    messages: [{ role: 'user', content: `chaos2 ${__VU}-${__ITER}-${Math.random()}` }],
    max_tokens: 32,
    temperature: 0.7,
    stream: false,
    mock_options: { delay_ms: 15 }
  });

  const res = http.post(`${BASE_URL}/v1/chat/completions`, payload, {
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${apiKey}`
    },
    timeout: '10s'
  });

  if (res.status === 200) {
    status200.add(1);
  } else if (res.status === 503) {
    status503.add(1);
  } else if (res.status === 500) {
    status500.add(1);
  }
}
