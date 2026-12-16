import http from 'k6/http';
import { Counter } from 'k6/metrics';
import { BASE_URL, pickApiKey } from './common.js';

export const sse200 = new Counter('tokengate_xmx256_200');
export const sse503 = new Counter('tokengate_xmx256_503');
export const sseErr = new Counter('tokengate_xmx256_err');

export const options = {
  stages: [
    { duration: '10s', target: 1500 },
    { duration: '25s', target: 1500 },
    { duration: '10s', target: 100 },
    { duration: '15s', target: 100 },
    { duration: '5s', target: 0 }
  ],
  summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max']
};

export default function () {
  const apiKey = pickApiKey();
  const payload = JSON.stringify({
    model: 'gpt-4o-mini-mock',
    messages: [{ role: 'user', content: `xmx256-sse ${__VU}-${__ITER}` }],
    max_tokens: 80,
    temperature: 0.7,
    stream: true,
    mock_options: { delay_ms: 20, token_interval_ms: 100 }
  });

  const res = http.post(`${BASE_URL}/v1/chat/completions`, payload, {
    headers: {
      'Content-Type': 'application/json',
      Accept: 'text/event-stream, application/json',
      Authorization: `Bearer ${apiKey}`
    },
    timeout: '25s'
  });

  if (res.status === 200 && res.body && res.body.indexOf('[DONE]') !== -1) sse200.add(1);
  else if (res.status === 503) sse503.add(1);
  else sseErr.add(1);
}
