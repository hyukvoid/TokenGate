import http from 'k6/http';
import { Counter } from 'k6/metrics';
import { BASE_URL, pickApiKey } from './common.js';

export const nodePrimary = new Counter('tokengate_node_primary');
export const nodeBackup = new Counter('tokengate_node_backup');
export const status200 = new Counter('tokengate_http_200');
export const status5xx = new Counter('tokengate_http_5xx');

export const options = {
  scenarios: {
    steady_100rps: {
      executor: 'constant-arrival-rate',
      rate: 100,
      timeUnit: '1s',
      duration: __ENV.DURATION || '105s',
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
    messages: [{ role: 'user', content: `chaos1 ${__VU}-${__ITER}-${Math.random()}` }],
    max_tokens: 32,
    temperature: 0.7,
    stream: false,
    mock_options: { delay_ms: 20 }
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
    const node = res.headers['X-Upstream-Node'] || res.headers['x-upstream-node'] || '';
    if (node === 'backup') {
      nodeBackup.add(1);
    } else {
      nodePrimary.add(1);
    }
  } else if (res.status >= 500) {
    status5xx.add(1);
  }
}
