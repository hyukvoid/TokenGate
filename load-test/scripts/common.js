import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

export const BASE_URL = __ENV.BASE_URL || 'http://host.docker.internal:8080';

const HOT_KEYS = ['tg_bench_hot_01', 'tg_bench_hot_02'];
const CACHE_PROMPT_POOL = Array.from(
  { length: 50 },
  (_, i) => `Explain backend bottleneck pattern #${i + 1} in three concise sentences.`
);

export const status200 = new Counter('tokengate_http_200');
export const status5xx = new Counter('tokengate_http_5xx');
export const status429 = new Counter('tokengate_http_429');
export const statusOther = new Counter('tokengate_http_other');

function pad4(n) {
  return String(n).padStart(4, '0');
}

export function pickApiKey() {
  if (Math.random() < 0.2) {
    return HOT_KEYS[Math.floor(Math.random() * HOT_KEYS.length)];
  }
  const idx = Math.floor(Math.random() * 998) + 1;
  return `tg_bench_user_${pad4(idx)}`;
}

export function buildPayload(vu, iter) {
  const isCacheable = Math.random() < 0.25;
  const content = isCacheable
    ? CACHE_PROMPT_POOL[Math.floor(Math.random() * CACHE_PROMPT_POOL.length)]
    : `Explain InnoDB row locking and HikariCP sizing for vu=${vu} iter=${iter} nonce=${Math.random().toString(36).slice(2)}`;

  return JSON.stringify({
    model: 'gpt-4o-mini-mock',
    messages: [
      { role: 'system', content: 'You are a concise backend architect.' },
      { role: 'user', content }
    ],
    max_tokens: 64,
    temperature: isCacheable ? 0.0 : 0.7,
    stream: false,
    mock_options: {
      delay_ms: 30,
      jitter_ms: 10
    }
  });
}

export function sendCompletion(vu, iter) {
  const apiKey = pickApiKey();
  const payload = buildPayload(vu, iter);
  const res = http.post(`${BASE_URL}/v1/chat/completions`, payload, {
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${apiKey}`
    },
    timeout: '30s'
  });

  if (res.status === 200) {
    status200.add(1);
  } else if (res.status >= 500) {
    status5xx.add(1);
  } else if (res.status === 429) {
    status429.add(1);
  } else {
    statusOther.add(1);
  }

  check(res, {
    'status is 200': (r) => r.status === 200
  });

  return res;
}
