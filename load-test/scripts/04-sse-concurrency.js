import http from 'k6/http';
import { check } from 'k6';
import { Counter, Trend } from 'k6/metrics';
import { BASE_URL, pickApiKey } from './common.js';

const TARGET_VUS = parseInt(__ENV.TARGET_VUS || '1000', 10);
const HOLD_DURATION = __ENV.HOLD_DURATION || '90s';
const MAX_TOKENS = parseInt(__ENV.MAX_TOKENS || '100', 10);
const TOKEN_INTERVAL_MS = parseInt(__ENV.TOKEN_INTERVAL_MS || '100', 10);

export const sseDoneOk = new Counter('tokengate_sse_done_ok');
export const sseFailed = new Counter('tokengate_sse_failed');
export const sseTtftMs = new Trend('tokengate_sse_ttft_ms', true);

export const options = {
  stages: [
    { duration: '15s', target: TARGET_VUS },
    { duration: HOLD_DURATION, target: TARGET_VUS },
    { duration: '15s', target: 0 }
  ],
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max']
};

export default function () {
  const apiKey = pickApiKey();
  const payload = JSON.stringify({
    model: 'gpt-4o-mini-mock',
    messages: [
      { role: 'user', content: `SSE concurrency stream vu=${__VU} iter=${__ITER}` }
    ],
    max_tokens: MAX_TOKENS,
    temperature: 0.7,
    stream: true,
    mock_options: {
      delay_ms: 30,
      token_interval_ms: TOKEN_INTERVAL_MS
    }
  });

  const res = http.post(`${BASE_URL}/v1/chat/completions`, payload, {
    headers: {
      'Content-Type': 'application/json',
      Accept: 'text/event-stream',
      Authorization: `Bearer ${apiKey}`
    },
    timeout: '45s'
  });

  if (res.timings && res.timings.waiting >= 0) {
    sseTtftMs.add(res.timings.waiting);
  }

  const ok = res.status === 200 && res.body && res.body.indexOf('[DONE]') !== -1;
  if (ok) {
    sseDoneOk.add(1);
  } else {
    sseFailed.add(1);
  }

  check(res, {
    'sse status 200 and [DONE]': () => ok
  });
}
