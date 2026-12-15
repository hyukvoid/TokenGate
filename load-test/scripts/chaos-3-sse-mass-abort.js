import http from 'k6/http';
import { Counter } from 'k6/metrics';
import { BASE_URL, pickApiKey } from './common.js';

export const completedStreams = new Counter('tokengate_chaos3_completed');
export const abortedStreams = new Counter('tokengate_chaos3_aborted');

export const options = {
  scenarios: {
    mass_sse_abort: {
      executor: 'per-vu-iterations',
      vus: 1000,
      iterations: 1,
      maxDuration: '60s'
    }
  }
};

export default function () {
  const apiKey = pickApiKey();
  const shouldAbort = __VU <= 500;
  const payload = JSON.stringify({
    model: 'gpt-4o-mini-mock',
    messages: [{ role: 'user', content: `chaos3 sse vu=${__VU}` }],
    max_tokens: 120,
    temperature: 0.7,
    stream: true,
    mock_options: {
      delay_ms: 30,
      token_interval_ms: 100
    }
  });

  const res = http.post(`${BASE_URL}/v1/chat/completions`, payload, {
    headers: {
      'Content-Type': 'application/json',
      Accept: 'text/event-stream, application/json',
      Authorization: `Bearer ${apiKey}`
    },
    timeout: shouldAbort ? '2s' : '40s'
  });

  if (shouldAbort) {
    abortedStreams.add(1);
  } else if (res.status === 200 && res.body && res.body.indexOf('[DONE]') !== -1) {
    completedStreams.add(1);
  }
}
