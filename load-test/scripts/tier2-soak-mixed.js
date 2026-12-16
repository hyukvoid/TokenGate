import http from 'k6/http';
import { Counter } from 'k6/metrics';
import { BASE_URL, pickApiKey } from './common.js';

const DURATION = __ENV.DURATION || '600s';
const JSON_RPS = parseInt(__ENV.JSON_RPS || '200', 10);
const SSE_VUS = parseInt(__ENV.SSE_VUS || '200', 10);

export const jsonOk = new Counter('tokengate_soak_json_ok');
export const jsonFail = new Counter('tokengate_soak_json_fail');
export const sseOk = new Counter('tokengate_soak_sse_ok');
export const sseFail = new Counter('tokengate_soak_sse_fail');

export const options = {
  scenarios: {
    json_load: {
      executor: 'constant-arrival-rate',
      exec: 'jsonScenario',
      rate: JSON_RPS,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: 60,
      maxVUs: 250
    },
    sse_load: {
      executor: 'constant-vus',
      exec: 'sseScenario',
      vus: SSE_VUS,
      duration: DURATION
    }
  },
  summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max']
};

export function jsonScenario() {
  const apiKey = pickApiKey();
  const payload = JSON.stringify({
    model: 'gpt-4o-mini-mock',
    messages: [{ role: 'user', content: `soak-json ${__VU}-${__ITER}-${Math.random()}` }],
    max_tokens: 24,
    temperature: 0.7,
    stream: false,
    mock_options: { delay_ms: 10 }
  });
  const res = http.post(`${BASE_URL}/v1/chat/completions`, payload, {
    headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${apiKey}` },
    timeout: '10s'
  });
  if (res.status === 200) jsonOk.add(1);
  else jsonFail.add(1);
}

export function sseScenario() {
  const apiKey = pickApiKey();
  const payload = JSON.stringify({
    model: 'gpt-4o-mini-mock',
    messages: [{ role: 'user', content: `soak-sse ${__VU}-${__ITER}` }],
    max_tokens: 40,
    temperature: 0.7,
    stream: true,
    mock_options: { delay_ms: 15, token_interval_ms: 50 }
  });
  const res = http.post(`${BASE_URL}/v1/chat/completions`, payload, {
    headers: {
      'Content-Type': 'application/json',
      Accept: 'text/event-stream, application/json',
      Authorization: `Bearer ${apiKey}`
    },
    timeout: '25s'
  });
  if (res.status === 200 && res.body && res.body.indexOf('[DONE]') !== -1) sseOk.add(1);
  else sseFail.add(1);
}
