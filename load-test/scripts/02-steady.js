import { sendCompletion } from './common.js';

export const options = {
  vus: 200,
  duration: '5m',
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max']
};

export default function () {
  sendCompletion(__VU, __ITER);
}
