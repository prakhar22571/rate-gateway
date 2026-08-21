import http from 'k6/http';
import { check } from 'k6';
import { Counter, Trend } from 'k6/metrics';
import { textSummary } from 'https://jslib.k6.io/k6-summary/0.0.1/index.js';

const TARGET = __ENV.TARGET || 'http://localhost:8080';
const ROUTE = '/a';

// Must match deploy/config.yaml's route for ROUTE: token_bucket, 10 requests / 10s window.
const CONFIGURED_REQUESTS = 10;
const CONFIGURED_WINDOW_SECONDS = 10;
const CONFIGURED_RATE = CONFIGURED_REQUESTS / CONFIGURED_WINDOW_SECONDS;
const TOLERANCE = 0.3;

const allowed = new Counter('allowed_requests');
const denied = new Counter('denied_requests');
// isTime=true: k6 expects millisecond values here and renders them with
// duration formatting (matches how it treats http_req_duration).
const denialOnset = new Trend('denial_onset_ms', true);

const startTime = Date.now();

export const options = {
  scenarios: {
    ramping_requests: {
      executor: 'ramping-arrival-rate',
      startRate: 1,
      timeUnit: '1s',
      preAllocatedVUs: 20,
      maxVUs: 50,
      stages: [
        { target: 1, duration: '15s' },
        { target: 3, duration: '15s' },
        { target: 5, duration: '15s' },
        { target: 8, duration: '15s' },
      ],
    },
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(50)', 'p(95)', 'p(99)', 'max'],
  thresholds: {
    // Steady-state allow throughput over the whole run must track the
    // configured limit regardless of offered load, which is the actual
    // correctness property of a rate limiter (not "% of requests allowed",
    // which necessarily falls as offered load rises).
    allowed_requests: [
      `rate>${CONFIGURED_RATE * (1 - TOLERANCE)}`,
      `rate<${CONFIGURED_RATE * (1 + TOLERANCE)}`,
    ],
  },
};

export default function () {
  const res = http.get(`${TARGET}${ROUTE}`);
  check(res, { 'status is 200 or 429': (r) => r.status === 200 || r.status === 429 });

  if (res.status === 200) {
    allowed.add(1);
  } else if (res.status === 429) {
    denied.add(1);
    denialOnset.add(Date.now() - startTime);
  }
}

export function handleSummary(data) {
  const durationSeconds = data.state.testRunDurationMs / 1000;
  const allowedCount = data.metrics.allowed_requests ? data.metrics.allowed_requests.values.count : 0;
  const observedRate = allowedCount / durationSeconds;
  const firstDenialAt = data.metrics.denial_onset_ms ? data.metrics.denial_onset_ms.values.min / 1000 : null;

  const lines = [
    '',
    `configured limit:  ${CONFIGURED_REQUESTS} req / ${CONFIGURED_WINDOW_SECONDS}s (${CONFIGURED_RATE.toFixed(2)} req/s sustained)`,
    `observed allow rate: ${observedRate.toFixed(3)} req/s over ${durationSeconds.toFixed(1)}s`,
    `first denial at:   ${firstDenialAt !== null ? firstDenialAt.toFixed(2) + 's into the run' : 'no denials observed'}`,
    '',
  ].join('\n');

  return {
    stdout: textSummary(data, { indent: ' ', enableColors: false }) + lines,
  };
}
