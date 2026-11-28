// =============================================================================================
// k6 load test for agentic-service (Phase 1): spiky, open-model traffic in the millions.
//
//   Default profile at PEAK_RPS=2000: ~21.5 min, ~2.3 million requests
//     warm-up -> ramp -> HOLD PEAK -> 2x spike -> recover -> 3x flash crowd -> recover -> ramp down
//
// Open model on purpose (ramping-arrival-rate): requests arrive on schedule whether or not the
// service keeps up, like real users. A closed model (N looping VUs) slows down with the system
// and hides the latency it causes ("coordinated omission"). When k6 runs out of VUs to keep the
// schedule, it reports dropped_iterations: the load generator itself saturated.
//
// Distributed: k8s/loadgen/k6-job.yaml runs N copies with --execution-segment, and k6 splits
// rates and VUs across them. Every number below is the TOTAL across all pods.
//
// Environment (all optional):
//   TARGET_URL        http://agentic-service.arsenal.svc.cluster.local:8080
//   PEAK_RPS          2000   total requests/s at "1x"
//   SYNTHETIC_SHARE   0.2    share of traffic to the CPU-bound synthetic endpoint
//   ENTERPRISE_SHARE  0.3    share of agent traffic routed to the SQL tool loop
//   TIME_SCALE        1      0.05 compresses the whole profile ~20x for a smoke run
//   MAX_VUS           12000  VU ceiling (in-flight requests) across all pods
//   REQUEST_TIMEOUT   10s
// =============================================================================================

import http from 'k6/http';
import { check } from 'k6';
import exec from 'k6/execution';
import { Rate, Trend } from 'k6/metrics';

const BASE_URL = __ENV.TARGET_URL || 'http://agentic-service.arsenal.svc.cluster.local:8080';
const PEAK_RPS = Number(__ENV.PEAK_RPS || 2000);
const SYNTHETIC_SHARE = Number(__ENV.SYNTHETIC_SHARE || 0.2);
const ENTERPRISE_SHARE = Number(__ENV.ENTERPRISE_SHARE || 0.3);
const TIME_SCALE = Number(__ENV.TIME_SCALE || 1);
const MAX_VUS = Number(__ENV.MAX_VUS || 12000);
const REQUEST_TIMEOUT = __ENV.REQUEST_TIMEOUT || '10s';

// [duration in seconds, target as a multiple of peak]. Each stage ramps linearly to its target.
const PROFILE = [
  [120, 0.1], //  warm-up: JIT compilation, connection pools, HPA baseline
  [180, 1.0], //  ramp to peak
  [360, 1.0], //  HOLD maximum sustained throughput
  [20, 2.0], //   spike 1: double the load in 20 s...
  [60, 2.0], //   ...and hold it: HPA has time to react
  [20, 1.0],
  [180, 1.0], //  recovery under load: do latency and errors return to baseline?
  [10, 3.0], //   spike 2: flash crowd, 3x in 10 s: faster than any autoscaler
  [30, 3.0],
  [10, 1.0],
  [120, 1.0],
  [180, 0], //    ramp down: scale-in, connection draining
];

function stages(peak) {
  return PROFILE.map(([seconds, multiple]) => ({
    duration: `${Math.max(1, Math.round(seconds * TIME_SCALE))}s`,
    target: Math.round(peak * multiple),
  }));
}

const agentPeak = PEAK_RPS * (1 - SYNTHETIC_SHARE);
const syntheticPeak = PEAK_RPS * SYNTHETIC_SHARE;

export const options = {
  discardResponseBodies: true, // millions of bodies would cost k6 memory, not tell us anything
  summaryTrendStats: ['avg', 'med', 'p(90)', 'p(95)', 'p(99)', 'p(99.9)', 'max'],
  scenarios: {
    agent: {
      executor: 'ramping-arrival-rate',
      exec: 'agentQuery',
      timeUnit: '1s',
      startRate: 0,
      preAllocatedVUs: Math.max(1, Math.round(MAX_VUS * 0.15)),
      maxVUs: Math.max(1, Math.round(MAX_VUS * 0.85)),
      stages: stages(agentPeak),
      gracefulStop: '30s',
    },
    synthetic: {
      executor: 'ramping-arrival-rate',
      exec: 'syntheticBatch',
      timeUnit: '1s',
      startRate: 0,
      preAllocatedVUs: Math.max(1, Math.round(MAX_VUS * 0.03)),
      maxVUs: Math.max(1, Math.round(MAX_VUS * 0.15)),
      stages: stages(syntheticPeak),
      gracefulStop: '30s',
    },
  },
  thresholds: {
    // SLO markers: they colour the summary; they do not stop the test.
    'http_req_duration{scenario:agent}': ['p(95)<2500', 'p(99)<5000'],
    'http_req_duration{scenario:synthetic}': ['p(99)<1500'],
    'http_req_duration{route:direct}': ['p(99)<5000'],
    'http_req_duration{route:enterprise}': ['p(99)<6000'],
    checks: ['rate>0.95'],
    shed: ['rate<0.10'],
    dropped_iterations: ['count<1000'],
    // Money guard: if half of all requests hard-fail for 2 minutes, the system is down and
    // further load only burns credits. Abort.
    hard_failures: [{ threshold: 'rate<0.5', abortOnFail: true, delayAbortEval: '2m' }],
  },
};

// 429 is graceful load shedding (admission control, bulkheads): fast, cheap, retryable. It is
// counted separately instead of as a failure, so "shedding" and "breaking" stay distinguishable.
http.setResponseCallback(http.expectedStatuses({ min: 200, max: 299 }, 429));

const shed = new Rate('shed'); //                     429: the service protected itself
const upstreamUnavailable = new Rate('upstream_503'); // 503: model provider limited / KB down
const hardFailures = new Rate('hard_failures'); //   other 5xx, timeouts, resets
const latencyWhenServed = new Trend('latency_when_served', true); // 200s only: shedding is fast and would flatter p99

const JSON_HEADERS = { 'Content-Type': 'application/json' };

const DIRECT_QUERIES = [
  'How should I shard a URL shortener that takes 100k writes per second?',
  'Compare leader-based and leaderless replication for a session store.',
  'When does a write-through cache beat cache-aside?',
  'How would you design idempotent payment retries?',
  'What breaks first when a Kafka consumer group rebalances under load?',
  'Explain the trade-offs of token bucket versus sliding window rate limiting.',
  'How do you avoid a thundering herd when a hot cache key expires?',
  'Design a leaderboard for 50 million daily active users.',
];

// The [[route:...]] marker lets the in-cluster mock LLM route this request into the SQL tool
// loop, which runs real Cloud SQL queries through the service's tools.
const ENTERPRISE_QUERIES = [
  '[[route:ENTERPRISE_DATA]] What incidents has checkout-api had in the last 30 days?',
  '[[route:ENTERPRISE_DATA]] Show the profile for customer CUST-1001 and any recent incidents on checkout-api.',
  '[[route:ENTERPRISE_DATA]] Were there SEV2 incidents on checkout-api this month, and which customer is CUST-1001?',
];

function pick(list) {
  return list[Math.floor(Math.random() * list.length)];
}

function record(res, tags) {
  const status = res.status;
  shed.add(status === 429, tags);
  upstreamUnavailable.add(status === 503, tags);
  hardFailures.add(status === 0 || (status >= 500 && status !== 503), tags);
  if (status === 200) {
    latencyWhenServed.add(res.timings.duration, tags);
  }
  check(res, { 'served or shed (200/429)': (r) => r.status === 200 || r.status === 429 }, tags);
}

export function setup() {
  const res = http.get(`${BASE_URL}/actuator/health/readiness`, { timeout: '5s' });
  if (res.status !== 200) {
    exec.test.abort(`target not ready: GET /actuator/health/readiness returned ${res.status}`);
  }
}

export function agentQuery() {
  const enterprise = Math.random() < ENTERPRISE_SHARE;
  const route = enterprise ? 'enterprise' : 'direct';
  const query = pick(enterprise ? ENTERPRISE_QUERIES : DIRECT_QUERIES);
  const res = http.post(`${BASE_URL}/api/v1/agent/query`, JSON.stringify({ query }), {
    headers: JSON_HEADERS,
    timeout: REQUEST_TIMEOUT,
    tags: { name: 'POST /api/v1/agent/query', route },
  });
  record(res, { route });
}

// CPU-bound, no LLM: the request that drives CPU throttling and the HPA.
export function syntheticBatch() {
  const body = {
    kind: Math.random() < 0.5 ? 'ALGORITHM_EDGE_CASES' : 'SYSTEM_DESIGN_CRITIQUES',
    mode: 'ALGORITHMIC',
    totalRecords: 50,
    seed: Math.floor(Math.random() * 1e9),
  };
  const res = http.post(`${BASE_URL}/api/v1/synthetic/batches`, JSON.stringify(body), {
    headers: JSON_HEADERS,
    timeout: REQUEST_TIMEOUT,
    tags: { name: 'POST /api/v1/synthetic/batches', route: 'synthetic' },
  });
  record(res, { route: 'synthetic' });
}

// A compact, greppable summary. Each k6 pod reports only its own segment; counts add up across
// pods, but percentiles do not. Take fleet-wide p99 from the server-side histograms (playbook).
export function handleSummary(data) {
  const m = data.metrics;
  const value = (name, stat) => (m[name] && m[name].values[stat] !== undefined ? m[name].values[stat] : null);
  const round = (x) => (x === null ? null : Math.round(x * 100) / 100);

  const summary = {
    segment: __ENV.K6_SEGMENT || 'full',
    requests: value('http_reqs', 'count'),
    rps: round(value('http_reqs', 'rate')),
    agent_ms: {
      p50: round(value('http_req_duration{scenario:agent}', 'med')),
      p95: round(value('http_req_duration{scenario:agent}', 'p(95)')),
      p99: round(value('http_req_duration{scenario:agent}', 'p(99)')),
      max: round(value('http_req_duration{scenario:agent}', 'max')),
    },
    synthetic_p99_ms: round(value('http_req_duration{scenario:synthetic}', 'p(99)')),
    served_p99_ms: round(value('latency_when_served', 'p(99)')),
    shed_rate: round(value('shed', 'rate')),
    upstream_503_rate: round(value('upstream_503', 'rate')),
    hard_failure_rate: round(value('hard_failures', 'rate')),
    dropped_iterations: value('dropped_iterations', 'count') || 0,
    max_vus: value('vus_max', 'max'),
    thresholds_failed: Object.entries(m)
      .flatMap(([name, metric]) =>
        Object.entries(metric.thresholds || {})
          .filter(([, result]) => !result.ok)
          .map(([expr]) => `${name}: ${expr}`)
      ),
  };

  const lines = [
    '',
    `=== k6 summary (segment ${summary.segment}) ===`,
    `requests            ${summary.requests} (${summary.rps}/s)`,
    `agent latency (ms)  p50 ${summary.agent_ms.p50}  p95 ${summary.agent_ms.p95}  p99 ${summary.agent_ms.p99}  max ${summary.agent_ms.max}`,
    `synthetic p99 (ms)  ${summary.synthetic_p99_ms}`,
    `served-only p99     ${summary.served_p99_ms}`,
    `shed (429)          ${summary.shed_rate}`,
    `upstream 503        ${summary.upstream_503_rate}`,
    `hard failures       ${summary.hard_failure_rate}`,
    `dropped iterations  ${summary.dropped_iterations}   (load generator saturated if > 0)`,
    `thresholds failed   ${summary.thresholds_failed.length ? summary.thresholds_failed.join('; ') : 'none'}`,
    '',
    `K6_SUMMARY_JSON ${JSON.stringify(summary)}`,
    '',
  ];
  return { stdout: lines.join('\n') };
}
