import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const errors = new Counter('task_errors');
const taskLatency = new Trend('task_latency', true);
const base = __ENV.BASE_URL || 'http://localhost:8080';
const mode = __ENV.MODE || 'mixed';

export const options = {
  scenarios: {
    workload: {
      executor: 'ramping-arrival-rate',
      startRate: 100,
      timeUnit: '1s',
      preAllocatedVUs: 200,
      maxVUs: 1000,
      stages: [
        { target: 100, duration: '30s' },
        { target: 500, duration: '60s' },
        { target: 1000, duration: '60s' },
        { target: 2000, duration: '90s' },
        { target: 100, duration: '30s' },
      ],
    },
  },
  thresholds: {
    http_req_failed: [{ threshold: 'rate<0.01', abortOnFail: false }],
    http_req_duration: ['p(99)<100'],
    dropped_iterations: ['count==0'],
  },
};

export function setup() {
  const owner = 'load-test';
  const response = http.post(`${base}/api/v1/tasks`, JSON.stringify({
    title: 'Benchmark task', description: 'SIS4', status: 'TODO', priority: 1, dueAt: '',
  }), { headers: { 'Content-Type': 'application/json', 'X-User-Id': owner, 'Idempotency-Key': 'seed-task' } });
  if (response.status !== 201) throw new Error(`Seed failed: ${response.status} ${response.body}`);
  return { id: response.json('id'), owner };
}

export default function (state) {
  const write = mode === 'mixed' && Math.random() < 0.2;
  const path = `${base}/api/v1/tasks/${state.id}`;
  const headers = { 'X-User-Id': state.owner };
  const start = Date.now();
  let response;
  if (write) {
    const key = `load-${__VU}-${__ITER}`;
    response = http.post(`${base}/api/v1/tasks`, JSON.stringify({
      title: 'Another task', description: 'SIS4', status: 'TODO', priority: 1, dueAt: '',
    }), { headers: { ...headers, 'Content-Type': 'application/json', 'Idempotency-Key': key } });
  } else {
    response = http.get(path, { headers });
  }
  taskLatency.add(Date.now() - start);
  if (!check(response, { 'successful response': r => (write ? r.status === 201 : r.status === 200) })) errors.add(1);
}

export function handleSummary(data) {
  return {
    'results/k6-summary.json': JSON.stringify(data, null, 2),
    stdout: `Requests completed: ${data.metrics.http_reqs?.values?.count || 0}\n`
      + `HTTP p99 ms: ${data.metrics.http_req_duration?.values?.['p(99)'] || 'n/a'}\n`
      + `Dropped iterations: ${data.metrics.dropped_iterations?.values?.count || 0}\n`,
  };
}
