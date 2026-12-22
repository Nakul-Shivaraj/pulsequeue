// PulseQueue load test (k6)
// 1. Fires JOBS jobs at the API at RATE jobs per second and measures API speed.
// 2. Then waits until the workers finish them all and reports jobs per minute.
//
// Run:  k6 run loadtest/load.js
// Change size:  k6 run -e JOBS=3000 -e RATE=100 loadtest/load.js
import http from "k6/http";
import { check, sleep } from "k6";

const API = __ENV.API_URL || "http://localhost:3000";
const JOBS = Number(__ENV.JOBS || 2000);
const RATE = Number(__ENV.RATE || 50); // jobs sent per second

export const options = {
  scenarios: {
    submit_jobs: {
      executor: "constant-arrival-rate",
      rate: RATE,
      timeUnit: "1s",
      duration: `${Math.ceil(JOBS / RATE)}s`,
      preAllocatedVUs: 50,
      maxVUs: 300,
    },
  },
  thresholds: {
    http_req_failed: ["rate<0.01"], // under 1% of requests fail
    http_req_duration: ["p(95)<250"], // 95% of requests answer in under 250ms
  },
  teardownTimeout: "15m",
};

function getStats() {
  return http.get(`${API}/stats`).json();
}

// Runs once before the test: remember how many jobs were already done
export function setup() {
  const stats = getStats();
  return { doneBefore: stats.byStatus.done || 0, start: Date.now() };
}

// Runs once per job: submit it
export default function () {
  const res = http.post(
    `${API}/jobs`,
    JSON.stringify({ type: "load_test", payload: {} }),
    { headers: { "Content-Type": "application/json" } }
  );
  check(res, { "job accepted (201)": (r) => r.status === 201 });
}

// Runs once at the end: wait for the workers to empty the queue, then report
export function teardown(data) {
  console.log("All jobs sent. Waiting for workers to finish...");
  let stats = getStats();
  while (stats.queue.waiting + stats.queue.active + stats.queue.delayed > 0) {
    sleep(1);
    stats = getStats();
  }
  const seconds = (Date.now() - data.start) / 1000;
  const processed = (stats.byStatus.done || 0) - data.doneBefore;

  console.log("========== RESULT ==========");
  console.log(`Jobs processed:   ${processed}`);
  console.log(`Total time:       ${seconds.toFixed(1)}s (sending + processing)`);
  console.log(`Throughput:       ${Math.round((processed / seconds) * 60)} jobs/min`);
  console.log("============================");
}
