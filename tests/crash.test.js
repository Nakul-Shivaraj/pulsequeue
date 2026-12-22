// Crash test: kill a worker in the middle of a job and prove the job still finishes.
// Needs the Docker Compose stack running (workers are named after their container).
// Run:  node --test tests/crash.test.js
const { test } = require("node:test");
const assert = require("node:assert/strict");
const { execSync } = require("node:child_process");

const API = process.env.API_URL || "http://localhost:3000";
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function waitFor(id, condition, timeoutMs) {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    const job = await (await fetch(`${API}/jobs/${id}`)).json();
    if (condition(job)) return job;
    await sleep(500);
  }
  throw new Error(`job ${id} timed out`);
}

test("a job survives its worker crashing mid-job", { timeout: 150000 }, async () => {
  // 1. Submit a slow job (15 seconds) so there's time to kill its worker
  const res = await fetch(`${API}/jobs`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ type: "crash_test", payload: { durationMs: 15000 } }),
  });
  const job = await res.json();

  // 2. Wait until a worker starts it
  const running = await waitFor(job.id, (j) => j.status === "processing" && j.worker, 30000);
  const victim = running.worker;
  console.log(`Job ${job.id} is running on worker ${victim}. Killing that worker now...`);

  // 3. Kill that worker instantly (SIGKILL, no chance to clean up)
  execSync(`docker kill ${victim}`, { stdio: "inherit" });

  // 4. The job's lock expires, another worker picks it up and finishes it
  const done = await waitFor(job.id, (j) => j.status === "done", 120000);
  console.log(`Job ${job.id} finished by ${done.worker} after ${done.attempts} attempts`);

  assert.equal(done.status, "done");
  assert.ok(done.attempts >= 2, "the job should have been started again after the crash");
});
