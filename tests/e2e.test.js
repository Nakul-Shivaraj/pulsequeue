// End-to-end tests: talk to the real running stack (API + workers + Redis + Postgres).
// Run locally with:  docker compose up -d   then   node --test tests/
const { test } = require("node:test");
const assert = require("node:assert/strict");

const API = process.env.API_URL || "http://localhost:3000";
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function createJob(body, headers = {}) {
  const res = await fetch(`${API}/jobs`, {
    method: "POST",
    headers: { "Content-Type": "application/json", ...headers },
    body: JSON.stringify(body),
  });
  return { status: res.status, job: await res.json() };
}

async function getJob(id) {
  const res = await fetch(`${API}/jobs/${id}`);
  return res.json();
}

// Check the job every half second until it reaches one of the wanted statuses
async function waitForStatus(id, wanted, timeoutMs = 30000) {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    const job = await getJob(id);
    if (wanted.includes(job.status)) return job;
    await sleep(500);
  }
  throw new Error(`job ${id} never reached ${wanted.join(" or ")}`);
}

test("a normal job gets processed", async () => {
  const { status, job } = await createJob({ type: "send_email" });
  assert.equal(status, 201);
  assert.equal(job.status, "queued");

  const done = await waitForStatus(job.id, ["done", "dead"]);
  assert.equal(done.status, "done");
  assert.equal(done.attempts, 1);
  assert.ok(done.worker, "should record which worker ran it");
});

test("a job that fails twice is retried and then succeeds", async () => {
  const { job } = await createJob({ type: "send_email", payload: { failTimes: 2 } });
  const done = await waitForStatus(job.id, ["done", "dead"]);
  assert.equal(done.status, "done");
  assert.equal(done.attempts, 3);
});

test("a job that keeps failing goes to the dead-letter queue, and can be retried", async () => {
  const { job } = await createJob({ type: "send_email", payload: { failTimes: 3 } });
  const dead = await waitForStatus(job.id, ["done", "dead"]);
  assert.equal(dead.status, "dead");
  assert.equal(dead.attempts, 3);

  const dlq = await (await fetch(`${API}/dlq`)).json();
  assert.ok(dlq.some((d) => d.id === job.id), "job should be in the dead-letter queue");

  const retryRes = await fetch(`${API}/jobs/${job.id}/retry`, { method: "POST" });
  assert.equal(retryRes.status, 200);

  const done = await waitForStatus(job.id, ["done"]);
  assert.equal(done.attempts, 4);

  const dlqAfter = await (await fetch(`${API}/dlq`)).json();
  assert.ok(!dlqAfter.some((d) => d.id === job.id), "job should be gone from the dead-letter queue");
});

test("the same idempotency key never creates two jobs", async () => {
  const key = `test-${Date.now()}`;
  const first = await createJob({ type: "send_email" }, { "Idempotency-Key": key });
  const second = await createJob({ type: "send_email" }, { "Idempotency-Key": key });

  assert.equal(first.status, 201);
  assert.equal(second.status, 200);
  assert.equal(second.job.id, first.job.id);
  assert.equal(second.job.duplicate, true);

  const done = await waitForStatus(first.job.id, ["done", "dead"]);
  assert.equal(done.attempts, 1, "job should only run once");
});

test("bad requests are rejected", async () => {
  const noType = await createJob({});
  assert.equal(noType.status, 400);

  const badId = await fetch(`${API}/jobs/abc`);
  assert.equal(badId.status, 400);

  const missing = await fetch(`${API}/jobs/99999999`);
  assert.equal(missing.status, 404);
});
