const { Worker, Queue } = require("bullmq");
const { Pool } = require("pg");
const IORedis = require("ioredis");
const http = require("http");
const client = require("prom-client");

const os = require("os");

// Give each worker a name so you can see who ran which job.
// In Docker/Kubernetes the hostname is the container/pod name, so each copy gets a unique name.
const WORKER_NAME = process.env.WORKER_NAME || os.hostname();

const db = new Pool({
  host: process.env.PGHOST || "localhost",
  port: 5432,
  user: process.env.PGUSER || "pulse",
  password: process.env.PGPASSWORD || "pulse",
  database: process.env.PGDATABASE || "pulsequeue",
});

const connection = {
  host: process.env.REDIS_HOST || "localhost",
  port: 6379,
};
const deadQueue = new Queue("dead-letter", { connection });

// Every status change gets published to Redis so the dashboard updates live
const pub = new IORedis(connection);
function publish(job) {
  pub.publish("job-updates", JSON.stringify(job)).catch((err) =>
    console.error(`[${WORKER_NAME}] could not publish update:`, err.message)
  );
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// How long the fake work takes, and how many jobs one worker runs at the same time
const JOB_DURATION_MS = Number(process.env.JOB_DURATION_MS || 2000);
const CONCURRENCY = Number(process.env.WORKER_CONCURRENCY || 1);

// ---------- Metrics (Prometheus reads these from :9100/metrics) ----------
client.collectDefaultMetrics();
client.register.setDefaultLabels({ worker: WORKER_NAME });

const jobsProcessed = new client.Counter({
  name: "pulsequeue_jobs_processed_total",
  help: "Job attempts handled by this worker, by outcome (done, retrying, dead, skipped)",
  labelNames: ["type", "outcome"],
});

const jobsStalled = new client.Counter({
  name: "pulsequeue_jobs_stalled_total",
  help: "Jobs whose worker died mid-job and were put back in the queue",
});

const jobDuration = new client.Histogram({
  name: "pulsequeue_job_duration_seconds",
  help: "How long successful jobs took",
  labelNames: ["type"],
  buckets: [0.5, 1, 2, 3, 5, 10, 30],
});

const METRICS_PORT = Number(process.env.METRICS_PORT || 9100);
const metricsServer = http.createServer(async (req, res) => {
  if (req.url === "/metrics") {
    res.setHeader("Content-Type", client.register.contentType);
    res.end(await client.register.metrics());
  } else {
    res.statusCode = 404;
    res.end();
  }
});
metricsServer.listen(METRICS_PORT, () =>
  console.log(`[${WORKER_NAME}] metrics on :${METRICS_PORT}/metrics`)
);

// This runs once for every try of every job
async function processJob(job) {
  const { id } = job.data;

  // 1. Claim the job, but only if it isn't already done.
  //    This makes the worker safe to run twice on the same job (idempotent).
  const { rows } = await db.query(
    `UPDATE jobs
     SET status = 'processing', worker = $2, attempts = attempts + 1, updated_at = now()
     WHERE id = $1 AND status <> 'done'
     RETURNING *`,
    [id, WORKER_NAME]
  );
  if (rows.length === 0) {
    jobsProcessed.inc({ type: job.name, outcome: "skipped" });
    console.log(`[${WORKER_NAME}] job ${id} is already done, skipping`);
    return { skipped: true };
  }
  const { attempts, payload } = rows[0];
  publish(rows[0]);
  console.log(`[${WORKER_NAME}] started job ${id} (${job.name}), attempt ${attempts}`);
  const stopTimer = jobDuration.startTimer({ type: job.name });

  // 2. Pretend to do real work (send email, resize image, etc.)
  //    payload.durationMs lets a single job run longer (used by the crash test)
  const duration = Math.min(Number(payload && payload.durationMs) || JOB_DURATION_MS, 60000);
  await sleep(duration);

  // For testing: fail the first N attempts if payload.failTimes is set
  const failTimes = (payload && payload.failTimes) || 0;
  if (attempts <= failTimes) {
    throw new Error(`Simulated failure on attempt ${attempts}`);
  }

  // 3. Mark it as done
  const result = { message: `${job.name} finished by ${WORKER_NAME}` };
  const done = await db.query(
    `UPDATE jobs SET status = 'done', result = $2, error = NULL, updated_at = now()
     WHERE id = $1 RETURNING *`,
    [id, JSON.stringify(result)]
  );
  publish(done.rows[0]);
  stopTimer();
  jobsProcessed.inc({ type: job.name, outcome: "done" });

  console.log(`[${WORKER_NAME}] finished job ${id}`);
  return result;
}

// Crash safety: a worker holds a "lock" on each job and keeps renewing it.
// If the worker dies, the lock expires (15s) and another worker's check (every 10s)
// puts the job back in the queue. Our "status <> 'done'" check makes the re-run safe.
const worker = new Worker("jobs", processJob, {
  connection,
  concurrency: CONCURRENCY,
  lockDuration: 15000,
  stalledInterval: 10000,
});

worker.on("stalled", (jobId) => {
  jobsStalled.inc();
  console.log(`[${WORKER_NAME}] job ${jobId} was stalled (its worker died), putting it back in the queue`);
});

// When a try fails: "retrying" if tries are left, otherwise send it to the dead-letter queue
worker.on("failed", async (job, err) => {
  if (!job) return;
  const { id } = job.data;
  const outOfTries = job.attemptsMade >= (job.opts.attempts || 1);
  jobsProcessed.inc({ type: job.name, outcome: outOfTries ? "dead" : "retrying" });

  try {
    if (outOfTries) {
      await deadQueue.add(
        "dead",
        { id, type: job.name, error: err.message, failedAt: new Date().toISOString() },
        { jobId: `dead-${id}` }
      );
      const dead = await db.query(
        "UPDATE jobs SET status = 'dead', error = $2, updated_at = now() WHERE id = $1 RETURNING *",
        [id, err.message]
      );
      publish(dead.rows[0]);
      console.log(`[${WORKER_NAME}] job ${id} moved to dead-letter queue: ${err.message}`);
    } else {
      const retrying = await db.query(
        "UPDATE jobs SET status = 'retrying', error = $2, updated_at = now() WHERE id = $1 RETURNING *",
        [id, err.message]
      );
      publish(retrying.rows[0]);
      console.log(`[${WORKER_NAME}] job ${id} will retry: ${err.message}`);
    }
  } catch (e) {
    console.error(`[${WORKER_NAME}] could not record failure for job ${id}:`, e.message);
  }
});

console.log(
  `${WORKER_NAME} is waiting for jobs (concurrency ${CONCURRENCY}, job time ${JOB_DURATION_MS}ms)...`
);

// Shut down cleanly: Ctrl+C (SIGINT) locally, SIGTERM from Docker/Kubernetes.
// worker.close() lets the current job finish before exiting.
async function shutdown(signal) {
  console.log(`[${WORKER_NAME}] got ${signal}, finishing current job and shutting down...`);
  await worker.close();
  metricsServer.close();
  await deadQueue.close();
  pub.disconnect();
  await db.end();
  process.exit(0);
}
process.on("SIGINT", () => shutdown("SIGINT"));
process.on("SIGTERM", () => shutdown("SIGTERM"));
