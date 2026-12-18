const { Worker, Queue } = require("bullmq");
const { Pool } = require("pg");

// Give each worker a name so you can see who ran which job
const WORKER_NAME = process.env.WORKER_NAME || `worker-${process.pid}`;

const db = new Pool({
  host: process.env.PGHOST || "localhost",
  port: 5432,
  user: "pulse",
  password: "pulse",
  database: "pulsequeue",
});

const connection = {
  host: process.env.REDIS_HOST || "localhost",
  port: 6379,
};
const deadQueue = new Queue("dead-letter", { connection });

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// This runs once for every try of every job
async function processJob(job) {
  const { id } = job.data;

  // 1. Claim the job, but only if it isn't already done.
  //    This makes the worker safe to run twice on the same job (idempotent).
  const { rows } = await db.query(
    `UPDATE jobs
     SET status = 'processing', worker = $2, attempts = attempts + 1, updated_at = now()
     WHERE id = $1 AND status <> 'done'
     RETURNING attempts, payload`,
    [id, WORKER_NAME]
  );
  if (rows.length === 0) {
    console.log(`[${WORKER_NAME}] job ${id} is already done, skipping`);
    return { skipped: true };
  }
  const { attempts, payload } = rows[0];
  console.log(`[${WORKER_NAME}] started job ${id} (${job.name}), attempt ${attempts}`);

  // 2. Pretend to do real work (send email, resize image, etc.)
  await sleep(2000);

  // For testing: fail the first N attempts if payload.failTimes is set
  const failTimes = (payload && payload.failTimes) || 0;
  if (attempts <= failTimes) {
    throw new Error(`Simulated failure on attempt ${attempts}`);
  }

  // 3. Mark it as done
  const result = { message: `${job.name} finished by ${WORKER_NAME}` };
  await db.query(
    `UPDATE jobs SET status = 'done', result = $2, error = NULL, updated_at = now()
     WHERE id = $1`,
    [id, JSON.stringify(result)]
  );

  console.log(`[${WORKER_NAME}] finished job ${id}`);
  return result;
}

const worker = new Worker("jobs", processJob, { connection });

// When a try fails: "retrying" if tries are left, otherwise send it to the dead-letter queue
worker.on("failed", async (job, err) => {
  if (!job) return;
  const { id } = job.data;
  const outOfTries = job.attemptsMade >= (job.opts.attempts || 1);

  try {
    if (outOfTries) {
      await deadQueue.add(
        "dead",
        { id, type: job.name, error: err.message, failedAt: new Date().toISOString() },
        { jobId: `dead-${id}` }
      );
      await db.query(
        "UPDATE jobs SET status = 'dead', error = $2, updated_at = now() WHERE id = $1",
        [id, err.message]
      );
      console.log(`[${WORKER_NAME}] job ${id} moved to dead-letter queue: ${err.message}`);
    } else {
      await db.query(
        "UPDATE jobs SET status = 'retrying', error = $2, updated_at = now() WHERE id = $1",
        [id, err.message]
      );
      console.log(`[${WORKER_NAME}] job ${id} will retry: ${err.message}`);
    }
  } catch (e) {
    console.error(`[${WORKER_NAME}] could not record failure for job ${id}:`, e.message);
  }
});

console.log(`${WORKER_NAME} is waiting for jobs...`);

// Shut down cleanly on Ctrl+C
process.on("SIGINT", async () => {
  await worker.close();
  await deadQueue.close();
  await db.end();
  process.exit(0);
});
