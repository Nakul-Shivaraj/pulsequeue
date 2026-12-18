const { Worker } = require("bullmq");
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

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// Add a "worker" column so we can record which worker ran each job
async function setup() {
  await db.query("ALTER TABLE jobs ADD COLUMN IF NOT EXISTS worker TEXT");
}

// This runs once for every job the worker picks up
async function processJob(job) {
  const { id } = job.data;
  console.log(`[${WORKER_NAME}] started job ${id} (${job.name})`);

  // 1. Mark it as processing
  await db.query(
    `UPDATE jobs
     SET status = 'processing', worker = $2, attempts = attempts + 1, updated_at = now()
     WHERE id = $1`,
    [id, WORKER_NAME]
  );

  // 2. Pretend to do real work (send email, resize image, etc.)
  await sleep(2000);

  // For testing: fail the first N tries if payload.failTimes is set
  const failTimes = job.data.payload?.failTimes || 0;
  if (job.attemptsMade < failTimes) {
    throw new Error(`Simulated failure on try ${job.attemptsMade + 1}`);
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

setup()
  .then(() => {
    const worker = new Worker("jobs", processJob, { connection });

    // If a try fails: mark "retrying" if tries are left, otherwise "failed"
    worker.on("failed", async (job, err) => {
      if (!job) return;
      const outOfTries = job.attemptsMade >= (job.opts.attempts || 1);
      const status = outOfTries ? "failed" : "retrying";
      console.log(`[${WORKER_NAME}] job ${job.data.id} ${status}: ${err.message}`);
      await db.query(
        "UPDATE jobs SET status = $3, error = $2, updated_at = now() WHERE id = $1",
        [job.data.id, err.message, status]
      );
    });

    console.log(`${WORKER_NAME} is waiting for jobs...`);

    // Shut down cleanly on Ctrl+C
    process.on("SIGINT", async () => {
      await worker.close();
      await db.end();
      process.exit(0);
    });
  })
  .catch((err) => {
    console.error("Worker startup failed (is the API's jobs table created yet?):", err.message);
    process.exit(1);
  });
