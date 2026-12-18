const express = require("express");
const { Pool } = require("pg");
const { Queue } = require("bullmq");

const app = express();
app.use(express.json());

// Postgres: where we save every job and its status
const db = new Pool({
  host: process.env.PGHOST || "localhost",
  port: 5432,
  user: "pulse",
  password: "pulse",
  database: "pulsequeue",
});

// Redis: the queue workers will read from
const connection = {
  host: process.env.REDIS_HOST || "localhost",
  port: 6379,
};
const jobQueue = new Queue("jobs", { connection });

// Create the jobs table if it doesn't exist yet
async function setup() {
  await db.query(`
    CREATE TABLE IF NOT EXISTS jobs (
      id SERIAL PRIMARY KEY,
      type TEXT NOT NULL,
      payload JSONB NOT NULL DEFAULT '{}',
      status TEXT NOT NULL DEFAULT 'queued',
      attempts INT NOT NULL DEFAULT 0,
      result JSONB,
      error TEXT,
      created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
      updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
    )
  `);
}

// Submit a new job
app.post("/jobs", async (req, res) => {
  const { type, payload = {} } = req.body || {};
  if (!type) return res.status(400).json({ error: "type is required" });

  try {
    // 1. Save it in Postgres
    const { rows } = await db.query(
      "INSERT INTO jobs (type, payload) VALUES ($1, $2) RETURNING *",
      [type, JSON.stringify(payload)]
    );
    const job = rows[0];

    // 2. Put it on the Redis queue (BullMQ doesn't allow plain number ids)
    // Retry settings: 3 tries total, waiting 1s then 2s between tries
    await jobQueue.add(type, { id: job.id, payload }, {
      jobId: `job-${job.id}`,
      attempts: 3,
      backoff: { type: "exponential", delay: 1000 },
    });

    res.status(201).json(job);
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: "could not create job" });
  }
});

// Check a job's status
app.get("/jobs/:id", async (req, res) => {
  const id = Number(req.params.id);
  if (!Number.isInteger(id)) return res.status(400).json({ error: "id must be a number" });

  try {
    const { rows } = await db.query("SELECT * FROM jobs WHERE id = $1", [id]);
    if (rows.length === 0) return res.status(404).json({ error: "job not found" });
    res.json(rows[0]);
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: "could not fetch job" });
  }
});

const PORT = process.env.PORT || 3000;
setup()
  .then(() => app.listen(PORT, () => console.log(`API running on http://localhost:${PORT}`)))
  .catch((err) => {
    console.error("Startup failed:", err);
    process.exit(1);
  });
