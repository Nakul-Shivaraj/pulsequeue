const http = require("http");
const express = require("express");
const cors = require("cors");
const { Pool } = require("pg");
const { Queue } = require("bullmq");
const IORedis = require("ioredis");
const { Server } = require("socket.io");
const client = require("prom-client");

const app = express();
app.use(cors()); // lets the dashboard (a different port) call the API
app.use(express.json());

// One HTTP server shared by Express and Socket.io (WebSockets)
const server = http.createServer(app);
const io = new Server(server, { cors: { origin: "*" } });

// Postgres: where we save every job and its status
const db = new Pool({
  host: process.env.PGHOST || "localhost",
  port: 5432,
  user: process.env.PGUSER || "pulse",
  password: process.env.PGPASSWORD || "pulse",
  database: process.env.PGDATABASE || "pulsequeue",
});

// Redis queues: one for normal jobs, one for jobs that ran out of tries
const connection = {
  host: process.env.REDIS_HOST || "localhost",
  port: 6379,
};
const jobQueue = new Queue("jobs", { connection });
const deadQueue = new Queue("dead-letter", { connection });

// ---------- Metrics (Prometheus reads these from GET /metrics) ----------
client.collectDefaultMetrics(); // CPU, memory, event loop lag, etc.

const jobsCreated = new client.Counter({
  name: "pulsequeue_jobs_created_total",
  help: "Jobs submitted through the API",
  labelNames: ["type"],
});

// Queue sizes are read from Redis each time Prometheus asks
new client.Gauge({
  name: "pulsequeue_queue_jobs",
  help: "Jobs in the Redis queue, by state",
  labelNames: ["state"],
  async collect() {
    const [waiting, active, delayed] = await Promise.all([
      jobQueue.getWaitingCount(),
      jobQueue.getActiveCount(),
      jobQueue.getDelayedCount(), // waiting out a retry backoff
    ]);
    this.set({ state: "waiting" }, waiting);
    this.set({ state: "active" }, active);
    this.set({ state: "delayed" }, delayed);
  },
});

new client.Gauge({
  name: "pulsequeue_dead_letter_jobs",
  help: "Jobs sitting in the dead-letter queue",
  async collect() {
    this.set(await deadQueue.getWaitingCount());
  },
});

new client.Gauge({
  name: "pulsequeue_dashboard_connections",
  help: "Open dashboard WebSocket connections",
  collect() {
    this.set(io.engine.clientsCount);
  },
});

// Retry settings: 3 tries total, waiting 1s then 2s between tries
const RETRY_OPTIONS = { attempts: 3, backoff: { type: "exponential", delay: 1000 } };

// Live updates: workers publish every status change to Redis,
// the API listens and pushes it to every open dashboard over WebSockets
const sub = new IORedis(connection);
sub.subscribe("job-updates");
sub.on("message", (_channel, message) => {
  try {
    io.emit("job:update", JSON.parse(message));
  } catch (err) {
    console.error("Bad job update message:", err.message);
  }
});

io.on("connection", (socket) => {
  console.log(`Dashboard connected (${socket.id})`);
  socket.on("disconnect", () => console.log(`Dashboard disconnected (${socket.id})`));
});

// Create the table and columns if they don't exist yet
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
  await db.query("ALTER TABLE jobs ADD COLUMN IF NOT EXISTS worker TEXT");
  await db.query("ALTER TABLE jobs ADD COLUMN IF NOT EXISTS idempotency_key TEXT");
  // Unique key = the same request can never create two jobs
  await db.query(
    "CREATE UNIQUE INDEX IF NOT EXISTS jobs_idempotency_key_idx ON jobs (idempotency_key)"
  );
}

// Put a job on the Redis queue (BullMQ doesn't allow plain number ids)
function enqueue(job, idSuffix = "") {
  return jobQueue.add(
    job.type,
    { id: job.id, payload: job.payload },
    { jobId: `job-${job.id}${idSuffix}`, ...RETRY_OPTIONS }
  );
}

function parseId(req, res) {
  const id = Number(req.params.id);
  if (!Number.isInteger(id)) {
    res.status(400).json({ error: "id must be a number" });
    return null;
  }
  return id;
}

// Prometheus scrapes this every few seconds
app.get("/metrics", async (req, res) => {
  try {
    res.set("Content-Type", client.register.contentType);
    res.end(await client.register.metrics());
  } catch (err) {
    res.status(500).end(err.message);
  }
});

// Health check: Kubernetes calls this to know if the API is ready for traffic
app.get("/health", async (req, res) => {
  try {
    await db.query("SELECT 1");
    res.json({ ok: true });
  } catch {
    res.status(503).json({ ok: false });
  }
});

// Submit a new job
// Optional header "Idempotency-Key": sending the same key twice returns the first job
app.post("/jobs", async (req, res) => {
  const { type, payload = {} } = req.body || {};
  if (!type) return res.status(400).json({ error: "type is required" });
  const key = req.get("Idempotency-Key") || null;

  try {
    // If this key was used before, the insert does nothing
    const { rows } = await db.query(
      `INSERT INTO jobs (type, payload, idempotency_key) VALUES ($1, $2, $3)
       ON CONFLICT (idempotency_key) DO NOTHING
       RETURNING *`,
      [type, JSON.stringify(payload), key]
    );

    if (rows.length === 0) {
      // Duplicate request: return the original job, don't queue it again
      const existing = await db.query("SELECT * FROM jobs WHERE idempotency_key = $1", [key]);
      return res.status(200).json({ ...existing.rows[0], duplicate: true });
    }

    const job = rows[0];
    await enqueue(job);
    jobsCreated.inc({ type });
    io.emit("job:update", job); // show it on the dashboard right away
    res.status(201).json(job);
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: "could not create job" });
  }
});

// List the latest 50 jobs (the dashboard will use this)
app.get("/jobs", async (req, res) => {
  try {
    const { rows } = await db.query("SELECT * FROM jobs ORDER BY id DESC LIMIT 50");
    res.json(rows);
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: "could not list jobs" });
  }
});

// Check one job's status
app.get("/jobs/:id", async (req, res) => {
  const id = parseId(req, res);
  if (id === null) return;

  try {
    const { rows } = await db.query("SELECT * FROM jobs WHERE id = $1", [id]);
    if (rows.length === 0) return res.status(404).json({ error: "job not found" });
    res.json(rows[0]);
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: "could not fetch job" });
  }
});

// Totals by status plus what's in the Redis queue (used by the load test)
app.get("/stats", async (req, res) => {
  try {
    const { rows } = await db.query("SELECT status, count(*)::int AS n FROM jobs GROUP BY status");
    const byStatus = Object.fromEntries(rows.map((r) => [r.status, r.n]));
    const [waiting, active, delayed] = await Promise.all([
      jobQueue.getWaitingCount(),
      jobQueue.getActiveCount(),
      jobQueue.getDelayedCount(),
    ]);
    res.json({ byStatus, queue: { waiting, active, delayed } });
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: "could not read stats" });
  }
});

// See everything in the dead-letter queue
app.get("/dlq", async (req, res) => {
  try {
    const deadJobs = await deadQueue.getWaiting(0, 99);
    res.json(deadJobs.map((j) => j.data));
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: "could not read dead-letter queue" });
  }
});

// Retry a dead job by hand: take it out of the dead-letter queue and queue it again
app.post("/jobs/:id/retry", async (req, res) => {
  const id = parseId(req, res);
  if (id === null) return;

  try {
    const { rows } = await db.query(
      `UPDATE jobs SET status = 'queued', error = NULL, updated_at = now()
       WHERE id = $1 AND status IN ('dead', 'failed')
       RETURNING *`,
      [id]
    );
    if (rows.length === 0) {
      return res.status(409).json({ error: "only dead or failed jobs can be retried" });
    }

    const deadJob = await deadQueue.getJob(`dead-${id}`);
    if (deadJob) await deadJob.remove();

    // New BullMQ id, because the old one is still stored as failed
    await enqueue(rows[0], `-retry-${Date.now()}`);
    io.emit("job:update", rows[0]);
    res.json(rows[0]);
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: "could not retry job" });
  }
});

const PORT = process.env.PORT || 3000;
setup()
  .then(() => server.listen(PORT, () => console.log(`API running on http://localhost:${PORT}`)))
  .catch((err) => {
    console.error("Startup failed:", err);
    process.exit(1);
  });
