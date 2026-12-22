import { useEffect, useState } from "react";
import { io } from "socket.io-client";
import "./App.css";

// Where the API lives (set at build time in Docker, localhost by default)
const API = import.meta.env.VITE_API_URL || "http://localhost:3000";

// One column per job status, left to right in the order a job moves
const LANES = [
  { status: "queued", label: "Waiting" },
  { status: "processing", label: "Running" },
  { status: "retrying", label: "Retrying" },
  { status: "done", label: "Done" },
  { status: "dead", label: "Dead letter" },
];

const JOB_TYPES = ["send_email", "resize_image", "scrape_price"];

const FAIL_OPTIONS = [
  { value: 0, label: "Always succeeds" },
  { value: 1, label: "Fails once, then succeeds" },
  { value: 2, label: "Fails twice, then succeeds" },
  { value: 3, label: "Fails 3 times (goes to dead letter)" },
];

// Old jobs from before the dead-letter queue have status "failed"
const laneOf = (job) => (job.status === "failed" ? "dead" : job.status);

export default function App() {
  const [jobs, setJobs] = useState({}); // { [id]: job }
  const [connected, setConnected] = useState(false);
  const [error, setError] = useState("");
  const [type, setType] = useState(JOB_TYPES[0]);
  const [failTimes, setFailTimes] = useState(0);
  const [count, setCount] = useState(5);

  // Save a job, ignoring updates that arrive out of order
  function upsert(job) {
    setJobs((prev) => {
      const old = prev[job.id];
      if (old && new Date(old.updated_at) > new Date(job.updated_at)) return prev;
      return { ...prev, [job.id]: job };
    });
  }

  async function loadJobs() {
    try {
      const res = await fetch(`${API}/jobs`);
      const list = await res.json();
      list.forEach(upsert);
      setError("");
    } catch {
      setError("Can't reach the API at localhost:3000. Is it running?");
    }
  }

  useEffect(() => {
    loadJobs();
    const socket = io(API, { transports: ["websocket"] });
    socket.on("connect", () => {
      setConnected(true);
      loadJobs(); // catch up on anything missed while disconnected
    });
    socket.on("disconnect", () => setConnected(false));
    socket.on("job:update", upsert);
    return () => socket.disconnect();
  }, []);

  async function addJobs(e) {
    e.preventDefault();
    const payload = failTimes > 0 ? { failTimes } : {};
    try {
      await Promise.all(
        Array.from({ length: count }, () =>
          fetch(`${API}/jobs`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ type, payload }),
          })
        )
      );
      setError("");
    } catch {
      setError("Couldn't add jobs. Check that the API is running.");
    }
  }

  async function retry(id) {
    const res = await fetch(`${API}/jobs/${id}/retry`, { method: "POST" });
    if (!res.ok) setError(`Couldn't retry job ${id}.`);
  }

  const all = Object.values(jobs).sort((a, b) => b.id - a.id);

  return (
    <div className="page">
      <header className="top">
        <h1>PulseQueue</h1>
        <span className={`live ${connected ? "on" : "off"}`} role="status">
          <span className="beat" aria-hidden="true" />
          {connected ? "Live" : "Reconnecting…"}
        </span>
      </header>

      <form className="controls" onSubmit={addJobs}>
        <label>
          Job type
          <select value={type} onChange={(e) => setType(e.target.value)}>
            {JOB_TYPES.map((t) => (
              <option key={t}>{t}</option>
            ))}
          </select>
        </label>
        <label>
          Behavior
          <select value={failTimes} onChange={(e) => setFailTimes(Number(e.target.value))}>
            {FAIL_OPTIONS.map((o) => (
              <option key={o.value} value={o.value}>
                {o.label}
              </option>
            ))}
          </select>
        </label>
        <label>
          How many
          <input
            type="number"
            min="1"
            max="50"
            value={count}
            onChange={(e) => setCount(Math.max(1, Math.min(50, Number(e.target.value) || 1)))}
          />
        </label>
        <button type="submit">Add jobs</button>
      </form>

      {error && <p className="error">{error}</p>}

      <main className="lanes">
        {LANES.map((lane) => {
          const laneJobs = all.filter((j) => laneOf(j) === lane.status);
          return (
            <section key={lane.status} className={`lane s-${lane.status}`}>
              <h2>
                {lane.label} <span className="count">{laneJobs.length}</span>
              </h2>
              {laneJobs.length === 0 && <p className="empty">Nothing here</p>}
              <ul>
                {laneJobs.map((job) => (
                  <li key={job.id} className="job">
                    <div className="job-head">
                      <strong>#{job.id}</strong>
                      <span>{job.type}</span>
                    </div>
                    <div className="job-meta">
                      {job.worker ? job.worker : "no worker yet"}, attempt {job.attempts}
                    </div>
                    {job.error && lane.status !== "done" && (
                      <div className="job-error">{job.error}</div>
                    )}
                    {lane.status === "dead" && (
                      <button className="retry" onClick={() => retry(job.id)}>
                        Retry job
                      </button>
                    )}
                  </li>
                ))}
              </ul>
            </section>
          );
        })}
      </main>
    </div>
  );
}
