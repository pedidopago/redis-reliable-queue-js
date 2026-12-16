const assert = require("node:assert/strict");
const { execFileSync, fork } = require("node:child_process");
const { createServer } = require("node:net");
const { setTimeout: sleep } = require("node:timers/promises");
const { createClient } = require("redis");

const container = `rrq-stress-${process.pid}`;
const current = require.resolve("../../dist");
const docker = (...args) => execFileSync("docker", args, {
  encoding: "utf8", timeout: 60_000, stdio: ["ignore", "pipe", "inherit"],
}).trim();
const requested = new Set(process.argv.slice(2));
const results = [];
let control;
let url;

async function waitFor(predicate, message, timeout = 90_000) {
  const start = Date.now();
  do {
    if (await predicate()) return;
    await sleep(25);
  } while (Date.now() - start < timeout);
  throw new Error(message);
}

async function load(name, total, large = false) {
  const payload = "x".repeat(10 * 1024);
  for (let offset = 0; offset < total; offset += 200) {
    const batch = Array.from({ length: Math.min(200, total - offset) }, (_, i) => {
      const id = offset + i;
      return JSON.stringify(large ? { id, payload } : {
        id, mutex: id % 5 === 4 ? undefined : String(Math.floor(id / 5) % 200),
      });
    });
    await control.lPush(name, batch);
  }
}

function startPod(pods, config, module = current) {
  const child = fork(require.resolve("./pod.cjs"), [], {
    env: {
      ...process.env,
      STRESS_REDIS_URL: url,
      QUEUE_MODULE: module,
      SCENARIO: JSON.stringify({ workers: 4, lease: 1200, ...config }),
    },
    stdio: ["ignore", "ignore", "inherit", "ipc"],
  });
  const pod = { child, events: [] };
  pod.exited = new Promise((resolve) => {
    child.once("exit", (code, signal) => {
      pod.exit = { code, signal };
      resolve(pod.exit);
    });
    child.once("error", (error) => {
      pod.exit = { error: error.message };
      resolve(pod.exit);
    });
  });
  child.on("message", (event) => pod.events.push({ ...event, pod: child.pid }));
  pods.push(pod);
  return pod;
}

async function stopPods(pods) {
  for (const pod of pods) if (pod.child.connected && !pod.exit) pod.child.send("stop");
  const timer = setTimeout(() => {
    for (const pod of pods) if (!pod.exit) pod.child.kill("SIGKILL");
  }, 7000);
  try {
    await Promise.all(pods.map((pod) => pod.exited));
  } finally {
    clearTimeout(timer);
  }
}

const events = (pods, type) => pods.flatMap((pod) => pod.events.filter((e) => e.event === type));
const ids = (events) => new Set(events.map(({ id }) => id));

async function drain(name, pods, count) {
  await waitFor(async () => {
    const fatal = events(pods, "fatal")[0];
    if (fatal) throw new Error(fatal.error);
    return ids(events(pods, "finish")).size >= count &&
      (await control.lLen(name)) === 0 &&
      (await control.lLen(name + "-ack")) === 0;
  }, `${name}: incomplete drain`);
}

function summarize(pods, count) {
  const started = events(pods, "start");
  const completed = events(pods, "finish");
  const reports = pods.map((pod) => pod.events.filter(({ event }) => event === "metrics" || event === "stopped"));
  return {
    messages: count,
    started: started.length,
    completed: ids(completed).size,
    losses: count - ids(completed).size,
    duplicates: started.length - ids(started).size,
    duplicateCompletions: completed.length - ids(completed).size,
    pods: reports.map((samples) => ({
      peakJobs: Math.max(0, ...samples.map((sample) => sample.peakJobs)),
      peakRssMiB: Math.round(Math.max(0, ...samples.map((sample) => sample.peakRss)) / 1024 ** 2),
      restarts: Math.max(0, ...samples.map((sample) => sample.queue?.restarts ?? 0)),
    })),
  };
}

function inversions(pods, type) {
  const prior = new Map();
  let count = 0;
  for (const message of events(pods, type).sort((a, b) => a.time - b.time)) {
    if (message.mutex === undefined) continue;
    if (message.id < (prior.get(message.mutex) ?? -1)) count++;
    prior.set(message.mutex, message.id);
  }
  return count;
}

async function scenario(name, count, run) {
  if (requested.size && !requested.has(name)) return;
  const start = Date.now();
  const pods = [];
  const details = {};
  let failure;
  try {
    await run(pods, details);
  } catch (error) {
    failure = error.message;
    process.exitCode = 1;
  } finally {
    await stopPods(pods);
    const stats = summarize(pods, count);
    const result = { scenario: name, ...stats, ...details, seconds: (Date.now() - start) / 1000, failure };
    results.push(result);
    console.log(JSON.stringify(result));
  }
}

async function main() {
  // Docker may pick a new port on restart when using an ephemeral publication.
  const probe = createServer();
  await new Promise((resolve, reject) => probe.once("error", reject).listen(0, "127.0.0.1", resolve));
  const { port } = probe.address();
  await new Promise((resolve) => probe.close(resolve));
  docker("run", "-d", "--name", container, "-p", `127.0.0.1:${port}:6379`, "redis:7",
    "redis-server", "--appendonly", "yes", "--appendfsync", "always", "--maxmemory", "3gb");
  try {
    url = `redis://127.0.0.1:${port}`;
    const connectControl = async () => {
      control = createClient({ url });
      control.on("error", () => {});
      await control.connect();
    };
    await connectControl();

    await scenario("B1", 20_000, async (pods, details) => {
      await load("B1", 20_000);
      for (let i = 0; i < 3; i++) startPod(pods, { name: "B1", mutex: true });
      await drain("B1", pods, 20_000);
      const stats = summarize(pods, 20_000);
      details.startInversions = inversions(pods, "start");
      details.finishInversions = inversions(pods, "finish");
      const violations = [
        stats.losses && "lost messages",
        stats.duplicates && "duplicated messages",
        (details.startInversions || details.finishInversions) && "cross-pod mutex ordering",
        stats.pods.some((pod) => pod.peakJobs > 4 * (1 + 1)) && "worker memory bound",
      ].filter(Boolean);
      assert.deepEqual(violations, []);
    });

    await scenario("B2", 6000, async (pods, details) => {
      const outages = [];
      details.outages = outages;
      await load("B2", 6000);
      for (let i = 0; i < 3; i++) startPod(pods, { name: "B2", mutex: true });
      await waitFor(() => events(pods, "finish").length >= 100, "pods did not start processing");
      for (const kind of ["kill", "restart", "kill", "restart", "kill"]) {
        const start = Date.now();
        if (kind === "restart") {
          await control.disconnect();
          docker("restart", "--time", "2", container);
          await connectControl();
        }
        const clientsKilled = kind === "kill"
          ? await control.sendCommand(["CLIENT", "KILL", "TYPE", "normal", "SKIPME", "yes"])
          : undefined;
        if (kind === "kill") assert.equal(clientsKilled, 3);
        outages.push({ kind, start, end: Date.now(), clientsKilled });
        await sleep(1800);
      }
      await drain("B2", pods, 6000);
      const stats = summarize(pods, 6000);
      assert.equal(stats.losses, 0);
      assert.ok(stats.pods.every((pod) => pod.restarts > 0), "each listener should restart");
      assert.ok(pods.every((pod) => pod.events.filter((e) => e.event === "metrics").at(-1)?.queue.listenerAlive));
      const firstStarts = new Map();
      const replayed = [];
      for (const e of events(pods, "start").sort((a, b) => a.time - b.time)) {
        const first = firstStarts.get(e.id);
        if (!first) firstStarts.set(e.id, e);
        else replayed.push({ id: e.id, first: first.pod, retry: e.pod, gapMs: e.epoch - first.epoch,
          explained: outages.some(({ start, end }) => first.epoch <= end && first.epoch + 1200 >= start) });
      }
      details.replayed = replayed;
      assert.ok(replayed.every(({ explained }) => explained), "unexpected replay outside Redis disruptions");
    });

    await scenario("B3", 1200, async (pods, details) => {
      const config = { name: "B3", trace: true, delay: 100, lease: 850, jobTimeout: 0 };
      await load("B3", 1200);
      const dead = startPod(pods, config);
      startPod(pods, config);
      startPod(pods, config);
      await waitFor(() => events([dead], "start").length >= 24, "pod to be killed did not start work");
      dead.child.kill("SIGKILL");
      assert.equal((await dead.exited).signal, "SIGKILL");
      const starts = ids(events([dead], "start"));
      const finishes = ids(events([dead], "finish"));
      const interrupted = [...starts].filter((id) => !finishes.has(id));
      const reserved = new Map((await control.lRange("B3-ack", 0, -1)).map((raw) => {
        const separator = raw.indexOf("|");
        return [JSON.parse(raw.slice(separator + 1)).id, Number(raw.slice(0, separator))];
      }));
      startPod(pods, config);
      await drain("B3", pods, 1200);
      assert.ok(interrupted.length > 0);
      details.interrupted = interrupted.map((id) => ({
        id, deadline: reserved.get(id), retry: events(pods.slice(1), "start").find((e) => e.id === id)?.epoch,
      }));
      assert.ok(details.interrupted.every(({ deadline, retry }) => retry > deadline), "retry preceded ACK deadline");
      const live = events(pods.slice(1), "start");
      assert.equal(live.length, ids(live).size, "a live pod's job was duplicated");
      assert.equal(summarize(pods, 1200).losses, 0);
    });

    await scenario("B4", 1, async (pods) => {
      await load("B4", 1);
      const config = { name: "B4", workers: 1, lease: 300, jobTimeout: 0, delay: 900 };
      startPod(pods, config);
      await waitFor(() => events(pods, "start").length > 0, "first pod never started");
      startPod(pods, config);
      await drain("B4", pods, 1);
      assert.equal(events(pods, "start").length, 1);
      assert.equal(events(pods, "jobError").length, 0);
    });

    await scenario("B5", 2000, async (pods, details) => {
      const legacy = process.env.STRESS_LEGACY_MODULE;
      assert.ok(legacy, "set STRESS_LEGACY_MODULE to the installed registry package 2.4.1-beta");
      const version = require(require.resolve(legacy + "/package.json")).version;
      assert.equal(version, "2.4.1-beta");
      details.legacyVersion = version;
      await load("B5", 2000);
      startPod(pods, { name: "B5", legacy: true }, require.resolve(legacy));
      startPod(pods, { name: "B5" });
      await drain("B5", pods, 2000);
      assert.ok(pods.every((pod) => events([pod], "finish").length > 0), "both versions must process messages");
    });

    await scenario("B6", 2, async (pods, details) => {
      await load("B6", 2);
      startPod(pods, { name: "B6", workers: 1, lease: 300, stuck: true });
      await drain("B6", pods, 1);
      details.timeouts = events(pods, "jobError").map(({ id, timeout }) => ({ id, timeout }));
      assert.deepEqual(details.timeouts, [{ id: 0, timeout: true }]);
      assert.deepEqual([...ids(events(pods, "finish"))], [1]);
      details.losses = 0;
    });

    await scenario("B7", 200_000, async (pods, details) => {
      await load("B7", 200_000, true);
      startPod(pods, { name: "B7", workers: 4, delay: 150 });
      await waitFor(() => events(pods, "finish").length >= 100, "memory probe did not warm up");
      const start = Date.now();
      await sleep(12_000);
      const samples = events(pods, "metrics").filter((e) => e.epoch >= start);
      assert.ok(samples.length > 20, "insufficient RSS samples");
      details.remaining = await control.lLen("B7");
      // This scenario samples live memory and intentionally leaves a backlog.
      details.losses = null;
      details.rssSpreadMiB = Math.round((Math.max(...samples.map((e) => e.rss)) -
        Math.min(...samples.map((e) => e.rss))) / 1024 ** 2);
      assert.ok(details.remaining > 199_000);
      assert.ok(samples.every((sample) => sample.peakJobs <= 8));
      assert.ok(details.rssSpreadMiB <= 64, "RSS grew while processing a large backlog");
    });
  } finally {
    if (control?.isOpen) await control.disconnect();
    docker("rm", "-fv", container);
  }
  console.log(JSON.stringify({ totalScenarios: results.length, failures: results.filter((r) => r.failure).map((r) => r.scenario) }));
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
