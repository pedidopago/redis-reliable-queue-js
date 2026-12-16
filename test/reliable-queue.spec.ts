import { ReliableQueue } from "../lib";
import { ListenParamsDTO } from "../lib/types";
import { lookup } from "dns";
import net = require("net");
import { setTimeout as sleep } from "timers/promises";

jest.setTimeout(90000);

const REDIS_URL = process.env.TEST_REDIS_URL || "redis://localhost:6399";
const REDIS_PASSWORD = process.env.TEST_REDIS_PASSWORD ?? "password";
const redisConfig = {
  url: REDIS_URL,
  password: REDIS_PASSWORD,
  leftPush: true,
  listExpirationInMinutes: 60,
};

// Each test uses its own queue and listener.
let queueSeq = 0;
const uniqueQueue = (label: string) =>
  `test:${label}:${Date.now()}:${queueSeq++}`;

const waitUntil = async (
  predicate: () => boolean | Promise<boolean>,
  { timeoutMs = 20000, intervalMs = 25 } = {}
): Promise<void> => {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (await predicate()) return;
    await sleep(intervalMs);
  }
  throw new Error("waitUntil: condition not met within timeout");
};

/** Tracks live concurrency so tests can assert parallelism / serialization. */
class ConcurrencyTracker {
  current = 0;
  max = 0;
  enter() {
    this.current++;
    if (this.current > this.max) this.max = this.current;
  }
  leave() {
    this.current--;
  }
}

describe("ReliableQueue (integration)", () => {
  let rq: ReliableQueue;

  beforeEach(async () => {
    rq = new ReliableQueue(redisConfig);
    // Fail fast if Redis is not reachable.
    const cli = await rq.getRedisCLI();
    await cli.ping();
  });

  afterEach(async () => {
    try {
      const cli = await rq.getRedisCLI();
      await cli.flushDb();
    } catch {}
    await rq.close();
  });

  const pushAll = async (queueName: string, messages: unknown[]) => {
    for (const message of messages) {
      await rq.pushMessage({ queueName, message: JSON.stringify(message) });
    }
  };

  const baseListen = <T>(overrides: Partial<ListenParamsDTO<T>> &
    Pick<ListenParamsDTO<T>, "queueName" | "workers" | "job">) => {
    rq.listen<T>({
      emptyQueueTimeoutMilliseconds: 20,
      messageTimeoutMilliseconds: 60_000,
      errorHandler: async () => {},
      transform: async (m) => JSON.parse(m) as T,
      ...overrides,
    });
  };

  it("delivers every message exactly once", async () => {
    const queueName = uniqueQueue("exactly-once");
    const total = 25;
    await pushAll(
      queueName,
      Array.from({ length: total }, (_, i) => ({ id: i }))
    );

    const seen: number[] = [];
    baseListen<{ id: number }>({
      queueName,
      workers: 4,
      job: async ({ message }) => {
        seen.push(message.id);
      },
    });

    await waitUntil(() => seen.length >= total);
    await sleep(300); // give any (unexpected) duplicates a chance to show up

    expect(seen.length).toBe(total);
    expect([...new Set(seen)].sort((a, b) => a - b)).toEqual(
      Array.from({ length: total }, (_, i) => i)
    );

    // Queue and its ack list should be fully drained after processing.
    const cli = await rq.getRedisCLI();
    expect(await cli.lLen(queueName)).toBe(0);
    expect(await cli.lLen(queueName + "-ack")).toBe(0);
  });

  it("REGRESSION (Cenário A): distributes mutex-less jobs across all workers", async () => {
    // Before the fix, `find(w => w.mutexKey === undefined)` always matched
    // worker 0, so every job piled onto a single worker (serialized, and the
    // whole Redis list drained into memory). We assert real parallelism now.
    const queueName = uniqueQueue("distribution");
    const workers = 4;
    const total = 12;
    await pushAll(
      queueName,
      Array.from({ length: total }, (_, i) => ({ id: i }))
    );

    const tracker = new ConcurrencyTracker();
    let done = 0;
    baseListen<{ id: number }>({
      queueName,
      workers,
      job: async () => {
        tracker.enter();
        await sleep(150);
        tracker.leave();
        done++;
      },
    });

    await waitUntil(() => done >= total);
    // With 4 workers and jobs that overlap in time we must see real
    // concurrency. The buggy version was pinned to exactly 1.
    expect(tracker.max).toBeGreaterThan(1);
  });

  it("serializes jobs sharing a mutex key (FIFO, one at a time)", async () => {
    const queueName = uniqueQueue("mutex-order");
    const total = 8;
    await pushAll(
      queueName,
      Array.from({ length: total }, (_, i) => ({ id: i, branch: "A" }))
    );

    const tracker = new ConcurrencyTracker();
    const order: number[] = [];
    baseListen<{ id: number; branch: string }>({
      queueName,
      workers: 5, // plenty of workers, but the shared mutex must serialize
      getMutex: (m) => m.branch,
      job: async ({ message }) => {
        tracker.enter();
        order.push(message.id);
        await sleep(40);
        tracker.leave();
      },
    });

    await waitUntil(() => order.length >= total);
    expect(tracker.max).toBe(1); // never two same-mutex jobs at once
    expect(order).toEqual(Array.from({ length: total }, (_, i) => i)); // FIFO
  });

  it("processes different mutex keys in parallel", async () => {
    const queueName = uniqueQueue("mutex-parallel");
    // Interleave 3 branches so different keys can run concurrently.
    const messages: { id: number; branch: string }[] = [];
    for (let i = 0; i < 4; i++) {
      for (const branch of ["A", "B", "C"]) {
        messages.push({ id: i, branch });
      }
    }
    await pushAll(queueName, messages);

    const tracker = new ConcurrencyTracker();
    let done = 0;
    baseListen<{ id: number; branch: string }>({
      queueName,
      workers: 3,
      getMutex: (m) => m.branch,
      job: async () => {
        tracker.enter();
        await sleep(120);
        tracker.leave();
        done++;
      },
    });

    await waitUntil(() => done >= messages.length);
    expect(tracker.max).toBeGreaterThan(1); // distinct keys ran together
  });

  it("REGRESSION (Cenário B): applies backpressure for a hot mutex key", async () => {
    // A single hot key must NOT drain the whole Redis list into memory. With
    // maxQueuedJobsPerWorker=1 the in-memory queue per worker stays tiny and
    // the bulk of messages remain safely in Redis while being processed.
    const queueName = uniqueQueue("backpressure");
    const total = 40;
    await pushAll(
      queueName,
      Array.from({ length: total }, (_, i) => ({ id: i, branch: "hot" }))
    );

    const seen: number[] = [];
    baseListen<{ id: number; branch: string }>({
      queueName,
      workers: 3,
      maxQueuedJobsPerWorker: 1,
      getMutex: (m) => m.branch,
      job: async ({ message }) => {
        seen.push(message.id);
        await sleep(50);
      },
    });

    const cli = await rq.getRedisCLI();
    let maxJobsLengthObserved = 0;
    let redisBacklogObserved = 0;

    // Sample while processing is in-flight.
    await waitUntil(async () => {
      const remaining = await cli.lLen(queueName);
      redisBacklogObserved = Math.max(redisBacklogObserved, remaining);

      const m = await rq.metrics();
      const q = m.queues.find((x) => x.name === queueName);
      if (q) {
        for (const w of q.workers) {
          maxJobsLengthObserved = Math.max(maxJobsLengthObserved, w.jobsLength);
        }
      }
      return seen.length >= 10; // sampled enough mid-flight
    });

    // In-memory queue per worker never exceeds the configured bound.
    expect(maxJobsLengthObserved).toBeLessThanOrEqual(1);
    // Most messages stayed in Redis rather than being buffered in memory.
    expect(redisBacklogObserved).toBeGreaterThan(total / 2);

    await waitUntil(() => seen.length >= total);
    expect(seen).toEqual(Array.from({ length: total }, (_, i) => i)); // FIFO kept
  });

  it.each([
    { limit: 3, expected: 3 },
    { limit: undefined, expected: 1 },
  ])("applies backpressure without a mutex (limit: $limit)", async ({ limit, expected }) => {
    const queueName = uniqueQueue("unkeyed-backpressure");
    const messages = Array.from({ length: 6 }, (_, id) => ({ id }));
    const remaining = messages.length - (1 + expected);
    await pushAll(queueName, messages);
    const cli = await rq.getRedisCLI();
    const seen: number[] = [];
    let finishFirst = () => {};
    let finishSecond = () => {};
    const firstJob = new Promise<void>((resolve) => { finishFirst = resolve; });
    const secondJob = new Promise<void>((resolve) => { finishSecond = resolve; });

    baseListen<{ id: number }>({
      queueName,
      workers: 1,
      maxQueuedJobsPerWorker: limit,
      job: async ({ message }) => {
        seen.push(message.id);
        if (message.id === 0) await firstJob;
        if (message.id === 1) await secondJob;
      },
    });

    try {
      await waitUntil(async () => {
        const [queue] = (await rq.metrics()).queues;
        return queue.queuedUnkeyedJobs === expected;
      }, { timeoutMs: 2000 });
      await sleep(100);
      expect(seen).toEqual([0]);
      expect(await cli.lLen(queueName)).toBe(remaining);
      expect(await cli.lLen(queueName + "-ack")).toBe(1 + expected);

      finishFirst();
      await waitUntil(async () => (await cli.lLen(queueName)) === remaining - 1);
      expect(seen).toEqual([0, 1]);
    } finally {
      finishFirst();
      finishSecond();
    }

    await waitUntil(async () =>
      seen.length === messages.length && (await cli.lLen(queueName + "-ack")) === 0
    );
    expect(seen).toEqual(messages.map(({ id }) => id));
  });

  it("rejects listener capacity above the Redis ACK list limit", () => {
    const queueName = uniqueQueue("ack-capacity");
    const options = { queueName, workers: 2, job: async () => {} };

    expect(() => baseListen({ ...options, maxQueuedJobsPerWorker: 500 }))
      .toThrow(/workers \* \(1 \+ maxQueuedJobsPerWorker\).*ACK list limit of 1000/);
    expect(() => baseListen({ ...options, maxQueuedJobsPerWorker: 499 }))
      .not.toThrow();
  });

  it.each([false, true])("takes the oldest unkeyed job when a worker becomes free (mixed: %s)", async (mixed) => {
    const queueName = uniqueQueue("shared-worker-queue");
    await pushAll(queueName, [1, 2, 3, 4, 5]);
    const started: number[] = [];
    const finish: (() => void)[] = [];
    const jobs = [1, 2, 3, 4, 5].map((id) => new Promise<void>((resolve) => { finish[id] = resolve; }));
    const cli = await rq.getRedisCLI();

    baseListen<number>({
      queueName,
      workers: 2,
      getMutex: mixed ? (id) => id === 2 || id === 4 ? "serial" : undefined : undefined,
      job: async ({ message }) => {
        started.push(message);
        await jobs[message - 1];
      },
    });
    try {
      await waitUntil(async () => await cli.lLen(queueName + "-ack") >= 4);
      finish[2]();
      await waitUntil(() => started.length >= 3);
      if (mixed) {
        expect(started).toEqual([1, 2, 4]);
        finish[4]();
        await waitUntil(() => started.length >= 4);
      }
      expect(started).toEqual(mixed ? [1, 2, 4, 3] : [1, 2, 3]);
    } finally {
      finish.forEach((resolve) => resolve());
    }
    await waitUntil(async () => started.length === 5 && await cli.lLen(queueName + "-ack") === 0);
  });

  it.each([false, true])("renews a waiting job and its ACK list TTL or skips a lost ACK (lost: %s)", async (lost) => {
    const queueName = uniqueQueue("renew-at-start");
    const messageTimeoutMilliseconds = 60_000;
    const ackList = queueName + "-ack";
    const cli = await rq.getRedisCLI();
    const started: number[] = [];
    let finishFirst = () => {};
    let finishSecond = () => {};
    const first = new Promise<void>((resolve) => { finishFirst = resolve; });
    const second = new Promise<void>((resolve) => { finishSecond = resolve; });
    await pushAll(queueName, [1, 2]);
    baseListen<number>({
      queueName,
      workers: 1,
      messageTimeoutMilliseconds,
      job: async ({ message }) => {
        started.push(message);
        await (message === 1 ? first : second);
      },
    });
    try {
      await waitUntil(async () => started.length === 1 && await cli.lLen(ackList) === 2);
      const waiting = await cli.lIndex(ackList, 1);
      if (!waiting) throw new Error("Missing queued ACK");
      await sleep(30);
      if (lost) {
        await cli.lRem(ackList, 1, waiting);
        await pushAll(queueName, [2]);
      } else {
        expect(await cli.pExpire(ackList, 2000)).toBe(true);
      }
      const beforeRenewal = Date.now();
      finishFirst();
      if (lost) {
        // The job may only start after the replacement is popped and reserved.
        await waitUntil(() => started.length === 2);
        expect(await cli.lLen(queueName)).toBe(0);
        expect(await cli.lLen(ackList)).toBe(1);
      } else {
        await waitUntil(() => started.length === 2);
        const renewed = await cli.lIndex(ackList, 0);
        expect(renewed).toMatch(/^\d+\|2$/);
        const expiresAt = Number(renewed?.split("|")[0]);
        expect(expiresAt).toBeGreaterThanOrEqual(beforeRenewal + messageTimeoutMilliseconds + 1000);
        expect(expiresAt).toBeLessThanOrEqual(Date.now() + messageTimeoutMilliseconds + 1000);
        expect(await cli.pTTL(ackList)).toBeGreaterThan(redisConfig.listExpirationInMinutes * 60_000 - 2000);
      }
    } finally {
      finishFirst();
      finishSecond();
    }
    await waitUntil(async () => await cli.lLen(ackList) === 0);
    expect(started).toEqual([1, 2]);
  });

  it("applies a custom ACK limit locally and to the shared Redis list", async () => {
    await rq.close();
    rq = new ReliableQueue({
      url: REDIS_URL,
      password: REDIS_PASSWORD,
      leftPush: true,
      listExpirationInMinutes: 60,
      ackListLimit: 2,
    });
    const queueName = uniqueQueue("shared-ack-capacity");
    const ackList = queueName + "-ack";
    const onEmpty = jest.fn(async () => {});
    const job = jest.fn(async () => {});
    expect(() => baseListen({ queueName, job, workers: 2 })).toThrow(/ACK list limit of 2/);
    baseListen({ queueName, job, workers: 1, queueEmptyHandler: onEmpty });
    await waitUntil(() => onEmpty.mock.calls.length > 0);

    const cli = await rq.getRedisCLI();
    const expires = Date.now() + 60_000;
    const existing = [`${expires}|1`, `${expires}|2`];
    await cli.rPush(ackList, existing);
    const polls = onEmpty.mock.calls.length;
    await pushAll(queueName, [3]);
    await waitUntil(() => onEmpty.mock.calls.length > polls);
    expect(await cli.lRange(queueName, 0, -1)).toEqual(["3"]);
    expect(await cli.lRange(ackList, 0, -1)).toEqual(existing);

    await cli.lPop(ackList);
    await waitUntil(async () => job.mock.calls.length === 1 && await cli.lLen(ackList) === 1);
    expect(await cli.lRange(ackList, 0, -1)).toEqual([existing[1]]);
  });

  it.each([0, 1500])("keeps a long job reserved across listeners (job timeout: %s)", async (jobTimeoutMilliseconds) => {
    const queueName = uniqueQueue("heartbeat");
    const other = new ReliableQueue(redisConfig);
    const cli = await rq.getRedisCLI();
    const job = jest.fn(async () => { await sleep(750); });
    const duplicate = jest.fn(async () => {});
    const config = {
      queueName,
      workers: 1,
      messageTimeoutMilliseconds: 250,
      emptyQueueTimeoutMilliseconds: 10,
      jobTimeoutMilliseconds,
      errorHandler: jest.fn(async () => {}),
    };
    try {
      await pushAll(queueName, [1]);
      rq.listen({ ...config, job });
      await waitUntil(() => job.mock.calls.length === 1);
      other.listen({ ...config, job: duplicate });
      await waitUntil(async () => await cli.lLen(queueName + "-ack") === 0);
      expect(job).toHaveBeenCalledTimes(1);
      expect(duplicate).not.toHaveBeenCalled();
      expect(config.errorHandler).not.toHaveBeenCalled();
    } finally {
      await other.close();
    }
  });

  it("discards jobs still queued at close and recovers them from Redis", async () => {
    const queueName = uniqueQueue("close-with-queued-job");
    const ackList = queueName + "-ack";
    await pushAll(queueName, [{ id: 1 }, { id: 2 }]);
    const started: number[] = [];
    let finishFirst = () => {};
    const firstJob = new Promise<void>((resolve) => { finishFirst = resolve; });

    try {
      baseListen<{ id: number }>({
        queueName,
        workers: 1,
        messageTimeoutMilliseconds: 200,
        job: async ({ message }) => {
          started.push(message.id);
          if (message.id === 1) await firstJob;
        },
      });
      await waitUntil(async () => {
        const [queue] = (await rq.metrics()).queues;
        return queue.queuedUnkeyedJobs === 1;
      }, { timeoutMs: 2000 });
      expect(started).toEqual([1]);
      await rq.close();
    } finally {
      finishFirst();
    }

    rq = new ReliableQueue({
      url: REDIS_URL,
      password: REDIS_PASSWORD,
      leftPush: true,
      listExpirationInMinutes: 60,
    });
    const cli = await rq.getRedisCLI();
    expect(await cli.lRange(ackList, 0, -1)).toEqual([
      expect.stringMatching(/\|\{"id":1\}$/),
      expect.stringMatching(/\|\{"id":2\}$/),
    ]);

    const recovered: number[] = [];
    baseListen<{ id: number }>({
      queueName,
      workers: 1,
      job: async ({ message }) => { recovered.push(message.id); },
    });
    await waitUntil(async () =>
      recovered.length === 2 && (await cli.lLen(ackList)) === 0,
      { timeoutMs: 2000 }
    );
    expect(started).toEqual([1]);
    expect(recovered).toContain(2);
  });

  it("calls errorHandler and acks (no infinite redelivery) when a job throws", async () => {
    const queueName = uniqueQueue("job-error");
    await pushAll(queueName, [{ id: 1 }]);

    let jobCalls = 0;
    let errorCalls = 0;
    baseListen<{ id: number }>({
      queueName,
      workers: 1,
      errorHandler: async () => {
        errorCalls++;
      },
      job: async () => {
        jobCalls++;
        throw new Error("boom");
      },
    });

    await waitUntil(() => errorCalls >= 1);
    await sleep(500); // ensure it is NOT redelivered in a loop

    expect(jobCalls).toBe(1);
    expect(errorCalls).toBe(1);
    const cli = await rq.getRedisCLI();
    expect(await cli.lLen(queueName)).toBe(0);
    expect(await cli.lLen(queueName + "-ack")).toBe(0);
  });

  it("redelivers after the visibility timeout with the job timeout disabled", async () => {
    // Timestamps used to be frozen at process start, which permanently disabled
    // the Lua ACK-recovery path: an unacked (slow/crashed) message was never
    // redelivered. Now that `now` advances per iteration, a job that runs
    // longer than messageTimeoutMilliseconds is redelivered (at-least-once).
    const queueName = uniqueQueue("visibility-timeout");
    await pushAll(queueName, [{ id: 1 }]);

    let deliveries = 0;
    let finishJob = () => {};
    const jobCanFinish = new Promise<void>((resolve) => {
      finishJob = resolve;
    });
    baseListen<{ id: number }>({
      queueName,
      workers: 2,
      messageTimeoutMilliseconds: 600, // short visibility window
      jobTimeoutMilliseconds: 0,
      job: async () => {
        deliveries++;
        await jobCanFinish;
      },
    });

    // Should be delivered more than once because the first attempt never acks
    // within the visibility window.
    try {
      await waitUntil(() => deliveries >= 2, { timeoutMs: 15000 });
      expect(deliveries).toBeGreaterThanOrEqual(2);
    } finally {
      finishJob();
    }
    await waitUntil(async () => (await rq.metrics()).queues[0].workersRunning === 0);
  });

  it("recovers after Redis kills the connection and cancels later retries on close", async () => {
    const queueName = uniqueQueue("redis-recovery");
    const onEmpty = jest.fn(async () => {});
    let finishJob = () => {};
    const jobCanFinish = new Promise<void>((resolve) => {
      finishJob = resolve;
    });
    const job = jest.fn(async ({ message }: { message: { id: number } }) => {
      if (message.id === 1) await jobCanFinish;
    });
    const errorLog = jest.spyOn(console, "error").mockImplementation(() => {});
    const cli = await rq.getRedisCLI();
    const control = await cli.duplicate().connect();
    const pop = jest.spyOn(cli, "eval");
    const queueMetrics = async () => (await rq.metrics()).queues[0];
    const killDuringPop = async () => {
      const id = await cli.clientId();
      // Hold a real EVAL in flight so the fast local reconnect cannot hide the failure.
      await control.sendCommand(["CLIENT", "PAUSE", "5000", "WRITE"]);
      const calls = pop.mock.calls.length;
      try {
        await waitUntil(() => pop.mock.calls.length > calls, { timeoutMs: 2000 });
        await control.sendCommand(["CLIENT", "KILL", "ID", String(id)]);
      } finally {
        await control.sendCommand(["CLIENT", "UNPAUSE"]);
      }
    };

    try {
      await pushAll(queueName, [{ id: 1 }]);
      baseListen({ queueName, workers: 2, queueEmptyHandler: onEmpty, job });
      await waitUntil(() => onEmpty.mock.calls.length > 0, { timeoutMs: 2000 });
      const before = await queueMetrics();
      expect(before.waitingAck).toBe(1);
      await killDuringPop();
      await waitUntil(() => errorLog.mock.calls.length > 0, { timeoutMs: 2000 });
      await waitUntil(() => cli.isReady, { timeoutMs: 10000 });
      await pushAll(queueName, [{ id: 2 }]);
      await waitUntil(() => job.mock.calls.some(([p]) => p.message.id === 2), { timeoutMs: 5000 });
      expect(job.mock.calls.map(([p]) => p.message.id)).toEqual([1, 2]);

      expect(errorLog).toHaveBeenCalledWith(expect.stringContaining(queueName), expect.any(Error));
      const after = await queueMetrics();
      expect(after).toMatchObject({
        listenerAlive: true,
        lastPopAt: expect.any(Number),
      });
      expect(after.restarts).toBeGreaterThanOrEqual(1);
      expect(after.lastPopAt!).toBeGreaterThan(before.lastPopAt!);
      finishJob();
      await waitUntil(async () => (await queueMetrics()).waitingAck === 0);

      await killDuringPop();
      await waitUntil(() => errorLog.mock.calls.length === 2, { timeoutMs: 2000 });
      await waitUntil(() => cli.isReady, { timeoutMs: 10000 });
      await rq.close();
      await sleep(1100);
      expect(cli.isOpen).toBe(false);
      expect(errorLog).toHaveBeenCalledTimes(2);
    } finally {
      finishJob();
      pop.mockRestore();
      errorLog.mockRestore();
      await control.disconnect();
    }
  });

  it("shares a new Redis client after a manual disconnect and resumes listening", async () => {
    const queueName = uniqueQueue("manual-disconnect");
    const onEmpty = jest.fn(async () => {});
    const job = jest.fn(async () => {});
    baseListen({ queueName, job, workers: 1, queueEmptyHandler: onEmpty });
    await waitUntil(() => onEmpty.mock.calls.length > 0);

    const previous = await rq.getRedisCLI();
    await previous.disconnect();
    const [first, second] = await Promise.all([rq.getRedisCLI(), rq.getRedisCLI()]);
    expect(first).not.toBe(previous);
    expect(first).toBe(second);
    expect(first.isReady).toBe(true);
    await pushAll(queueName, [1]);
    await waitUntil(async () => job.mock.calls.length === 1 && await first.lLen(queueName + "-ack") === 0);
  });

  it.each(["initial connection", "reconnect", "failed reconnect"] as const)(
    "closes all Redis connections during %s",
    async (mode) => {
      const existing = await rq.getRedisCLI();
      const control = await existing.duplicate().connect();
      const name = uniqueQueue("close-connections");
      if (mode === "initial connection") {
        await rq.close();
        rq = new ReliableQueue(redisConfig);
      } else {
        await existing.executeIsolated((cli) => cli.clientSetName(name));
      }
      const clientIds = async () => new Set(
        String(await control.sendCommand(["CLIENT", "LIST"]))
          .trim().split("\n").map((line) => line.split(" ")[0])
      );
      const initialIds = await clientIds();
      if (mode !== "initial connection") {
        const id = await existing.clientId();
        initialIds.delete(`id=${id}`);
      }
      const connect = net.connect;
      let socket: net.Socket | undefined;
      let release = () => {};
      let lookupStarted = false;
      const gate = new Promise<void>((resolve) => { release = resolve; });
      const delayedConnect = jest.spyOn(net, "connect").mockImplementationOnce(
        (options: net.NetConnectOpts | string) => {
          if (typeof options === "string" || !("port" in options)) {
            throw new Error("Expected Redis TCP connection options");
          }
          const host = options.host ?? "localhost";
          socket = connect({
            ...options,
            host: "rrq-test.invalid",
            autoSelectFamily: false,
            lookup: (_host, lookupOptions, callback) => {
              lookupStarted = true;
              void gate.then(() => {
                if (mode === "failed reconnect") callback(new Error("Simulated lookup failure"), "", 4);
                else lookup(host, lookupOptions, callback);
              });
            },
          });
          return socket;
        }
      );

      try {
        const connection = mode === "initial connection"
          ? rq.getRedisCLI().catch((error: unknown) => error)
          : control.sendCommand(["CLIENT", "KILL", "ID", String(await existing.clientId())]);
        await waitUntil(() => lookupStarted, { timeoutMs: 2000, intervalMs: 5 });
        const close = rq.close();
        let resolved = false;
        void close.then(() => { resolved = true; });
        await sleep(10);
        expect(resolved).toBe(false);
        release();
        await close;
        await connection;
        const connections = () => control.sendCommand(["CLIENT", "LIST"]);
        await waitUntil(async () =>
          !String(await connections()).includes(`name=${name} `) &&
          [...await clientIds()].every((id) => initialIds.has(id)),
          { timeoutMs: 2000 }
        );
        expect(socket?.destroyed).toBe(true);
      } finally {
        release();
        socket?.destroy();
        delayedConnect.mockRestore();
        await control.disconnect();
      }
    }
  );

  it("shares the close promise while waiting for an isolated connection", async () => {
    const cli = await rq.getRedisCLI();
    expect(Object.prototype.hasOwnProperty.call(cli, "duplicate")).toBe(true);
    const name = uniqueQueue("isolated-close");
    const control = await cli.duplicate().connect();
    let release = () => {};
    const gate = new Promise<void>((resolve) => { release = resolve; });
    let inUse = false;
    let isolatedPatched = false;
    const isolated = cli.executeIsolated(async (client) => {
      isolatedPatched = Object.prototype.hasOwnProperty.call(client, "disconnect");
      await client.clientSetName(name);
      inUse = true;
      await gate;
    });
    try {
      await waitUntil(() => inUse);
      expect(isolatedPatched).toBe(true);
      const first = rq.close();
      const second = rq.close();
      expect(first).toBe(second);
      let resolved = false;
      void second.then(() => { resolved = true; });
      await sleep(10);
      expect(resolved).toBe(false);
      release();
      await Promise.all([isolated, first, second]);
      await waitUntil(async () =>
        !String(await control.sendCommand(["CLIENT", "LIST"])).includes(`name=${name} `),
        { timeoutMs: 2000 }
      );
    } finally {
      release();
      await isolated;
      await control.disconnect();
    }
  });

  it("closes the Redis socket at the deadline when AUTH has no reply", async () => {
    let accepted: net.Socket | undefined;
    const server = net.createServer((socket) => { accepted = socket; });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const { port } = server.address() as net.AddressInfo;
    const stalled = new ReliableQueue({
      ...redisConfig,
      url: `redis://127.0.0.1:${port}`,
      password: "fake-password",
    });
    const auth = new Promise<string>((resolve) => {
      server.once("connection", (socket) => {
        socket.once("data", (data) => resolve(data.toString()));
      });
    });
    const connecting = stalled.getRedisCLI().catch((error: unknown) => error);
    try {
      expect(await auth).toMatch(/AUTH/i);
      const started = Date.now();
      await stalled.close();
      expect(Date.now() - started).toBeLessThan(6500);
      await waitUntil(() => accepted?.destroyed === true, { timeoutMs: 1000 });
      expect(await connecting).toBeInstanceOf(Error);
    } finally {
      accepted?.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
      await stalled.close();
    }
  });

  it("retries startup without duplicating transfers or moving unexpired ACKs", async () => {
    const queueName = uniqueQueue("retry-startup");
    const cli = await rq.getRedisCLI();
    await pushAll(queueName, [{ id: 2 }]);
    await cli.rPush(queueName + "-ack", `${Date.now() - 1}|{"id":1}`);
    const liveEntry = `${Date.now() + 60_000}|{"id":3}`;
    await cli.lPush(queueName + "-ack", liveEntry);
    const evalCommand = cli.eval.bind(cli);
    const write = jest.spyOn(cli, "eval").mockRejectedValueOnce(new Error("scan failed"))
      .mockImplementationOnce(async (...args) => {
        await evalCommand(...args);
        throw new Error("transfer reply lost");
      });
    const errorLog = jest.spyOn(console, "error").mockImplementation(() => {});
    const seen: number[] = [];

    try {
      baseListen<{ id: number }>({
        queueName,
        workers: 1,
        job: async ({ message }) => { seen.push(message.id); },
      });
      await waitUntil(() => seen.length === 2, { timeoutMs: 5000 });
      expect(seen).toEqual([1, 2]);
      expect(errorLog).toHaveBeenCalledTimes(2);
      await waitUntil(async () => (await rq.metrics()).queues[0].waitingAck === 1);
      expect(await cli.lRange(queueName + "-ack", 0, -1)).toEqual([liveEntry]);
    } finally {
      write.mockRestore();
      errorLog.mockRestore();
    }
  });

  it("times out a stuck job by default, aborts its signal and frees its worker", async () => {
    const queueName = uniqueQueue("stuck-job");
    await pushAll(queueName, [{ id: 1 }, { id: 2 }]);

    let stuckSignal: AbortSignal | undefined;
    const errorHandler = jest.fn(async (_error: Error, _message: string) => {});
    const processed: number[] = [];
    baseListen<{ id: number }>({
      queueName,
      workers: 1,
      messageTimeoutMilliseconds: 100,
      errorHandler,
      job: async ({ message, signal }) => {
        if (message.id === 1) {
          stuckSignal = signal;
          await new Promise<void>(() => {});
        }
        processed.push(message.id);
      },
    });

    await waitUntil(() => processed.includes(2), { timeoutMs: 2000 });
    await waitUntil(async () => (await rq.metrics()).queues[0].waitingAck === 0, { timeoutMs: 2000 });
    expect(processed).toEqual([2]);
    expect(stuckSignal?.aborted).toBe(true);
    expect(errorHandler).toHaveBeenCalledTimes(1);
    expect(errorHandler).toHaveBeenCalledWith(
      expect.objectContaining({ name: "JobTimeoutError", queueName }),
      JSON.stringify({ id: 1 })
    );
  });

  it("bounds stalled timeout cleanup and observes late job and handler rejection", async () => {
    const queueName = uniqueQueue("stalled-cleanup");
    const cli = await rq.getRedisCLI();
    const pending = new Promise<never>(() => {});
    const lateError = new Error("late job rejection");
    const handlerError = new Error("late handler rejection");
    let failHandler = () => {};
    const acknowledge = jest.spyOn(cli, "lRem").mockImplementationOnce(() => pending);
    const errorLog = jest.spyOn(console, "error").mockImplementation(() => {});
    await pushAll(queueName, [{ id: 1 }, { id: 2 }]);
    const seen: number[] = [];

    try {
      baseListen<{ id: number }>({
        queueName,
        workers: 1,
        jobTimeoutMilliseconds: 50,
        job: async ({ message, signal }) => {
          if (message.id === 1) {
            await new Promise<void>((_, reject) => {
              signal.addEventListener("abort", () => reject(lateError), { once: true });
            });
          }
          seen.push(message.id);
        },
        errorHandler: () => new Promise<void>((_, reject) => {
          failHandler = () => reject(handlerError);
        }),
      });
      await waitUntil(() => seen.length === 1, { timeoutMs: 5000 });
      expect(seen).toEqual([2]);
      expect(acknowledge).toHaveBeenCalledWith(queueName + "-ack", 1, expect.stringContaining('{"id":1}'));
      expect(errorLog).toHaveBeenCalledWith(expect.stringContaining("cleanup exceeded"), expect.any(Error));
      expect(errorLog).toHaveBeenCalledWith(expect.stringContaining(queueName), lateError);
      failHandler();
      await waitUntil(() => errorLog.mock.calls.some(([, error]) => error === handlerError));
      await waitUntil(async () => (await rq.metrics()).queues[0].workersRunning === 0);
    } finally {
      acknowledge.mockRestore();
      errorLog.mockRestore();
    }
  });

  it("exposes metrics for listening queues", async () => {
    const queueName = uniqueQueue("metrics");
    await pushAll(queueName, [{ id: 1 }, { id: 2 }]);

    let processed = 0;
    baseListen<{ id: number }>({
      queueName,
      workers: 2,
      job: async () => {
        processed++;
        await sleep(30);
      },
    });

    await waitUntil(() => processed >= 2);

    const m = await rq.metrics();
    expect(m.redis.connected).toBe(true);
    const q = m.queues.find((x) => x.name === queueName);
    expect(q).toBeDefined();
    expect(q!.workersLength).toBe(2);
    await waitUntil(async () => (await rq.metrics()).queues[0].waitingAck === 0);
  });
});
