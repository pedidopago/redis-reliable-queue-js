import { ReliableQueue } from "../lib";
import { ListenParamsDTO } from "../lib/types";
import { createServer, Socket } from "net";
import { setTimeout as sleep } from "timers/promises";

jest.setTimeout(90000);

const REDIS_URL = process.env.TEST_REDIS_URL || "redis://localhost:6399";
const REDIS_PASSWORD = process.env.TEST_REDIS_PASSWORD ?? "password";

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
    rq = new ReliableQueue({
      url: REDIS_URL,
      password: REDIS_PASSWORD,
      leftPush: true,
      listExpirationInMinutes: 60,
    });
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

  it("restarts the listener after its Redis connection closes", async () => {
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
    const queueMetrics = async () => (await rq.metrics()).queues[0];

    try {
      await pushAll(queueName, [{ id: 1 }]);
      baseListen({ queueName, workers: 2, queueEmptyHandler: onEmpty, job });
      await waitUntil(() => onEmpty.mock.calls.length > 0, { timeoutMs: 2000 });
      const before = await queueMetrics();
      expect(before.waitingAck).toBe(1);
      await cli.disconnect();
      await waitUntil(() => errorLog.mock.calls.length > 0, { timeoutMs: 2000 });
      await waitUntil(() => cli.isReady, { timeoutMs: 10000 });
      await pushAll(queueName, [{ id: 2 }]);
      await waitUntil(() => job.mock.calls.some(([p]) => p.message.id === 2), { timeoutMs: 5000 });
      expect(job.mock.calls.map(([p]) => p.message.id)).toEqual([1, 2]);

      expect(errorLog).toHaveBeenCalledWith(expect.stringContaining(queueName), expect.any(Error));
      expect(await queueMetrics()).toMatchObject({
        listenerAlive: true,
        lastPopAt: expect.any(Number),
        restarts: 1,
      });
      expect((await queueMetrics()).lastPopAt!).toBeGreaterThan(before.lastPopAt!);
    } finally {
      finishJob();
      errorLog.mockRestore();
    }
    await waitUntil(async () => (await queueMetrics()).waitingAck === 0);
  });

  it("cancels a scheduled listener restart on close", async () => {
    const queueName = uniqueQueue("close-during-backoff");
    const onEmpty = jest.fn(async () => {});
    const errorLog = jest.spyOn(console, "error").mockImplementation(() => {});
    const cli = await rq.getRedisCLI();

    try {
      baseListen({ queueName, workers: 1, queueEmptyHandler: onEmpty, job: async () => {} });
      await waitUntil(() => onEmpty.mock.calls.length > 0, { timeoutMs: 2000 });
      await cli.disconnect();
      await waitUntil(() => errorLog.mock.calls.length === 1, { timeoutMs: 2000 });
      await rq.close();
      await sleep(1100);
      expect(cli.isOpen).toBe(false);
      expect(errorLog).toHaveBeenCalledTimes(1);
    } finally {
      errorLog.mockRestore();
    }
  });

  it("retries the startup ACK scan before polling when its first read fails", async () => {
    const queueName = uniqueQueue("retry-startup");
    const cli = await rq.getRedisCLI();
    await pushAll(queueName, [{ id: 2 }]);
    await cli.rPush(queueName + "-ack", `${Date.now() + 60_000}|{"id":1}`);
    const read = jest.spyOn(cli, "lLen").mockRejectedValueOnce(new Error("scan failed"));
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
      expect(errorLog).toHaveBeenCalledTimes(1);
      await waitUntil(async () => (await rq.metrics()).queues[0].waitingAck === 0);
    } finally {
      read.mockRestore();
      errorLog.mockRestore();
    }
  });

  it("closes a socket registered after shutdown has started", async () => {
    const sockets = new Set<Socket>();
    let accepted = 0;
    const server = createServer((socket) => {
      accepted++;
      sockets.add(socket);
      socket.once("close", () => sockets.delete(socket));
      socket.resume();
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    try {
      const address = server.address();
      if (!address || typeof address === "string") throw new Error("Missing TCP address");
      const connectingQueue = new ReliableQueue({
        url: `redis://127.0.0.1:${address.port}`,
        password: "password",
        leftPush: true,
        listExpirationInMinutes: 60,
      });
      const pending = connectingQueue.getRedisCLI();
      const rejected = expect(pending).rejects.toBeDefined();
      await connectingQueue.close();
      await rejected;
      await waitUntil(() => accepted === 1 && sockets.size === 0, { timeoutMs: 2000 });
    } finally {
      for (const socket of sockets) socket.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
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

  it("logs late job rejection and acks a timeout even if the error handler throws", async () => {
    const queueName = uniqueQueue("late-rejection");
    await pushAll(queueName, [{ id: 1 }]);
    const lateError = new Error("late rejection");
    const handlerError = new Error("handler failed");
    const errorLog = jest.spyOn(console, "error").mockImplementation(() => {});

    try {
      baseListen({
        queueName,
        workers: 1,
        jobTimeoutMilliseconds: 50,
        job: async ({ signal }) => {
          await new Promise<void>((_, reject) => {
            signal.addEventListener("abort", () => reject(lateError), { once: true });
          });
        },
        errorHandler: async () => {
          throw handlerError;
        },
      });

      await waitUntil(() => errorLog.mock.calls.length >= 2, { timeoutMs: 2000 });
      expect(errorLog).toHaveBeenCalledWith(expect.stringContaining(queueName), lateError);
      expect(errorLog).toHaveBeenCalledWith(expect.stringContaining(queueName), handlerError);
      await waitUntil(async () => (await rq.metrics()).queues[0].waitingAck === 0);
      expect((await rq.metrics()).queues[0].restarts).toBe(0);
    } finally {
      errorLog.mockRestore();
    }
  });

  it("frees the worker after the timeout cleanup window even if the handler and ACK stall", async () => {
    const queueName = uniqueQueue("stalled-cleanup");
    const cli = await rq.getRedisCLI();
    const pending = new Promise<never>(() => {});
    const acknowledge = jest.spyOn(cli, "lRem").mockImplementationOnce(() => pending);
    const errorLog = jest.spyOn(console, "error").mockImplementation(() => {});
    await pushAll(queueName, [{ id: 1 }, { id: 2 }]);
    const seen: number[] = [];

    try {
      baseListen<{ id: number }>({
        queueName,
        workers: 1,
        jobTimeoutMilliseconds: 50,
        job: async ({ message }) => {
          if (message.id === 1) await pending;
          seen.push(message.id);
        },
        errorHandler: () => pending,
      });
      await waitUntil(() => seen.length === 1, { timeoutMs: 5000 });
      expect(seen).toEqual([2]);
      expect(acknowledge).toHaveBeenCalledWith(queueName + "-ack", 1, expect.stringContaining('{"id":1}'));
      expect(errorLog).toHaveBeenCalledWith(expect.stringContaining("cleanup exceeded"), expect.any(Error));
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
  });
});
