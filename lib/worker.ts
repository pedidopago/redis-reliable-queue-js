import { EventEmitter } from "events";
import { logger } from "./logger";

type ReliableQueueWorkerParamsDTO = {
  id: string;
  mutexKey?: string;
  eventEmitter: EventEmitter;
};

export type ReliableQueueWorkerData = {
  id: string;
  isRunning: boolean;
  jobsLength: number;
};

class ReliableQueueWorker {
  #id: string;
  #jobs: Function[] = [];
  #isRunning = false;
  #mutexKey?: string;
  #eventEmitter: EventEmitter;

  constructor(params: ReliableQueueWorkerParamsDTO) {
    this.#id = params.id;
    this.#mutexKey = params.mutexKey;
    this.#eventEmitter = params.eventEmitter;
  }

  private getJob(): Function | undefined {
    const job = this.#jobs.shift();
    if (job) return job;
    return undefined;
  }

  run() {
    new Promise<void>(async (resolve) => {
      this.#isRunning = true;
      while (true) {
        const job = this.getJob();
        if (!job) break;
        logger("Running job", {
          workerId: this.#id,
          mutexKey: this.#mutexKey,
        });
        // A job is not expected to throw (the listener wraps it in its own
        // try/catch), but we defend against it here anyway: a throw must not
        // kill the worker and orphan the jobs still queued on it, and it must
        // not turn this detached promise into an unhandled rejection.
        try {
          await job();
        } catch (e) {
          logger("Worker job threw", { workerId: this.#id, error: e });
        }
        // A slot just freed up: wake anyone waiting in findAvailableWorker so
        // the listener can hand us the next job without waiting for the whole
        // queue to drain.
        this.#eventEmitter.emit("worker-progress", this.#id);
        await new Promise((r) => setImmediate(r));
      }

      this.#isRunning = false;
      this.#mutexKey = undefined;
      this.#eventEmitter.emit("worker-finished", this.#id);
      resolve();
    });
  }

  get isRunning() {
    return this.#isRunning;
  }

  /** Jobs currently queued on this worker (not counting the one running). */
  get queuedJobs() {
    return this.#jobs.length;
  }

  get mutexKey() {
    return this.#mutexKey;
  }

  set mutexKey(value: string | undefined) {
    this.#mutexKey = value;
  }

  addJob(job: Function) {
    this.#jobs.push(job);
  }

  toJSON(): ReliableQueueWorkerData {
    return {
      id: this.#id,
      isRunning: this.#isRunning,
      jobsLength: this.#jobs.length,
    };
  }
}

type ReliableQueueClusterParamsDTO = {
  clusterId: string;
  maxWorkers: number;
  maxQueuedJobsPerWorker?: number;
};

type FindAvailableWorkerParamsDTO = {
  mutexKey?: string;
  signal?: AbortSignal;
};

type AddJobParamsDTO = {
  job: Function;
  mutexKey?: string;
  signal?: AbortSignal;
};

type ReliableQueueClusterData = {
  clusterId: string;
  workers: ReliableQueueWorkerData[];
};
export class ReliableQueueCluster {
  #clusterId: string;
  #workers: ReliableQueueWorker[] = [];
  #eventEmitter: EventEmitter;
  #maxQueuedJobsPerWorker: number;

  constructor(params: ReliableQueueClusterParamsDTO) {
    this.#clusterId = params.clusterId;
    this.#eventEmitter = new EventEmitter();
    // How many jobs a single worker may hold queued (on top of the one it is
    // running). This is the memory backpressure knob: past this point
    // findAvailableWorker blocks instead of piling jobs in memory, which stops
    // the listener from draining the whole Redis list into the process.
    this.#maxQueuedJobsPerWorker = Math.max(
      1,
      params.maxQueuedJobsPerWorker ?? 1
    );
    // Waiters register one listener per wait; with many workers we can briefly
    // exceed Node's default of 10. Lift the cap to avoid a false-positive leak
    // warning (listeners are always removed after firing).
    this.#eventEmitter.setMaxListeners(0);

    for (let i = 0; i < params.maxWorkers; i++) {
      this.#workers.push(
        new ReliableQueueWorker({
          id: i.toString(),
          eventEmitter: this.#eventEmitter,
        })
      );
    }
  }

  /**
   * Block until a worker signals progress (a job finished or the worker fully
   * drained). Registering both listeners synchronously — with no await between
   * the caller's worker scan and this call — guarantees no wakeup is lost.
   */
  private waitForWorkerSlot(signal?: AbortSignal): Promise<void> {
    return new Promise<void>((resolve) => {
      const cleanup = () => {
        this.#eventEmitter.off("worker-progress", cleanup);
        this.#eventEmitter.off("worker-finished", cleanup);
        signal?.removeEventListener("abort", cleanup);
        resolve();
      };
      this.#eventEmitter.once("worker-progress", cleanup);
      this.#eventEmitter.once("worker-finished", cleanup);
      signal?.addEventListener("abort", cleanup, { once: true });
    });
  }

  private async findAvailableWorker(
    params: FindAvailableWorkerParamsDTO
  ): Promise<ReliableQueueWorker | undefined> {
    while (!params.signal?.aborted) {
      // 1) Ordering guarantee: if a worker already owns this mutex key, the
      //    next message with the same key must go to that same worker so it is
      //    processed serially. `undefined` is NOT a mutex key — it means "no
      //    ordering constraint" and must never be matched here, otherwise every
      //    mutex-less job would collapse onto worker 0.
      if (params.mutexKey !== undefined) {
        const workerWithMutex = this.#workers.find(
          (worker) => worker.mutexKey === params.mutexKey
        );

        if (workerWithMutex) {
          // Reuse it only while its in-memory queue has room; otherwise apply
          // backpressure so we don't accumulate an unbounded number of jobs
          // for a single hot key.
          if (workerWithMutex.queuedJobs < this.#maxQueuedJobsPerWorker) {
            return workerWithMutex;
          }

          await this.waitForWorkerSlot(params.signal);
          continue;
        }
      }

      // 2) No worker owns this key: hand the job to any free worker. A worker is
      //    free only when it is idle AND not reserved for another mutex key.
      const availableWorker = this.#workers.find(
        (worker) => !worker.isRunning && worker.mutexKey === undefined
      );

      if (availableWorker) return availableWorker;

      // 3) Every worker is busy: wait for one to free up before pulling more
      //    work into memory.
      await this.waitForWorkerSlot(params.signal);
    }
  }

  async addJob(params: AddJobParamsDTO) {
    logger("Adding job to cluster", {
      clusterId: this.#clusterId,
      mutexKey: params.mutexKey,
    });

    const worker = await this.findAvailableWorker(params);
    if (!worker || params.signal?.aborted) return;

    worker.mutexKey = params.mutexKey;
    worker.addJob(params.job);
    if (!worker.isRunning) {
      worker.run();
    }
  }

  get clusterId() {
    return this.#clusterId;
  }

  toJSON(): ReliableQueueClusterData {
    return {
      clusterId: this.#clusterId,
      workers: this.#workers.map((worker) => worker.toJSON()),
    };
  }
}
