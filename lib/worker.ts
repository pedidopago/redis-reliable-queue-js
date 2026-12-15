import { EventEmitter } from "events";
import { logger } from "./logger";

type ReliableQueueWorkerParamsDTO = {
  id: string;
  mutexKey?: string;
  eventEmitter: EventEmitter;
  nextUnkeyedJob: () => Function | undefined;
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
  #nextUnkeyedJob: ReliableQueueWorkerParamsDTO["nextUnkeyedJob"];

  constructor(params: ReliableQueueWorkerParamsDTO) {
    this.#id = params.id;
    this.#mutexKey = params.mutexKey;
    this.#eventEmitter = params.eventEmitter;
    this.#nextUnkeyedJob = params.nextUnkeyedJob;
  }

  private getJob(): Function | undefined {
    const job = this.#jobs.shift();
    if (job) return job;
    this.#mutexKey = undefined;
    return this.#nextUnkeyedJob();
  }

  run() {
    new Promise<void>(async (resolve) => {
      this.#isRunning = true;
      while (true) {
        const job = this.getJob();
        if (!job) break;
        // Moving a queued job into execution frees a queue slot.
        this.#eventEmitter.emit("worker-progress", this.#id);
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

  discardQueuedJobs() {
    this.#jobs.length = 0;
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
  maxQueuedJobsPerWorker: number;
};

type AddJobParamsDTO = {
  job: Function;
  mutexKey?: string;
  signal?: AbortSignal;
};

type ReliableQueueClusterData = {
  clusterId: string;
  workers: ReliableQueueWorkerData[];
  queuedUnkeyedJobs: number;
};
export class ReliableQueueCluster {
  #clusterId: string;
  #workers: ReliableQueueWorker[] = [];
  #unkeyedJobs: Function[] = [];
  #eventEmitter: EventEmitter;
  #maxQueuedJobsPerWorker: number;

  constructor(params: ReliableQueueClusterParamsDTO) {
    this.#clusterId = params.clusterId;
    this.#eventEmitter = new EventEmitter();
    // How many jobs a single worker may hold queued (on top of the one it is
    // running). This is the memory backpressure knob: past this point
    // the listener waits for a slot instead of piling jobs in memory, which stops
    // the listener from draining the whole Redis list into the process.
    this.#maxQueuedJobsPerWorker = params.maxQueuedJobsPerWorker;
    // Waiters register one listener per wait; with many workers we can briefly
    // exceed Node's default of 10. Lift the cap to avoid a false-positive leak
    // warning (listeners are always removed after firing).
    this.#eventEmitter.setMaxListeners(0);

    for (let i = 0; i < params.maxWorkers; i++) {
      this.#workers.push(
        new ReliableQueueWorker({
          id: i.toString(),
          eventEmitter: this.#eventEmitter,
          nextUnkeyedJob: () => this.#unkeyedJobs.shift(),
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

  private findAvailableWorker(mutexKey?: string): ReliableQueueWorker | undefined {
    // Jobs sharing a mutex must wait for the worker that owns it.
    if (mutexKey !== undefined) {
      const workerWithMutex = this.#workers.find(
        (worker) => worker.mutexKey === mutexKey
      );
      if (workerWithMutex) {
        return workerWithMutex.queuedJobs < this.#maxQueuedJobsPerWorker
          ? workerWithMutex
          : undefined;
      }
    }

    return this.#workers.find((worker) => !worker.isRunning);
  }

  private hasQueueSlot() {
    const keyedJobs = this.#workers.reduce((total, worker) => total + worker.queuedJobs, 0);
    return this.#unkeyedJobs.length + keyedJobs <
      this.#workers.length * this.#maxQueuedJobsPerWorker;
  }

  async waitForUnkeyedWorker(signal: AbortSignal): Promise<void> {
    while (!signal.aborted && !this.hasQueueSlot()) {
      await this.waitForWorkerSlot(signal);
    }
  }

  discardQueuedJobs() {
    this.#unkeyedJobs.length = 0;
    for (const worker of this.#workers) worker.discardQueuedJobs();
  }

  async addJob(params: AddJobParamsDTO) {
    logger("Adding job to cluster", {
      clusterId: this.#clusterId,
      mutexKey: params.mutexKey,
    });

    while (!params.signal?.aborted) {
      const worker = this.findAvailableWorker(params.mutexKey);
      if (params.mutexKey === undefined && (worker || this.hasQueueSlot())) {
        this.#unkeyedJobs.push(params.job);
        worker?.run();
        return;
      }
      if (worker && (!worker.isRunning || this.hasQueueSlot())) {
        worker.addJob(params.job);
        if (!worker.isRunning) {
          worker.mutexKey = params.mutexKey;
          worker.run();
        }
        return;
      }
      await this.waitForWorkerSlot(params.signal);
    }
  }

  get clusterId() {
    return this.#clusterId;
  }

  toJSON(): ReliableQueueClusterData {
    return {
      clusterId: this.#clusterId,
      workers: this.#workers.map((worker) => worker.toJSON()),
      queuedUnkeyedJobs: this.#unkeyedJobs.length,
    };
  }
}
