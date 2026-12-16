import { logger } from "./logger";
import { ListenParamsDTO, PopMessageResponseDTO } from "./types";
import { ReliableQueueCluster } from "./worker";
import { setTimeout as sleep } from "timers/promises";
import { setMaxListeners } from "events";

export const JOB_TIMEOUT_CLEANUP_MS = 1000;

type ReliableQueueListenerParamsDTO<MessageType> = {
  config: ListenParamsDTO<MessageType>;
  cluster: ReliableQueueCluster;
  messagePopper: (signal: AbortSignal) => AsyncGenerator<PopMessageResponseDTO>;
  onInit: () => Promise<void>;
};

export class JobTimeoutError extends Error {
  constructor(readonly queueName: string, timeoutMilliseconds: number) {
    super(`Job on queue "${queueName}" timed out after ${timeoutMilliseconds} ms`);
    this.name = "JobTimeoutError";
  }
}

export class ReliableQueueListener<MessageType> {
  private readonly controller = new AbortController();
  private lastPopAt?: number;
  private listenerAlive = false;
  private restarts = 0;
  private backoff = 1000;

  constructor(
    private readonly params: ReliableQueueListenerParamsDTO<MessageType>
  ) {
    setMaxListeners(0, this.controller.signal);
  }

  get cluster() {
    return this.params.cluster;
  }

  get health() {
    return {
      lastPopAt: this.lastPopAt,
      listenerAlive: this.listenerAlive && !this.controller.signal.aborted,
      restarts: this.restarts,
    };
  }

  stop() {
    this.controller.abort();
    this.cluster.discardQueuedJobs();
  }

  logError(message: string, error: unknown) {
    const context = `${message} for queue "${this.params.config.queueName}"`;
    logger(context, error instanceof Error ? error.message : String(error));
    console.error(context, error);
  }

  async listen(): Promise<void> {
    const { signal } = this.controller;
    let initialize = true;

    while (!signal.aborted) {
      this.listenerAlive = true;
      try {
        if (initialize) {
          await this.params.onInit();
          initialize = false;
        }
        if (signal.aborted) return;

        await this.consume(signal);
        if (!signal.aborted) throw new Error("Message popper ended unexpectedly");
      } catch (error) {
        if (!signal.aborted) this.logError("Listener stopped consuming", error);
      } finally {
        this.listenerAlive = false;
      }

      if (signal.aborted) return;
      try {
        await sleep(this.backoff, undefined, { signal });
      } catch (error) {
        if (signal.aborted) return;
        throw error;
      }
      if (signal.aborted) return;
      this.restarts++;
      this.backoff = Math.min(this.backoff * 2, 30_000);
    }
  }

  private async runJob(message: MessageType): Promise<void> {
    const { config } = this.params;
    const { queueName, jobTimeoutMilliseconds, messageTimeoutMilliseconds } = config;
    const timeoutMs = jobTimeoutMilliseconds ?? messageTimeoutMilliseconds;
    const controller = new AbortController();
    if (!(timeoutMs > 0 && Number.isFinite(timeoutMs))) {
      return config.job({ message, signal: controller.signal });
    }

    let timer: ReturnType<typeof setTimeout> | undefined;
    const timeout = new Promise<never>((_, reject) => {
      const expire = () => {
        const error = new JobTimeoutError(queueName, timeoutMs);
        reject(error);
        controller.abort(error);
      };
      const startedAt = process.hrtime();
      const schedule = () => {
        const [seconds, nanoseconds] = process.hrtime(startedAt);
        const remaining = timeoutMs - (seconds * 1000 + nanoseconds / 1_000_000);
        if (remaining <= 0) expire();
        else timer = setTimeout(schedule, Math.min(Math.ceil(remaining), 2_147_483_647));
      };
      schedule();
    });

    try {
      const runningJob = Promise.resolve(config.job({ message, signal: controller.signal }))
        .catch((error) => {
          if (controller.signal.aborted) {
            this.logError("Job rejected after timeout", error);
          }
          throw error;
        });
      await Promise.race([runningJob, timeout]);
    } finally {
      clearTimeout(timer);
    }
  }

  private async handleFailure(
    error: unknown,
    message: string,
    ack: () => Promise<void>
  ) {
    const report = async () => {
      try {
        await this.params.config.errorHandler(
          error instanceof Error ? error : new Error(String(error)),
          message
        );
        return true;
      } catch (handlerError) {
        this.logError("Error handler failed", handlerError);
        return false;
      }
    };
    const acknowledge = async () => {
      try {
        await ack();
      } catch (ackError) {
        this.logError("Message acknowledgement failed", ackError);
      }
    };

    if (!(error instanceof JobTimeoutError)) {
      if (await report()) await acknowledge();
      return;
    }

    const controller = new AbortController();
    try {
      await Promise.race([
        Promise.all([report(), acknowledge()]),
        sleep(JOB_TIMEOUT_CLEANUP_MS, undefined, { signal: controller.signal }).then(() => {
          this.logError(`Job timeout cleanup exceeded ${JOB_TIMEOUT_CLEANUP_MS} ms`, error);
        }),
      ]);
    } finally {
      controller.abort();
    }
  }

  private async consume(signal: AbortSignal): Promise<void> {
    for await (const { ack, renew, isEmpty, message } of this.params.messagePopper(signal)) {
      if (signal.aborted) return;
      this.lastPopAt = Date.now();
      this.backoff = 1000;
      logger("Message received from queue", {
        queueName: this.params.config.queueName,
        message,
      });

      try {
        if (isEmpty) {
          logger("Queue empty", {
            queueName: this.params.config.queueName,
          });
          if (this.params.config.queueEmptyHandler)
            await this.params.config.queueEmptyHandler();
          await sleep(this.params.config.emptyQueueTimeoutMilliseconds, undefined, {
            signal,
          });
          continue;
        }

        const transformedMessage = this.params.config.transform
          ? await this.params.config.transform(message)
          : JSON.parse(message);

        const validated = this.params.config.validate
          ? await this.params.config.validate(transformedMessage)
          : true;

        if (!validated) {
          throw new Error("Message validation failed");
        }

        let mutexKey: string | undefined;

        if (this.params.config.getMutex) {
          mutexKey = await this.params.config.getMutex(transformedMessage);
        }

        const job = async () => {
          const renewed = await renew().catch((error: unknown) => {
            this.logError("Message visibility renewal failed", error);
          });
          if (renewed === undefined || signal.aborted) return;
          if (!renewed) {
            const { queueName } = this.params.config;
            const reason = "Job skipped after losing its ACK entry";
            logger(reason, { queueName });
            console.warn(`[${queueName}] ${reason}`);
            return;
          }
          const { queueName, messageTimeoutMilliseconds } = this.params.config;
          const interval = Math.max(1, Math.min(messageTimeoutMilliseconds / 2, 2_147_483_647));
          let renewal: Promise<void> | undefined;
          const stopHeartbeat = () => {
            clearInterval(heartbeat);
            signal.removeEventListener("abort", stopHeartbeat);
          };
          const heartbeat = setInterval(() => {
            if (renewal) return;
            renewal = renew().then((kept) => {
              if (kept || signal.aborted) return;
              console.warn(`[${queueName}] Running job lost its ACK entry`);
              stopHeartbeat();
            }).catch((error: unknown) => {
              if (!signal.aborted) this.logError("Message visibility renewal failed", error);
            }).finally(() => { renewal = undefined; });
          }, interval);
          signal.addEventListener("abort", stopHeartbeat, { once: true });
          const acknowledge = async () => {
            // Renewals replace the ACK entry. Remove the latest value.
            await renewal;
            await ack();
          };
          try {
            logger("Job started", {
              queueName: this.params.config.queueName,
              message: transformedMessage,
            });
            try {
              await this.runJob(transformedMessage);
            } finally {
              stopHeartbeat();
            }
            await acknowledge();
          } catch (e) {
            logger("Job failed", {
              queueName: this.params.config.queueName,
              message: transformedMessage,
              error: e,
            });
            await this.handleFailure(e, message, acknowledge);
          }
        };

        logger("Adding job to cluster", {
          queueName: this.params.config.queueName,
          message: transformedMessage,
        });

        await this.cluster.addJob({
          job,
          mutexKey,
          signal,
        });
        // Without getMutex, capacity can be checked before the next Redis pop.
        if (!this.params.config.getMutex) {
          await this.cluster.waitForUnkeyedWorker(signal);
        }
      } catch (e) {
        if (signal.aborted) return;
        await this.handleFailure(e, message, ack);
      }
    }
  }
}
