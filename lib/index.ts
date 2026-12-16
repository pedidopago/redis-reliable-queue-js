import { RedisClientType } from "redis";
import { createRedisClient, forceRedisDisconnect } from "./redis-client";
import { luaScript, renewAck } from "./lua-script";
import { setTimeout } from "timers/promises";
import { ReliableQueueCluster } from "./worker";
import { JOB_TIMEOUT_CLEANUP_MS, ReliableQueueListener } from "./listener";
import { logger } from "./logger";
import {
  CreateReliableQueueDTO,
  ListenParamsDTO,
  MetricsDTO,
  PopMessageResponseDTO,
  PushMessageParamsDTO,
} from "./types";

export { JobTimeoutError } from "./listener";

const restoreAck = `
  local entries = redis.call("LRANGE", KEYS[2], 0, -1)
  local now = tonumber(ARGV[1])
  for i = #entries, 1, -1 do
    local entry = entries[i]
    local separator = string.find(entry, "|", 1, true)
    local expires = separator and tonumber(string.sub(entry, 1, separator - 1))
    if expires and expires < now then
      redis.call(ARGV[2], KEYS[1], string.sub(entry, separator + 1))
      redis.call("LREM", KEYS[2], -1, entry)
    end
  end
`;

export class ReliableQueue {
  #redisCli?: RedisClientType<any, any, any>;
  #redisConnecting?: Promise<unknown>;
  #closed = false;
  #closing?: Promise<void>;
  #ackSuffix = "-ack";
  #listeners: Map<string, ReliableQueueListener<any>> = new Map<
    string,
    ReliableQueueListener<any>
  >();
  #listExpirationInMinutes: number;
  #ackListLimit: number;

  private async redisCliRef(): Promise<RedisClientType<any, any, any>> {
    if (this.#closed) throw new Error("ReliableQueue is closed");

    if (!this.#redisConnecting && !this.#redisCli?.isOpen) {
      const cli = this.createRedisClient();
      this.#redisCli = cli;
      this.#redisConnecting = cli.connect().finally(() => {
        this.#redisConnecting = undefined;
      });
    }
    await this.#redisConnecting;
    if (this.#closed) throw new Error("ReliableQueue is closed");
    if (!this.#redisCli?.isOpen) throw new Error("Redis client is not open");
    return this.#redisCli;
  }

  private createRedisClient() {
    const cli = createRedisClient({
      url: this.config.url,
      password: this.config.password,
      socket: { connectTimeout: 1000 },
    });

    cli.on("connect", () => {
      logger("Redis connecting");
    });

    cli.on("error", (err) => {
      logger("Redis error", { err });
    });

    cli.on("ready", () => {
      logger("Redis connected");
    });

    cli.on("end", () => {
      logger("Redis disconnected");
    });

    cli.on("reconnecting", () => {
      logger("Redis reconnecting");
    });

    cli.on("close", () => {
      logger("Redis closed");
    });

    return cli;
  }

  constructor(private readonly config: CreateReliableQueueDTO) {
    this.#ackListLimit = config.ackListLimit ?? 1000;
    if (!Number.isSafeInteger(this.#ackListLimit) || this.#ackListLimit < 1) {
      throw new Error("ackListLimit must be a positive safe integer");
    }
    this.#listExpirationInMinutes = Number(
      (config.listExpirationInMinutes * 60).toFixed()
    );
  }

  private async moveAckToPrimaryQueue(queueName: string) {
    const cli = await this.redisCliRef();
    await cli.eval(restoreAck, {
      keys: [queueName, queueName + this.#ackSuffix],
      arguments: [Date.now().toString(), this.config.leftPush ? "RPUSH" : "LPUSH"],
    });
  }

  private async *popMessage(
    params: ListenParamsDTO<any>,
    signal: AbortSignal
  ): AsyncGenerator<PopMessageResponseDTO> {
    const { queueName } = params;

    const ackList = params.queueName + this.#ackSuffix;

    const cli = await this.redisCliRef();
    while (!signal.aborted) {
      if (!cli.isReady) throw new Error("Redis client is not ready");

      // These timestamps MUST be recomputed on every iteration. If hoisted out
      // of the loop they freeze at process start, so `now` never advances and
      // the message-timeout window never moves — which makes the Lua ACK
      // recovery treat in-flight messages as perpetually (un)expired and
      // reprocess them, snowballing the memory pressure above.
      const nowInMilliseconds = new Date().getTime();
      const expireTime = (
        nowInMilliseconds + params.messageTimeoutMilliseconds
      ).toFixed();

      const popCommand = this.config.leftPush ? "rpop" : "lpop";
      const ackListExpireTime = this.#listExpirationInMinutes.toString();

      const result = await cli.eval(luaScript, {
        keys: [
          queueName,
          ackList,
          nowInMilliseconds.toString(),
          expireTime,
          ackListExpireTime,
          popCommand,
          this.#ackListLimit.toString(),
        ],
      });

      if (result) {
        const message = String(result);
        const jobTimeout = params.jobTimeoutMilliseconds ?? params.messageTimeoutMilliseconds;
        const cleanupMargin = jobTimeout > 0 && jobTimeout <= params.messageTimeoutMilliseconds
          ? JOB_TIMEOUT_CLEANUP_MS
          : 0;
        let ackEntry = expireTime + "|" + message;
        yield {
          message,
          renew: async () => {
            const expiresAt = (
              Date.now() + params.messageTimeoutMilliseconds + cleanupMargin
            ).toFixed();
            const renewed = await cli.eval(renewAck, {
              keys: [ackList],
              arguments: [ackEntry, expiresAt + "|" + message, ackListExpireTime],
            });
            if (typeof renewed !== "string") return false;
            ackEntry = renewed;
            return true;
          },
          ack: async () => {
            await cli.lRem(ackList, 1, ackEntry);
          },
          isEmpty: false,
        };
        await new Promise((r) => setImmediate(r));
        continue;
      }

      yield {
        isEmpty: true,
        message: "",
        renew: async () => false,
        ack: async () => {},
      };
    }
  }

  async metrics(): Promise<MetricsDTO> {
    const cli = await this.redisCliRef();
    const queues = this.#listeners;

    const metrics: MetricsDTO = {
      redis: {
        connected: cli.isOpen,
      },
      queues: [],
    };

    for (const [queueName, listener] of queues) {
      const size = await cli.lLen(queueName);
      const ackList = queueName + this.#ackSuffix;
      const waitingAck = await cli.lLen(ackList);
      const { workers, queuedUnkeyedJobs } = listener.cluster.toJSON();
      const runningWorkers = workers.filter((w) => w.isRunning);

      metrics.queues.push({
        name: queueName,
        size,
        workers: runningWorkers,
        workersRunning: runningWorkers.length,
        workersLength: workers.length,
        queuedUnkeyedJobs,
        waitingAck,
        ...listener.health,
      });
    }

    return metrics;
  }

  async getRedisCLI() {
    return this.redisCliRef();
  }

  async pushMessage(params: PushMessageParamsDTO) {
    const { queueName, message } = params;
    const cli = await this.redisCliRef();

    if (this.config.leftPush) {
      await cli.lPush(queueName, message);
    } else {
      await cli.rPush(queueName, message);
    }
  }

  listen<MessageType>(params: ListenParamsDTO<MessageType>): void {
    if (this.#closed) throw new Error("ReliableQueue is closed");
    if (this.#listeners.has(params.queueName)) {
      throw new Error(`Already listening ${params.queueName}`);
    }

    const maxQueuedJobsPerWorker = Math.max(
      1,
      Math.ceil(params.maxQueuedJobsPerWorker ?? 1)
    );
    if (Math.ceil(params.workers) * (1 + maxQueuedJobsPerWorker) > this.#ackListLimit) {
      throw new Error(
        `Queue "${params.queueName}": workers * (1 + maxQueuedJobsPerWorker) ` +
          `must not exceed the Redis ACK list limit of ${this.#ackListLimit}`
      );
    }

    logger(`Listening ${params.queueName}`);

    const cluster = new ReliableQueueCluster({
      clusterId: params.queueName,
      maxWorkers: params.workers,
      maxQueuedJobsPerWorker,
    });

    logger(`Starting ${params.workers} workers for ${params.queueName}`);
    logger(`Starting listener for ${params.queueName}`);

    const listener = new ReliableQueueListener<MessageType>({
      cluster,
      config: params,
      messagePopper: (signal) => this.popMessage(params, signal),
      onInit: async () => {
        logger(`Listener initialized for ${params.queueName}`);
        await this.moveAckToPrimaryQueue(params.queueName);
      },
    });

    logger(`Listener started for ${params.queueName}`);
    logger(`Workers started for ${params.queueName}`);

    logger(`Adding listener to HashMap for ${params.queueName}`);
    this.#listeners.set(params.queueName, listener);
    logger(`Listener added to HashMap for ${params.queueName}`);

    logger(`Listening ${params.queueName}`);

    void listener.listen().catch((error) => {
      listener.logError("Listener supervisor failed", error);
    });
  }

  async getLock(params: { key: string; expireTimeSeconds: number }) {
    const cli = await this.redisCliRef();

    while (true) {
      const getLock = await cli.set(params.key, "1", {
        EX: params.expireTimeSeconds,
        NX: true,
      });

      if (getLock) break;

      await setTimeout(100);
    }

    return true;
  }

  async releaseLock(params: { key: string }) {
    const cli = await this.redisCliRef();
    await cli.del(params.key);
  }

  close() {
    this.#closed = true;
    return (this.#closing ??= this.disconnectRedis());
  }

  private async disconnectRedis() {
    for (const listener of this.#listeners.values()) listener.stop();
    const cli = this.#redisCli;
    const connecting = this.#redisConnecting;
    const deadline = new AbortController();
    try {
      await Promise.race([
        Promise.all([
          cli?.isOpen ? cli.disconnect() : undefined,
          connecting?.catch(() => {}),
        ]),
        setTimeout(5000, undefined, { signal: deadline.signal }).then(() => {
          if (cli) forceRedisDisconnect(cli);
          logger("Redis close exceeded 5000 ms");
        }),
      ]);
    } finally {
      deadline.abort();
    }
  }
}
