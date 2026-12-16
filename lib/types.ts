import { ReliableQueueWorkerData } from "./worker";

export type CreateReliableQueueDTO = {
  url: string;
  leftPush: boolean;
  password?: string;
  listExpirationInMinutes: number;
  /** Maximum number of ACK entries per Redis queue. Defaults to 1000. */
  ackListLimit?: number;
};

export type PushMessageParamsDTO = {
  queueName: string;
  message: string;
};

export type PopMessageResponseDTO = {
  message: string;
  ack: () => Promise<void>;
  renew: () => Promise<boolean>;
  isEmpty: boolean;
};

export type ListenJobParamsDTO<MessageType> = {
  message: MessageType;
  signal: AbortSignal;
};

export type ListenParamsDTO<MessageType> = {
  queueName: string;
  workers: number;
  /**
   * Max jobs held in memory per worker on top of the one being processed.
   * Acts as backpressure: once every worker's queue is full the listener stops
   * pulling messages from Redis instead of buffering them in the process.
   * Defaults to 1.
   */
  maxQueuedJobsPerWorker?: number;
  emptyQueueTimeoutMilliseconds: number;
  queueListenDebounceMilliseconds?: number;
  messageTimeoutMilliseconds: number;
  /** Defaults to messageTimeoutMilliseconds. Use 0 to disable. */
  jobTimeoutMilliseconds?: number;
  job: (params: ListenJobParamsDTO<MessageType>) => Promise<void>;
  errorHandler: (error: Error, message: string) => Promise<void>;
  transform?: (message: string) => Promise<MessageType>;
  validate?: (message: MessageType) => Promise<boolean>;
  queueEmptyHandler?: () => Promise<void>;
  getMutex?: (message: MessageType) => string | undefined | Promise<string | undefined>;
};

export type MetricsQueueDTO = {
  name: string;
  size: number;
  workers: ReliableQueueWorkerData[];
  workersRunning: number;
  workersLength: number;
  queuedUnkeyedJobs?: number;
  waitingAck: number;
  /** Epoch milliseconds of the last successful pop, including empty polls. */
  lastPopAt?: number;
  /** True while the listener is running outside restart backoff. */
  listenerAlive?: boolean;
  restarts?: number;
};

export type MetricsDTO = {
  redis: {
    connected: boolean;
  };
  queues: MetricsQueueDTO[];
};
