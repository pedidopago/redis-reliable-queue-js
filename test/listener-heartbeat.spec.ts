import { ReliableQueueListener } from "../lib/listener";
import { ListenParamsDTO } from "../lib/types";
import { ReliableQueueCluster } from "../lib/worker";

const heartbeatMs = 50;

function deferred<T>() {
  let resolve!: (value: T) => void;
  let reject!: (reason: Error) => void;
  const promise = new Promise<T>((done, fail) => {
    resolve = done;
    reject = fail;
  });
  return { promise, resolve, reject };
}

describe("listener heartbeat", () => {
  let listener: ReliableQueueListener<string>;
  let listening: Promise<void>;
  let renew: jest.Mock<Promise<boolean>, []>;
  let ack: jest.Mock<Promise<void>, []>;
  let job: ReturnType<typeof deferred<void>>;

  async function start(errorHandler: ListenParamsDTO<string>["errorHandler"] = jest.fn()) {
    listener = new ReliableQueueListener({
      cluster: new ReliableQueueCluster({
        clusterId: "heartbeat",
        maxWorkers: 1,
        maxQueuedJobsPerWorker: 1,
      }),
      onInit: async () => {},
      messagePopper: async function* (signal) {
        yield { message: '"message"', isEmpty: false, renew, ack };
        if (!signal.aborted) {
          await new Promise<void>((resolve) => {
            signal.addEventListener("abort", () => resolve(), { once: true });
          });
        }
      },
      config: {
        queueName: "heartbeat",
        workers: 1,
        messageTimeoutMilliseconds: 2 * heartbeatMs,
        emptyQueueTimeoutMilliseconds: heartbeatMs,
        jobTimeoutMilliseconds: 0,
        job: () => job.promise,
        errorHandler,
      },
    });
    listening = listener.listen();
    await jest.advanceTimersByTimeAsync(0);
    expect(renew).toHaveBeenCalledTimes(1);
  }

  beforeEach(() => {
    jest.useFakeTimers();
    renew = jest.fn().mockResolvedValue(true);
    ack = jest.fn().mockResolvedValue(undefined);
    job = deferred<void>();
  });

  afterEach(async () => {
    listener.stop();
    job.resolve();
    await listening;
    jest.useRealTimers();
    jest.restoreAllMocks();
  });

  it("waits for the pending renew and acknowledges the updated entry", async () => {
    let ackEntry = "initial";
    const acknowledgeEntry = jest.fn();
    ack.mockImplementation(async () => { acknowledgeEntry(ackEntry); });
    const renewal = deferred<void>();
    await start();
    renew.mockImplementationOnce(async () => {
      await renewal.promise;
      ackEntry = "renewed";
      return true;
    });
    await jest.advanceTimersByTimeAsync(heartbeatMs);
    expect(renew).toHaveBeenCalledTimes(2);

    job.resolve();
    await jest.advanceTimersByTimeAsync(2 * heartbeatMs);
    expect(ack).not.toHaveBeenCalled();
    expect(renew).toHaveBeenCalledTimes(2);

    renewal.resolve();
    await jest.advanceTimersByTimeAsync(2 * heartbeatMs);
    expect(acknowledgeEntry.mock.calls).toEqual([["renewed"]]);
    expect(renew).toHaveBeenCalledTimes(2);
  });

  it("warns and stops renewing when the running job loses its ACK entry", async () => {
    const warn = jest.spyOn(console, "warn").mockImplementation(() => {});
    await start();
    renew.mockResolvedValueOnce(false);
    await jest.advanceTimersByTimeAsync(3 * heartbeatMs);
    expect(warn.mock.calls).toEqual([["[heartbeat] Running job lost its ACK entry"]]);
    expect(renew).toHaveBeenCalledTimes(2);
    expect(ack).not.toHaveBeenCalled();

    job.resolve();
    await jest.advanceTimersByTimeAsync(2 * heartbeatMs);
    expect(ack).toHaveBeenCalledTimes(1);
    expect(renew).toHaveBeenCalledTimes(2);
  });

  it("stops renewing when stop aborts the listener during a job", async () => {
    await start();
    await jest.advanceTimersByTimeAsync(heartbeatMs);
    expect(renew).toHaveBeenCalledTimes(2);

    listener.stop();
    await listening;
    await jest.advanceTimersByTimeAsync(3 * heartbeatMs);
    expect(renew).toHaveBeenCalledTimes(2);
    expect(ack).not.toHaveBeenCalled();

    job.resolve();
    await jest.advanceTimersByTimeAsync(0);
    expect(ack).toHaveBeenCalledTimes(1);
  });

  it("keeps renewing during a slow error handler and quiesces before ack", async () => {
    const reporting = deferred<void>();
    const acknowledging = deferred<void>();
    const errorHandler = jest.fn(() => reporting.promise);
    ack.mockReturnValue(acknowledging.promise);
    await start(errorHandler);

    const failure = new Error("job failed");
    job.reject(failure);
    await jest.advanceTimersByTimeAsync(3 * heartbeatMs);
    expect(errorHandler.mock.calls).toEqual([[failure, '"message"']]);
    expect(renew).toHaveBeenCalledTimes(4);
    expect(ack).not.toHaveBeenCalled();

    reporting.resolve();
    await jest.advanceTimersByTimeAsync(2 * heartbeatMs);
    expect(ack).toHaveBeenCalledTimes(1);
    expect(renew).toHaveBeenCalledTimes(4);

    acknowledging.resolve();
    await jest.advanceTimersByTimeAsync(2 * heartbeatMs);
    expect(renew).toHaveBeenCalledTimes(4);
    expect(jest.getTimerCount()).toBe(0);
  });
});
