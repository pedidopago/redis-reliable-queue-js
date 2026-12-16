import { JobTimeoutError, ReliableQueueListener } from "../lib/listener";
import { ReliableQueueCluster } from "../lib/worker";

it("waits for the configured deadline beyond Node's maximum timer delay", async () => {
  jest.useFakeTimers();
  const maxDelay = 2_147_483_647;
  let signal: AbortSignal | undefined;
  const listener = new ReliableQueueListener({
    cluster: new ReliableQueueCluster({
      clusterId: "long-timeout",
      maxWorkers: 1,
      maxQueuedJobsPerWorker: 1,
    }),
    onInit: async () => {},
    messagePopper: async function* () {},
    config: {
      queueName: "long-timeout",
      workers: 1,
      messageTimeoutMilliseconds: maxDelay + 50,
      emptyQueueTimeoutMilliseconds: 20,
      errorHandler: async () => {},
      job: async (params) => {
        signal = params.signal;
        await new Promise(() => {});
      },
    },
  });

  try {
    const result = listener["runJob"](null).catch((error: unknown) => error);
    jest.advanceTimersByTime(maxDelay + 49);
    expect(signal?.aborted).toBe(false);
    jest.advanceTimersByTime(1);
    expect(signal?.aborted).toBe(true);
    expect(await result).toBeInstanceOf(JobTimeoutError);
  } finally {
    jest.useRealTimers();
  }
});
