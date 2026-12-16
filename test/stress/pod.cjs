const { setTimeout: sleep } = require("node:timers/promises");

const { ReliableQueue, JobTimeoutError } = require(process.env.QUEUE_MODULE);
const { name, workers, lease, jobTimeout, mutex, idle, delay, stuck, trace, legacy } =
  JSON.parse(process.env.SCENARIO);
const queue = new ReliableQueue({
  url: process.env.STRESS_REDIS_URL,
  leftPush: true,
  listExpirationInMinutes: 60,
});
let retained = 0;
let peakJobs = 0;
let peakRss = 0;

const send = (event, fields = {}) => process.connected && process.send({
  event, time: Number(process.hrtime.bigint() / 1000n), epoch: Date.now(), ...fields,
});
const run = async () => {
  const client = await queue.getRedisCLI();
  await client.clientSetName(`stress:${process.pid}`);
  queue.listen({
    queueName: name,
    workers,
    emptyQueueTimeoutMilliseconds: idle ?? 10,
    messageTimeoutMilliseconds: lease,
    jobTimeoutMilliseconds: jobTimeout,
    maxQueuedJobsPerWorker: 1,
    ...(mutex && { getMutex: (message) => message.mutex }),
    transform: async (raw) => {
      const message = JSON.parse(raw);
      peakJobs = Math.max(peakJobs, ++retained);
      if (trace) send("pop", { id: message.id });
      return message;
    },
    job: async ({ message }) => {
      send("start", { id: message.id, mutex: message.mutex });
      if (stuck && message.id === 0) await new Promise(() => {});
      await sleep(delay ?? (message.id * 17 % 51));
      retained--;
      send("finish", { id: message.id, mutex: message.mutex });
    },
    errorHandler: async (error, raw) => {
      retained--;
      send("jobError", {
        id: JSON.parse(raw).id,
        timeout: JobTimeoutError && error instanceof JobTimeoutError,
        error: error.message,
      });
    },
  });
  let reading = false;
  const report = setInterval(async () => {
    const rss = process.memoryUsage.rss();
    peakRss = Math.max(peakRss, rss, process.resourceUsage().maxRSS * 1024);
    if (reading) return;
    reading = true;
    try {
      const metrics = await queue.metrics();
      send("metrics", { rss, peakRss, peakJobs, queue: metrics.queues[0] });
    } catch (error) {
      send("metricsError", { error: error.message });
    } finally {
      reading = false;
    }
  }, 100);
  process.on("message", async (message) => {
    if (message !== "stop") return;
    clearInterval(report);
    if (!legacy) await queue.close();
    send("stopped", { peakJobs, peakRss });
    process.disconnect();
    if (legacy) process.exit(0);
  });
  send("ready");
};

run().catch((error) => {
  send("fatal", { error: error.stack });
  process.exitCode = 1;
  process.disconnect();
});
