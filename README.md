# redis-reliable-queue
<a href="https://github.com/pedidopago/redis-reliable-queue-go">![go](https://img.shields.io/badge/go-1.18-blue)</a>
<a href="https://github.com/pedidopago/redis-reliable-queue-js">![node-ts](https://img.shields.io/badge/node-14%2B-yellow)</a>

A Node.js module that implements a reliable queue that uses Redis for the backend.
It uses the RPOPLPUSH pattern:
https://redis.io/commands/rpoplpush#pattern-reliable-queue

References:
https://blog.tuleap.org/how-we-replaced-rabbitmq-redis

## Installation 
```sh
# with npm:
npm install @pedidopago/redis-reliable-queue --save

# with yarn:
yarn add @pedidopago/redis-reliable-queue
```

## Usage
```typescript
import { ReliableQueue, Listener, Message } from '@pedidopago/redis-reliable-queue';
// import { ClientOpts } from 'redis';
// ...
type MyMessagePayload interface {
    order_id : string;
}
// create a queue with exis
const rq = ReliableQueue.newWithRedisOpts<MyMessagePayload>("queuename", 6379,"redis-host.pedidopago.com.br");
// send a message:
await rq.pushMessage("topic", {order_id: "FFABE9"});
// listen for messages:
const listener = await rq.listen("worker-id");
// the worker ID is used to retrieve messages if the service crashes while reading messages.

// to wait until a message is received:
const [message, finalizemsg] = await listener.waitForMessage();
// the message is of type Message<MyMessagePayload> in this case
console.log(message.topic); // string -> "topic"
console.log(message.content); // MyMessagePayload {order_id: "FFABE9"}
await finalizemsg(); // you must run this after you did something with msg successfully
// failing to run "finalizemsg" will persist the message, so it will be received
// again once you instantiate rq.listen("id") after a restart
```

### Worker queue limit

Set `maxQueuedJobsPerWorker` in the options passed to `rq.listen()` to control
how many jobs each worker can queue in memory while it runs one job. The default
is `1`, and values below `1` are treated as `1`. The limit applies to jobs
with and without a mutex. With a configured limit of `N`, the workers hold
approximately `workers × (1 + N)` jobs in memory at most. Without `getMutex`,
the listener waits for a worker slot before pulling another message from Redis.
With `getMutex`, the listener may hold one additional message while it waits
for the worker that can take its mutex key.

When assigning a job without a mutex, the listener prefers an idle worker.
Once queued on a busy worker, the job waits for that worker even if another
worker becomes idle. Time spent waiting in the worker's queue counts toward
the Redis visibility window (`messageTimeoutMilliseconds`), which starts when
the message is popped. Set `messageTimeoutMilliseconds` to at least
`(1 + N) ×` the duration in milliseconds of your slowest job.

`rq.listen()` throws if `workers × (1 + maxQueuedJobsPerWorker)` exceeds the
Redis ACK list limit of 1,000. The check uses the effective queue limit and
rounds fractional counts up to match the number of jobs the workers can hold.
The check applies to each listener's configuration. The Redis ACK list is
shared by all processes and pods listening to the same queue, so size their
combined capacity to fit within 1,000 ACK entries.

## Changelog

### 2.5.0

- Listeners resume automatically after consumption fails. The retry delay grows
  from 1 to 30 seconds and resets after a successful poll. Call `await rq.close()`
  to stop polling, cancel pending restarts, and discard jobs still waiting in
  worker queues. Their ACK entries stay in Redis for the next listener to recover.
- A running job times out after `jobTimeoutMilliseconds`, which defaults to
  `messageTimeoutMilliseconds`. Set it to `0` to disable the job timeout and
  keep Redis visibility-timeout redelivery. On timeout, the library aborts the
  job's `signal`, reports a `JobTimeoutError` to `errorHandler`, then attempts
  ACK and releases the worker. Pass `signal` to abort-aware I/O for cooperative
  cancellation. The Redis visibility window starts at pop time, so a message
  may become eligible for redelivery before the job deadline.
  If the error handler or ACK remains pending, the worker is released after a
  one-second cleanup window. The mutex ordering guarantee applies until the
  job times out. A timed-out job that ignores its signal can overlap with a
  later job using the same mutex key. Set the job timeout to `0` when strict
  ordering must hold until each handler finishes.
- `metrics().queues` includes `lastPopAt` (epoch milliseconds of the last
  successful Redis pop, even on an empty queue), `listenerAlive` (whether the
  listener is running outside restart backoff), and `restarts` (the number of
  restarts). `lastPopAt` is absent until the first successful poll.
- `maxQueuedJobsPerWorker` also limits waiting jobs for listeners without a
  mutex. The listener prefers an idle worker when assigning a job. Once queued
  on a busy worker, the job waits for that worker even if another becomes idle.
  That wait counts toward `messageTimeoutMilliseconds`. Set it to at least
  `(1 + N) ×` the duration in milliseconds of your slowest job, where `N` is
  the per-worker queue limit. The 1,000-entry ACK limit is shared across all
  processes and pods listening to the same queue.

For a liveness check, set a deadline for collecting Redis metrics and allow a
grace period on startup. Choose a threshold that accounts for the empty poll
interval, expected processing delays and the restart backoff.

```typescript
const { queues } = await rq.metrics();
const staleQueues = queues.filter(
  ({ listenerAlive, lastPopAt }) =>
    listenerAlive !== true ||
    lastPopAt === undefined ||
    Date.now() - lastPopAt > 60_000
);
```

## Test

Setup the ".env" (optional):
```sh
#.env
REDIS_HOST=192.168.X.Y
REDIS_PORT=6379
TEST_QUEUE=sometestqueue
```

Run:
```sh
npm run test
```
