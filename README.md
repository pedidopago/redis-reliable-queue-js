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
how many jobs can wait in memory while workers run other jobs. The default
is `1`, and values below `1` are treated as `1`. With a configured limit of
`N`, at most `workers × N` jobs wait in memory across the worker queues and
the shared FIFO for jobs without a mutex. The next available worker takes
the next shared job. Jobs with a mutex key keep their order on the worker
that owns the key. That worker drains its mutex queue before taking shared
jobs. When `getMutex` is configured, the listener may hold one additional
message while it waits for the worker that can take its key.

Redis reserves the message in the ACK list on pop. At job start, the worker
renews that reservation for `messageTimeoutMilliseconds` and resets the ACK
list TTL to `listExpirationInMinutes`. The reservation is renewed about
twice per visibility window while the job runs, including when its timeout
is longer than the visibility window or disabled. Jobs that time out within
the visibility window get an extra second for timeout cleanup.
If the ACK entry is missing at job start, the worker skips the queued copy
and logs a warning. If a running job loses its ACK, it logs a warning and
the callback keeps running. Use the same visibility timeout across consumers.
On startup, listeners restore only expired ACK entries. After a crash, a
message can be retried only after its Redis visibility deadline.

Set `ackListLimit` on the `ReliableQueue` constructor to configure the Redis
ACK list limit. It defaults to `1000`. A full ACK list pauses pops from the
main queue while expired reservations remain eligible for recovery. In
`metrics().queues`, `waitingAck >= ackListLimit` with `size > 0` indicates that
the ACK limit is pausing consumption. The pop returns empty and `lastPopAt`
keeps advancing.
**When upgrading from 2.4.2**, `rq.listen()` now throws if its effective
`workers × (1 + maxQueuedJobsPerWorker)` exceeds `ackListLimit`. Version 2.4.2
accepted these configurations but could silently discard ACK entries when
trimming the list. During a rolling upgrade, fit `workers` and
`maxQueuedJobsPerWorker` within the limit. Raise `ackListLimit` above `1001` only
after all consumers of the queue are on 2.5, because 2.4 consumers still run
`LTRIM 0 1000`. Size the limit for the sum of all
consumers of the same queue across processes and pods, including any extra message
held while waiting for a mutex. Use the same limit across those consumers.

### Known limitations

- After a crash, a waiting job can be recovered before a previously running job with the same mutex key.
- `close()` can remain pending if Redis accepts the TCP connection and never responds to `AUTH`.

## Changelog

### 2.5.0

- Listeners resume automatically after consumption fails. The retry delay grows
  from 1 to 30 seconds and resets after a successful poll. Call `await rq.close()`
  to stop polling, cancel pending restarts, and discard jobs still waiting in
  worker queues. Their ACK entries stay in Redis for the next listener to recover.
  Concurrent calls share the same promise and wait for Redis connections,
  including the isolated pool, to close. If a caller manually disconnects the
  Redis client while the queue is open, subsequent operations share a replacement
  connection.
- A running job times out after `jobTimeoutMilliseconds`, which defaults to
  `messageTimeoutMilliseconds`. Set it to `0` to disable the job timeout.
  On timeout, the library aborts the
  job's `signal`, reports a `JobTimeoutError` to `errorHandler`, then attempts
  ACK and releases the worker. Pass `signal` to abort-aware I/O for cooperative
  cancellation. The Redis visibility window is renewed during execution. Long job
  timeouts are scheduled in stages up to the configured deadline.
  If the error handler or ACK remains pending, the worker is released after a
  one-second cleanup window. The mutex ordering guarantee applies until the
  job times out. A timed-out job that ignores its signal can overlap with a
  later job using the same mutex key. Set the job timeout to `0` when strict
  ordering must hold until each handler finishes.
- `metrics().queues` includes `queuedUnkeyedJobs` (the depth of the shared FIFO),
  `lastPopAt` (epoch milliseconds of the last
  successful Redis pop, even on an empty queue), `listenerAlive` (whether the
  listener is running outside restart backoff), and `restarts` (the number of
  restarts). `lastPopAt` is absent until the first successful poll.
- Jobs without a mutex wait in a shared FIFO bounded by `workers × maxQueuedJobsPerWorker`.
- **Upgrade to 2.5.0.** `listen()` now rejects `workers × (1 + maxQueuedJobsPerWorker)`
  above `ackListLimit` (default `1000`). In 2.4.2 these configurations could
  silently lose ACK entries through list trimming. During a rolling upgrade,
  keep `ackListLimit` at or below `1001` until all consumers of the queue are on
  2.5. See [Worker queue limit](#worker-queue-limit).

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
