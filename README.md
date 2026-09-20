# pg-jobq

A small background-job queue for Node that uses the Postgres you already have. No Redis, no extra
service. TypeScript, one runtime dependency (`pg`).

- **Safe concurrency**: workers claim jobs with `FOR UPDATE SKIP LOCKED`, so many workers can pull from
  one queue without double-running a job or blocking each other.
- **Leases, not locks**: a claimed job has a lease that a heartbeat extends. If a worker crashes, the
  lease expires and another worker retries the job.
- **Retries with exponential backoff + jitter**, then a `dead` state you can inspect and revive.
- **Fenced completion**: a slow worker whose lease expired can't overwrite the result of the worker that
  took over.
- **Graceful shutdown**: `worker.stop()` drains in-flight jobs, then aborts their `AbortSignal` after a
  grace period.

## Install

```sh
npm install github:YoussefAyach01/pg-jobq
```

## Use

```ts
import { createQueue } from 'pg-jobq';

const queue = createQueue({ db: process.env.DATABASE_URL! }); // or pass an existing pg Pool
await queue.migrate(); // creates the table if missing; safe on every boot

await queue.enqueue('send-email', { to: 'a@b.com' }, { maxAttempts: 5, delayMs: 5_000 });

const worker = queue
  .work({
    concurrency: 5,
    handlers: {
      'send-email': async (job, { signal }) => {
        await sendEmail(job.payload.to, { signal }); // throw to retry
      },
    },
  })
  .start();

process.on('SIGTERM', async () => {
  await worker.stop(10_000); // finish in-flight jobs, then give up
  await queue.close();
});
```

Inspect and recover: `queue.stats()`, `queue.listDead()`, `queue.retryDead(id)`, `queue.prune(olderThanMs)`.

## How a job moves

```
pending --claim--> running --handler ok--> done
   ^                  |
   |   backoff retry  +--handler throws, attempts left--> pending (run_at = now + backoff)
   |                  +--handler throws, no attempts left--> dead --retryDead--> pending
   +--lease expired (worker crashed): reclaimed by any worker
```

## Delivery semantics

**At-least-once.** A job can run more than once (a worker crashes after doing the work but before
marking it done), so handlers should be idempotent. Exactly-once isn't something a queue on its own can
promise.

## Run the tests

Needs Docker for a throwaway Postgres.

```sh
cp .env.example .env   # optional; defaults match docker-compose.yml
npm install
npm run db:up
npm test
npm run db:down
```

## Deploy / publish

It's a library, so "deploying" means installing it from GitHub (above); the `prepare` script builds it on
install. To publish to npm later: `npm login`, then `npm publish`.

## Limits (honest)

Polling, not `LISTEN/NOTIFY`, so idle latency is up to `pollIntervalMs` (default 1s). Fine up to a few
thousand jobs/sec on one Postgres; if you need more than that, use a dedicated broker.
