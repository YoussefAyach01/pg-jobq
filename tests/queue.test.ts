import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import pg from 'pg';
import { createQueue, type Queue } from '../src/index.js';

const url = process.env.DATABASE_URL ?? 'postgres://jobq:jobq@localhost:54329/jobq';
const pool = new pg.Pool({ connectionString: url });
const q: Queue = createQueue({
  db: pool,
  table: 'jobq_test',
  backoff: { baseMs: 10, jitter: false },
});

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
async function until(cond: () => Promise<boolean>, ms = 5000) {
  const end = Date.now() + ms;
  while (Date.now() < end) {
    if (await cond()) return;
    await sleep(25);
  }
  throw new Error('timed out waiting for condition');
}
let n = 0;
const fresh = () => `t${++n}_${Date.now()}`; // unique queue name per test = isolation

before(async () => {
  await pool.query('drop table if exists jobq_test');
  await q.migrate();
});
after(async () => {
  await pool.query('drop table if exists jobq_test');
  await pool.end();
});

test('enqueue + work runs the handler and marks the job done', async () => {
  const queue = fresh();
  const seen: unknown[] = [];
  await q.enqueue('greet', { who: 'x' }, { queue });
  const w = q
    .work({ queue, pollIntervalMs: 20, handlers: { greet: (j) => void seen.push(j.payload) } })
    .start();
  await until(async () => (await q.stats(queue)).done === 1);
  await w.stop();
  assert.deepEqual(seen, [{ who: 'x' }]);
});

test('delayed jobs are not claimed early', async () => {
  const queue = fresh();
  await q.enqueue('later', {}, { queue, delayMs: 60_000 });
  assert.equal((await q.claim(queue, 10, 1000)).length, 0);
});

test('two competing workers never run the same job twice', async () => {
  const queue = fresh();
  const runs = new Map<number, number>();
  const handlers = {
    work: async (j: { id: number }) => {
      runs.set(j.id, (runs.get(j.id) ?? 0) + 1);
      await sleep(5);
    },
  };
  for (let i = 0; i < 60; i++) await q.enqueue('work', { i }, { queue });
  const a = q.work({ queue, pollIntervalMs: 10, concurrency: 4, handlers }).start();
  const b = q.work({ queue, pollIntervalMs: 10, concurrency: 4, handlers }).start();
  await until(async () => (await q.stats(queue)).done === 60);
  await Promise.all([a.stop(), b.stop()]);
  assert.equal(runs.size, 60);
  assert.ok(
    [...runs.values()].every((c) => c === 1),
    'a job ran more than once',
  );
});

test('failing job retries with backoff, then succeeds', async () => {
  const queue = fresh();
  let calls = 0;
  await q.enqueue('flaky', {}, { queue, maxAttempts: 4 });
  const w = q
    .work({
      queue,
      pollIntervalMs: 10,
      handlers: {
        flaky: () => {
          if (++calls < 3) throw new Error('boom');
        },
      },
    })
    .start();
  await until(async () => (await q.stats(queue)).done === 1);
  await w.stop();
  assert.equal(calls, 3);
});

test('job goes dead after maxAttempts, and retryDead revives it', async () => {
  const queue = fresh();
  let fail = true;
  await q.enqueue('bad', {}, { queue, maxAttempts: 2 });
  const w = q
    .work({
      queue,
      pollIntervalMs: 10,
      handlers: {
        bad: () => {
          if (fail) throw new Error('nope');
        },
      },
    })
    .start();
  await until(async () => (await q.stats(queue)).dead === 1);
  const [dead] = await q.listDead(queue);
  assert.equal(dead?.attempts, 2);
  assert.match(dead?.lastError ?? '', /nope/);

  fail = false;
  assert.equal(await q.retryDead(dead!.id), true);
  await until(async () => (await q.stats(queue)).done === 1);
  await w.stop();
});

test('unknown job name fails instead of being silently dropped', async () => {
  const queue = fresh();
  await q.enqueue('mystery', {}, { queue, maxAttempts: 1 });
  const w = q.work({ queue, pollIntervalMs: 10, handlers: {} }).start();
  await until(async () => (await q.stats(queue)).dead === 1);
  await w.stop();
  const [dead] = await q.listDead(queue);
  assert.match(dead?.lastError ?? '', /No handler registered/);
});

test("a crashed worker's job is reclaimed after its lease expires", async () => {
  const queue = fresh();
  await q.enqueue('crashy', {}, { queue, maxAttempts: 3 });
  const [claimed] = await q.claim(queue, 1, 50); // "worker" claims, then dies without finishing
  assert.equal(claimed?.attempts, 1);
  assert.equal((await q.claim(queue, 1, 50)).length, 0, 'still leased');
  await sleep(80);
  const [again] = await q.claim(queue, 1, 1000);
  assert.equal(again?.id, claimed?.id);
  assert.equal(again?.attempts, 2);
});

test('a job that keeps crashing on its final attempt is marked dead, not stuck running', async () => {
  const queue = fresh();
  await q.enqueue('doomed', {}, { queue, maxAttempts: 1 });
  await q.claim(queue, 1, 30);
  await sleep(60);
  assert.equal((await q.claim(queue, 1, 1000)).length, 0);
  assert.equal((await q.stats(queue)).dead, 1);
});

test('a stale worker cannot overwrite the result of the worker that reclaimed the job', async () => {
  const queue = fresh();
  await q.enqueue('race', {}, { queue, maxAttempts: 3 });
  const [first] = await q.claim(queue, 1, 30);
  await sleep(60);
  const [second] = await q.claim(queue, 1, 5000);
  await q.complete(first!); // stale: attempts fence rejects it
  assert.equal((await q.stats(queue)).running, 1);
  await q.complete(second!);
  assert.equal((await q.stats(queue)).done, 1);
});

test('graceful stop waits for in-flight jobs to finish', async () => {
  const queue = fresh();
  let finished = false;
  await q.enqueue('slow', {}, { queue });
  const w = q
    .work({
      queue,
      pollIntervalMs: 10,
      handlers: {
        slow: async () => {
          await sleep(200);
          finished = true;
        },
      },
    })
    .start();
  await until(async () => (await q.stats(queue)).running === 1);
  await w.stop(5000);
  assert.equal(finished, true);
  assert.equal((await q.stats(queue)).done, 1);
});

test('stop past the grace period aborts the handler signal', async () => {
  const queue = fresh();
  let aborted = false;
  await q.enqueue('stuck', {}, { queue });
  const w = q
    .work({
      queue,
      pollIntervalMs: 10,
      handlers: {
        stuck: (_j, { signal }) =>
          new Promise<void>((resolve) => {
            signal.addEventListener('abort', () => {
              aborted = true;
              resolve();
            });
          }),
      },
    })
    .start();
  await until(async () => (await q.stats(queue)).running === 1);
  await w.stop(50);
  await until(async () => aborted);
});

test('rejects unsafe table names', () => {
  assert.throws(
    () => createQueue({ db: pool, table: 'x; drop table users' }),
    /Invalid table name/,
  );
});

test('prune removes only old finished jobs', async () => {
  const queue = fresh();
  await q.enqueue('p', {}, { queue });
  const [j] = await q.claim(queue, 1, 1000);
  await q.complete(j!);
  assert.equal(await q.prune(60_000), 0);
  await sleep(20);
  assert.ok((await q.prune(10)) >= 1);
});
