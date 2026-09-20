import pg from 'pg';
import { backoffMs, type BackoffOptions } from './backoff.js';
import type { EnqueueOptions, Job, QueueStats } from './types.js';
import { Worker, type WorkerOptions } from './worker.js';

/** Anything with a pg-style `query` — a Pool, a Client, or a test double. */
export interface Queryable {
  query<R extends pg.QueryResultRow = pg.QueryResultRow>(
    text: string,
    values?: unknown[],
  ): Promise<pg.QueryResult<R>>;
}

export interface QueueOptions {
  /** Existing pool (you own its lifecycle) or a connection string (we create and close one). */
  db: Queryable | string;
  /** Table name. Letters, digits and underscores only. Default `jobq_jobs`. */
  table?: string;
  backoff?: BackoffOptions;
}

interface Row {
  id: string;
  queue: string;
  name: string;
  payload: unknown;
  status: Job['status'];
  attempts: number;
  max_attempts: number;
  run_at: Date;
  last_error: string | null;
  created_at: Date;
  finished_at: Date | null;
}

const toJob = (r: Row): Job => ({
  id: Number(r.id),
  queue: r.queue,
  name: r.name,
  payload: r.payload,
  status: r.status,
  attempts: r.attempts,
  maxAttempts: r.max_attempts,
  runAt: r.run_at,
  lastError: r.last_error,
  createdAt: r.created_at,
  finishedAt: r.finished_at,
});

export class Queue {
  readonly db: Queryable;
  readonly table: string;
  readonly backoff: BackoffOptions;
  private ownedPool: pg.Pool | undefined;

  constructor(opts: QueueOptions) {
    const table = opts.table ?? 'jobq_jobs';
    // The table name is interpolated into SQL (identifiers can't be parameters), so validate it.
    if (!/^[a-z_][a-z0-9_]*$/i.test(table)) throw new Error(`Invalid table name: ${table}`);
    this.table = table;
    this.backoff = opts.backoff ?? {};
    if (typeof opts.db === 'string') {
      this.ownedPool = new pg.Pool({ connectionString: opts.db });
      this.db = this.ownedPool;
    } else {
      this.db = opts.db;
    }
  }

  /** Create the table and indexes if missing. Safe to call on every boot. */
  async migrate(): Promise<void> {
    const t = this.table;
    await this.db.query(`
      create table if not exists ${t} (
        id           bigserial primary key,
        queue        text not null default 'default',
        name         text not null,
        payload      jsonb not null default '{}',
        status       text not null default 'pending'
                     check (status in ('pending','running','done','dead')),
        attempts     int not null default 0,
        max_attempts int not null default 5,
        run_at       timestamptz not null default now(),
        locked_until timestamptz,
        last_error   text,
        created_at   timestamptz not null default now(),
        finished_at  timestamptz
      )`);
    // Partial index: the claim query only looks at unfinished jobs, so finished rows stay out of it.
    await this.db.query(
      `create index if not exists ${t}_claim_idx on ${t} (queue, run_at) where status in ('pending','running')`,
    );
  }

  async enqueue<P = unknown>(
    name: string,
    payload: P = {} as P,
    opts: EnqueueOptions = {},
  ): Promise<Job<P>> {
    const runAt = opts.runAt ?? new Date(Date.now() + (opts.delayMs ?? 0));
    const { rows } = await this.db.query<Row>(
      `insert into ${this.table} (queue, name, payload, run_at, max_attempts)
       values ($1, $2, $3, $4, $5) returning *`,
      [opts.queue ?? 'default', name, JSON.stringify(payload), runAt, opts.maxAttempts ?? 5],
    );
    return toJob(rows[0]!) as Job<P>;
  }

  /**
   * Atomically claim up to `limit` runnable jobs. FOR UPDATE SKIP LOCKED makes concurrent workers
   * skip rows another worker is claiming instead of waiting on them, so workers never double-run a
   * job and never block each other. Jobs whose lease expired (a crashed worker) are reclaimed too.
   */
  async claim(queue: string, limit: number, leaseMs: number): Promise<Job[]> {
    // A job that crashed on its last allowed attempt would otherwise sit "running" forever.
    await this.db.query(
      `update ${this.table}
          set status = 'dead', finished_at = now(),
              last_error = coalesce(last_error, 'lease expired on final attempt')
        where queue = $1 and status = 'running' and locked_until < now() and attempts >= max_attempts`,
      [queue],
    );
    const { rows } = await this.db.query<Row>(
      `update ${this.table} set
         status = 'running',
         attempts = attempts + 1,
         locked_until = now() + ($3 * interval '1 millisecond')
       where id in (
         select id from ${this.table}
          where queue = $1
            and attempts < max_attempts
            and ((status = 'pending' and run_at <= now())
              or (status = 'running' and locked_until < now()))
          order by run_at, id
          limit $2
          for update skip locked
       )
       returning *`,
      [queue, limit, leaseMs],
    );
    return rows.map(toJob);
  }

  /** Push the lease out so a long-running job isn't mistaken for a crashed one. */
  async extendLease(job: Job, leaseMs: number): Promise<boolean> {
    const r = await this.db.query(
      `update ${this.table} set locked_until = now() + ($3 * interval '1 millisecond')
        where id = $1 and attempts = $2 and status = 'running'`,
      [job.id, job.attempts, leaseMs],
    );
    return r.rowCount === 1;
  }

  // `attempts = $2` is a fence: if our lease expired and another worker reclaimed the job, its
  // attempts count is higher, so our late result is ignored instead of overwriting theirs.
  async complete(job: Job): Promise<void> {
    await this.db.query(
      `update ${this.table}
          set status = 'done', finished_at = now(), locked_until = null, last_error = null
        where id = $1 and attempts = $2 and status = 'running'`,
      [job.id, job.attempts],
    );
  }

  /** Record a failure: reschedule with backoff, or mark dead once attempts are exhausted. */
  async fail(job: Job, err: unknown): Promise<'retry' | 'dead'> {
    const message = err instanceof Error ? (err.stack ?? err.message) : String(err);
    if (job.attempts >= job.maxAttempts) {
      await this.db.query(
        `update ${this.table}
            set status = 'dead', finished_at = now(), locked_until = null, last_error = $3
          where id = $1 and attempts = $2 and status = 'running'`,
        [job.id, job.attempts, message],
      );
      return 'dead';
    }
    const delay = backoffMs(job.attempts, this.backoff);
    await this.db.query(
      `update ${this.table}
          set status = 'pending', locked_until = null, last_error = $3,
              run_at = now() + ($4 * interval '1 millisecond')
        where id = $1 and attempts = $2 and status = 'running'`,
      [job.id, job.attempts, message, delay],
    );
    return 'retry';
  }

  async stats(queue?: string): Promise<QueueStats> {
    const { rows } = await this.db.query<{ status: keyof QueueStats; n: string }>(
      `select status, count(*) as n from ${this.table}
        where ($1::text is null or queue = $1) group by status`,
      [queue ?? null],
    );
    const s: QueueStats = { pending: 0, running: 0, done: 0, dead: 0 };
    for (const r of rows) s[r.status] = Number(r.n);
    return s;
  }

  async listDead(queue?: string, limit = 50): Promise<Job[]> {
    const { rows } = await this.db.query<Row>(
      `select * from ${this.table}
        where status = 'dead' and ($1::text is null or queue = $1)
        order by finished_at desc limit $2`,
      [queue ?? null, limit],
    );
    return rows.map(toJob);
  }

  /** Give a dead job a fresh set of attempts. Returns false if it wasn't dead. */
  async retryDead(id: number): Promise<boolean> {
    const r = await this.db.query(
      `update ${this.table}
          set status = 'pending', attempts = 0, run_at = now(), finished_at = null, locked_until = null
        where id = $1 and status = 'dead'`,
      [id],
    );
    return r.rowCount === 1;
  }

  /** Delete finished jobs older than `olderThanMs`. Returns how many were removed. */
  async prune(olderThanMs: number): Promise<number> {
    const r = await this.db.query(
      `delete from ${this.table}
        where status = 'done' and finished_at < now() - ($1 * interval '1 millisecond')`,
      [olderThanMs],
    );
    return r.rowCount ?? 0;
  }

  work(opts: WorkerOptions): Worker {
    return new Worker(this, opts);
  }

  /** Close the pool if this Queue created it. A pool you passed in is left alone. */
  async close(): Promise<void> {
    await this.ownedPool?.end();
  }
}

export function createQueue(opts: QueueOptions): Queue {
  return new Queue(opts);
}
