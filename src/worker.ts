import type { Queue } from './queue.js';
import type { Handler, Job } from './types.js';

export interface WorkerOptions {
  /** Which named queue to pull from. Default `default`. */
  queue?: string;
  /** Map of job name -> handler. A job with no handler fails (and eventually goes dead). */
  handlers: Record<string, Handler>;
  /** Max jobs running at once in this worker. Default 5. */
  concurrency?: number;
  /** How long to sleep when the queue is empty. Default 1000ms. */
  pollIntervalMs?: number;
  /** How long a claim is valid before another worker may take the job. Default 30s. */
  leaseMs?: number;
  /** Called for errors the worker itself hits (DB down, etc). Default: console.error. */
  onError?: (err: unknown) => void;
}

export class Worker {
  private running = false;
  private inflight = new Set<Promise<void>>();
  private loop: Promise<void> | undefined;
  private wake: (() => void) | undefined;
  private readonly abort = new AbortController();

  private readonly queueName: string;
  private readonly concurrency: number;
  private readonly pollIntervalMs: number;
  private readonly leaseMs: number;
  private readonly onError: (err: unknown) => void;

  constructor(
    private readonly q: Queue,
    private readonly opts: WorkerOptions,
  ) {
    this.queueName = opts.queue ?? 'default';
    this.concurrency = opts.concurrency ?? 5;
    this.pollIntervalMs = opts.pollIntervalMs ?? 1000;
    this.leaseMs = opts.leaseMs ?? 30_000;
    this.onError = opts.onError ?? ((e) => console.error('[pg-jobq]', e));
  }

  start(): this {
    if (this.running) return this;
    this.running = true;
    this.loop = this.run();
    return this;
  }

  /**
   * Graceful shutdown: stop claiming new jobs and let in-flight ones finish. If they're still
   * running after `graceMs`, abort their signal and stop waiting. Their leases will expire and
   * another worker will retry them, so nothing is lost.
   */
  async stop(graceMs = 10_000): Promise<void> {
    this.running = false;
    this.wake?.();
    let timer: NodeJS.Timeout | undefined;
    const drained = Promise.allSettled([this.loop, ...this.inflight]).then(() => true);
    const timedOut = new Promise<false>((res) => {
      timer = setTimeout(() => res(false), graceMs);
    });
    const clean = await Promise.race([drained, timedOut]);
    clearTimeout(timer);
    if (!clean) this.abort.abort();
  }

  private async run(): Promise<void> {
    while (this.running) {
      let claimed: Job[] = [];
      try {
        const free = this.concurrency - this.inflight.size;
        if (free > 0) claimed = await this.q.claim(this.queueName, free, this.leaseMs);
      } catch (err) {
        this.onError(err);
      }
      for (const job of claimed) this.dispatch(job);
      // Sleep when idle or full. The sleep is cut short when a job finishes and frees a slot.
      if (claimed.length === 0 || this.inflight.size >= this.concurrency) await this.sleep();
    }
  }

  private dispatch(job: Job): void {
    const p: Promise<void> = this.execute(job).finally(() => {
      this.inflight.delete(p);
      this.wake?.();
    });
    this.inflight.add(p);
  }

  private async execute(job: Job): Promise<void> {
    const heartbeat = setInterval(() => {
      this.q.extendLease(job, this.leaseMs).catch((e) => this.onError(e));
    }, this.leaseMs / 3);
    try {
      const handler = this.opts.handlers[job.name];
      if (!handler) throw new Error(`No handler registered for job "${job.name}"`);
      await handler(job, { signal: this.abort.signal });
      await this.q.complete(job);
    } catch (err) {
      try {
        await this.q.fail(job, err);
      } catch (e) {
        this.onError(e); // lease will expire and the job gets reclaimed
      }
    } finally {
      clearInterval(heartbeat);
    }
  }

  private sleep(): Promise<void> {
    return new Promise((resolve) => {
      const done = () => {
        clearTimeout(t);
        this.wake = undefined;
        resolve();
      };
      const t = setTimeout(done, this.pollIntervalMs);
      this.wake = done;
    });
  }
}
