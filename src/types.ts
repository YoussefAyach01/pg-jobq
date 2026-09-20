export type JobStatus = 'pending' | 'running' | 'done' | 'dead';

export interface Job<P = unknown> {
  id: number;
  queue: string;
  name: string;
  payload: P;
  status: JobStatus;
  /** How many times this job has been claimed, including the current run. */
  attempts: number;
  maxAttempts: number;
  runAt: Date;
  lastError: string | null;
  createdAt: Date;
  finishedAt: Date | null;
}

export interface EnqueueOptions {
  queue?: string;
  /** Don't run before this time. */
  runAt?: Date;
  /** Shorthand for runAt = now + delayMs. Ignored if runAt is set. */
  delayMs?: number;
  /** Total tries before the job is marked dead. Default 5. */
  maxAttempts?: number;
}

export interface HandlerContext {
  /** Aborted when the worker is stopping past its grace period. Long handlers should watch it. */
  signal: AbortSignal;
}

// eslint-disable-next-line @typescript-eslint/no-explicit-any
export type Handler<P = any> = (job: Job<P>, ctx: HandlerContext) => Promise<void> | void;

export interface QueueStats {
  pending: number;
  running: number;
  done: number;
  dead: number;
}
