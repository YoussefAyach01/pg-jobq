export interface BackoffOptions {
  /** Delay before the first retry. Default 1000ms. */
  baseMs?: number;
  /** Upper bound so a high attempt count can't schedule a retry days away. Default 5 minutes. */
  maxMs?: number;
  /** Full jitter spreads retries out so a burst of failures doesn't retry in lockstep. Default true. */
  jitter?: boolean;
}

/** Delay before retry number `attempt` (1 = first failure): base * 2^(attempt-1), capped. */
export function backoffMs(
  attempt: number,
  { baseMs = 1000, maxMs = 300_000, jitter = true }: BackoffOptions = {},
  random: () => number = Math.random,
): number {
  const exp = Math.min(maxMs, baseMs * 2 ** Math.max(0, attempt - 1));
  return jitter ? Math.floor(random() * exp) : exp;
}
