import { test } from 'node:test';
import assert from 'node:assert/strict';
import { backoffMs } from '../src/index.js';

test('doubles each attempt without jitter', () => {
  const o = { baseMs: 100, jitter: false };
  assert.deepEqual(
    [1, 2, 3, 4].map((a) => backoffMs(a, o)),
    [100, 200, 400, 800],
  );
});

test('is capped at maxMs', () => {
  assert.equal(backoffMs(30, { baseMs: 1000, maxMs: 5000, jitter: false }), 5000);
});

test('full jitter stays within [0, exp)', () => {
  assert.equal(
    backoffMs(3, { baseMs: 100 }, () => 0),
    0,
  );
  assert.equal(
    backoffMs(3, { baseMs: 100 }, () => 0.999),
    399,
  );
});
