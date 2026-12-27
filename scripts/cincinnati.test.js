'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { cincinnatiCounts } = require('./cincinnati');

function row(date, n) {
  return { day: date + 'T00:00:00.000', victims: String(n) };
}

test('counts people through the latest event and compares the same calendar dates', () => {
  const rows = [row('2026-05-07', 3), row('2026-01-01', 1), row('2025-05-07', 2),
    row('2025-05-08', 7), row('2026-05-10', 4), row('2024-01-01', 9)];
  assert.deepEqual(cincinnatiCounts(rows, '2026-05-09'), { ytd: 4, prior: 2, asof: '2026-05-07' });
});

test('leap day excludes March 1 of the previous year', () => {
  const rows = [row('2023-02-28', 1), row('2023-03-01', 2), row('2024-02-29', 3)];
  assert.deepEqual(cincinnatiCounts(rows, '2024-02-29'), { ytd: 3, prior: 1, asof: '2024-02-29' });
});

test('rejects missing years, duplicates and bad counts so the prior snapshot survives', () => {
  const a = row('2025-02-01', 2), b = row('2026-01-01', 1);
  for (const bad of [[], [a], [b], [a, b, b], [a, b, row('2026-01-02', 'bad')]]) {
    assert.throws(() => cincinnatiCounts(bad, '2026-01-02'), /Cincinnati/);
  }
  assert.equal(cincinnatiCounts([a, b], '2026-01-02').prior, 0);
});
