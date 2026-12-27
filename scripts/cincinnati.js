'use strict';

// CPD publishes one row per victim, including people who share a report number.
// Aggregate in local calendar days to retain multiple victims and avoid UTC shifts.
const url = 'https://data.cincinnati-oh.gov/resource/dazd-t2f3.json?$select=date_trunc_ymd(eventdate)%20as%20day,count(*)%20as%20victims&$group=date_trunc_ymd(eventdate)&$order=day&$limit=50000';

function cincinnatiCounts(rows, through = new Date().toISOString().slice(0, 10)) {
  if (!Array.isArray(rows) || !rows.length || rows.length >= 50000) {
    throw new Error('Cincinnati: missing or truncated daily counts');
  }
  const totals = new Map();
  let asof = null;
  for (const row of rows) {
    const day = row.day?.slice(0, 10);
    const count = Number(row.victims);
    if (!/^\d{4}-\d{2}-\d{2}$/.test(day) || !Number.isSafeInteger(count) ||
        count < 1 || totals.has(day)) {
      throw new Error('Cincinnati: invalid or duplicate daily count');
    }
    totals.set(day, count);
    if (day <= through && (!asof || day > asof)) asof = day;
  }
  if (!asof || asof.slice(0, 4) !== through.slice(0, 4)) {
    throw new Error('Cincinnati: no shooting dates for the selected year');
  }
  const year = Number(asof.slice(0, 4));
  let ytd = 0, prior = 0;
  for (const [day, victims] of totals) {
    // String comparison includes Feb 28 in the prior year for a Feb 29 cutoff.
    if (day.slice(5) > asof.slice(5)) continue;
    const y = Number(day.slice(0, 4));
    if (y === year) ytd += victims;
    if (y === year - 1) prior += victims;
  }
  if (!prior && ![...totals.keys()].some(d => d.startsWith((year - 1) + '-'))) {
    throw new Error('Cincinnati: missing prior year');
  }
  return { ytd, prior, asof };
}

module.exports = { url, cincinnatiCounts };
