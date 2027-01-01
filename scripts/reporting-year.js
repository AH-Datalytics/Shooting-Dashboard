'use strict';

function usable(row, today) {
  const date = row?.asof;
  return Boolean(row?.ok && typeof date === 'string' && date.slice(0, 4) === today.slice(0, 4) &&
    /^\d{4}-\d\d-\d\d$/.test(date) && date <= today && Number.isFinite(Date.parse(date)) &&
    new Date(date).toISOString().slice(0, 10) === date &&
    [row.ytd, row.prior].every(n => Number.isSafeInteger(n) && n >= 0));
}

function outputFile(publication, today) {
  return publication.snapshot || publication.year !== Number(today.slice(0, 4))
    ? 'pending.json' : 'manual-auto.json';
}

module.exports = {usable, outputFile};
