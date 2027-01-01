'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const {fetchBaltimoreData} = require('./baltimore');
const {usable, outputFile} = require('./reporting-year');

test('January refresh does not use a December report as a current comparison', () => {
  const row = {ok: true, ytd: 0, prior: 12};
  for (const asof of ['2026-12-27', '2027-11-30', '2027-00-31', '2027-02-30', null]) {
    assert.equal(usable({...row, asof}, '2027-03-01'), false);
  }
  assert.equal(usable({...row, asof: '2027-01-01'}, '2027-01-01'), true);
  assert.equal(usable({...row, prior: null, asof: '2027-01-01'}, '2027-01-01'), false);
  assert.equal(outputFile({year: 2026}, '2027-01-01'), 'pending.json');
  assert.equal(outputFile({year: 2026, snapshot: '2026-12-31'}, '2026-12-31'), 'pending.json');
  assert.equal(outputFile({year: 2027}, '2027-01-15'), 'manual-auto.json');
});

test('Baltimore uses the report year and includes the complete final day in both windows', async () => {
  const filters = [];
  const result = await fetchBaltimoreData(async url => {
    const query = new URL(url).searchParams;
    if (!query.has('returnCountOnly')) {
      return {features: [{attributes: {CrimeDateTime: Date.parse('2026-12-27T18:18:00Z')}}]};
    }
    filters.push(query.get('where'));
    return {count: filters.length === 1 ? 400 : 424};
  }, '2027-01-01');
  assert.deepEqual(result, {ytd: 400, prior: 424, asof: '2026-12-27'});
  for (const [i, year] of [2026, 2025].entries()) {
    assert.ok(filters[i].includes(">= DATE '" + year + "-01-01'"));
    assert.ok(filters[i].includes("< DATE '" + year + "-12-28'"));
    assert.match(filters[i], /AUTOMATIC_FIREA/);
    assert.match(filters[i], /LIKE '%HANDGUN%'/);
  }
});
