const test = require('node:test');
const assert = require('node:assert/strict');
const { parseDetroitRows, reportLinks } = require('./detroit');

const weeklyHeader = ['Category', '2026YTD', '2025YTD', '#Change', '%Change', '2024YTD'];
const dailyHeader = ['Category', 'PriorDay', 'Prior7Days', '2026YTD', '2025YTD', 'Change', '%Change'];
const date = ['Monday,December7,2026'];

test('December 7 weekly report uses YTD, skipping the 7-day change and percent', () => {
  assert.deepEqual(parseDetroitRows([
    date, ['Category', '11/30/26-', '11/23/26-', '#Change', '%Change'],
    ['Non-FatalShooting', '4', '8', '-4', '-50.0%'],
    weeklyHeader, ['Non-FatalShooting', '396', '429', '-33', '-7.7%', '574']
  ]), { ytd: 396, prior: 429, asof: '2026-12-07' });
});

test('daily report uses citywide YTD, never a precinct subtotal', () => {
  const precinct = ['Non-FatalShooting', '2', '7', '139', '151', '-12', '-7.9%'];
  const city = ['Non-FatalShooting', '3', '10', '332', '369', '-37', '-10.0%'];
  assert.deepEqual(parseDetroitRows([['Thursday,October8,2026'], dailyHeader, city, dailyHeader, precinct]),
    { ytd: 332, prior: 369, asof: '2026-10-08' });
  assert.throws(() => parseDetroitRows([date, dailyHeader, dailyHeader, precinct]), /missing citywide/);
});

test('reject negative counts, missing headers and inconsistent arithmetic', () => {
  for (const values of [['-4', '-50', '46'], ['396', '429', '33'], ['396']]) {
    assert.throws(() => parseDetroitRows([date, weeklyHeader, ['Non-FatalShooting', ...values]]));
  }
  assert.throws(() => parseDetroitRows([date, ['Non-FatalShooting', '4', '8', '-4', '-50%']]));
});

test('follow the actual upload folder and filename suffix', () => {
  const path = '/sites/detroitmi.localhost/files/events/2026-08/260730%20DPD%20Stats%20%281%29.pdf';
  assert.deepEqual(reportLinks('<a href="' + path + '">report</a>'), ['https://detroitmi.gov' + path]);
});
