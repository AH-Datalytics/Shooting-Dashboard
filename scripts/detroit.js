'use strict';

// DPD's PDF font splits words and numbers into individual glyphs. Reassemble
// cells on their printed baselines, independent of PDF content stream order.
function readRows(items) {
  const lines = new Map();
  for (const item of items) {
    if (!item.str.trim()) continue;
    const y = Math.round(item.transform[5]);
    if (!lines.has(y)) lines.set(y, []);
    lines.get(y).push(item);
  }
  return [...lines.keys()].sort((a, b) => b - a).map(y => {
    const cells = [];
    let right = -Infinity;
    for (const item of lines.get(y).sort((a, b) => a.transform[4] - b.transform[4])) {
      const x = item.transform[4];
      if (x - right > 10) cells.push('');
      cells[cells.length - 1] += item.str.replace(/\s/g, '');
      right = x + item.width;
    }
    return cells;
  });
}

function parseDetroitRows(rows) {
  const date = rows.flat().map(cell => cell.match(/^\w+day,([A-Za-z]+)(\d{1,2}),(\d{4})$/)).find(Boolean);
  if (!date) throw new Error('Detroit: missing report date');
  const asof = new Date(`${date[1]} ${date[2]}, ${date[3]} UTC`).toISOString().slice(0, 10);
  const year = Number(asof.slice(0, 4));
  // First citywide YTD table. Weekly PDFs start with a separate 7-day
  // comparison. Daily PDFs repeat the citywide layout for each precinct group.
  const start = rows.findIndex(row => row[0] === 'Category' && row.includes(year + 'YTD'));
  if (start < 0) throw new Error('Detroit: missing YTD table');
  const header = rows[start];
  const col = header.indexOf(year + 'YTD');
  if (header[col + 1] !== (year - 1) + 'YTD' || !/^#?Change$/.test(header[col + 2])) {
    throw new Error('Detroit: unexpected YTD columns');
  }
  for (const row of rows.slice(start + 1)) {
    if (row[0] === 'Category') break;
    if (row[0] !== 'Non-FatalShooting') continue;
    const [current, previous, diff] = row.slice(col, col + 3);
    const count = /^\d+(?:,\d{3})*$/;
    if (count.test(current) && count.test(previous) && /^-?\d+(?:,\d{3})*$/.test(diff)) {
      const [ytd, prior, change] = [current, previous, diff].map(n => Number(n.replace(/,/g, '')));
      if (ytd - prior === change) return { ytd, prior, asof };
    }
    throw new Error('Detroit: invalid counts or inconsistent YTD change');
  }
  throw new Error('Detroit: missing citywide non-fatal shooting row');
}

async function parseDetroitPdf(buffer) {
  const pdfjs = require('pdfjs-dist/legacy/build/pdf.js');
  const pdf = await pdfjs.getDocument({ data: new Uint8Array(buffer), isEvalSupported: false }).promise;
  try {
    const page = await pdf.getPage(1);
    const { items } = await page.getTextContent();
    return parseDetroitRows(readRows(items));
  } finally {
    await pdf.destroy();
  }
}

// Use the posted links: the upload month often differs from the report
// month, and filenames sometimes have suffixes like "(1)".
function reportLinks(html) {
  const links = [];
  for (const [, path] of html.matchAll(/href=["'](?:https:\/\/detroitmi\.gov)?(\/sites\/detroitmi\.localhost\/files\/events\/\d{4}-\d\d\/\d{6}[^"'<>/]*?stats[^"'<>/]*?\.pdf)["']/gi)) {
    links.push('https://detroitmi.gov' + path);
  }
  return links;
}

async function fetchDetroitReports(download, today = new Date()) {
  const thursday = new Date(today);
  thursday.setUTCDate(today.getUTCDate() - (today.getUTCDay() + 3) % 7);
  const meetings = Array.from({ length: 7 }, (_, i) => {
    const date = new Date(thursday);
    date.setUTCDate(date.getUTCDate() - 7 * i);
    const month = date.toLocaleString('en-US', { month: 'long', timeZone: 'UTC' }).toLowerCase();
    return `https://detroitmi.gov/events/board-police-commissioners-meeting-${month}-${date.getUTCDate()}-${date.getUTCFullYear()}`;
  });
  // The latest meeting may have no attachments yet. Check recent meetings
  // in batches, then compare the dates printed on the newest packet's PDFs.
  for (let i = 0; i < meetings.length; i += 3) {
    const pages = await Promise.all(meetings.slice(i, i + 3).map(download));
    const links = pages.map(page => reportLinks(page.toString('utf8'))).find(urls => urls.length);
    if (!links) continue;
    const results = await Promise.allSettled(links.map(async source => ({
      ...await parseDetroitPdf(await download(source)), source
    })));
    const reports = [];
    for (const result of results) {
      if (result.status === 'rejected') console.warn('Detroit:', result.reason.message);
      else if (result.value.asof <= today.toISOString().slice(0, 10)) reports.push(result.value);
    }
    if (!reports.length) throw new Error('Detroit: no valid YTD report in latest packet');
    return reports.sort((a, b) => b.asof.localeCompare(a.asof))[0];
  }
  throw new Error('Detroit: no recent DPD report found');
}

module.exports = { fetchDetroitReports, parseDetroitPdf, parseDetroitRows, reportLinks };
