'use strict';

// BPD stores multiple weapons in a comma-separated field truncated at 15 characters.
// Count a row once even when both the shooting flag and a firearm match.
const shooting = "(Shooting = 'Y' OR (Description = 'HOMICIDE' AND (" +
  ["FIREARM", "HANDGUN", "RIFLE", "SHOTGUN"].map(w => "Weapon LIKE '%" + w + "%'").join(" OR ") +
  " OR Weapon = 'AUTOMATIC_FIREA')))";

function windowFor(year, monthDay) {
  const end = new Date(year + monthDay + 'T00:00:00Z');
  // Match Feb 29 to Feb 28 in a non-leap comparison year.
  if (end.getUTCFullYear() !== year || end.toISOString().slice(4, 10) !== monthDay) {
    end.setUTCDate(end.getUTCDate() - 1);
  }
  end.setUTCDate(end.getUTCDate() + 1);
  return shooting + " AND CrimeDateTime >= DATE '" + year + "-01-01' AND CrimeDateTime < DATE '" +
    end.toISOString().slice(0, 10) + "'";
}

async function fetchBaltimoreData(fetchJson, today = new Date().toISOString().slice(0, 10)) {
  const base = 'https://services1.arcgis.com/UWYHeuuJISiGmgXx/arcgis/rest/services/NIBRS_GroupA_Crime_Data/FeatureServer/0/query';
  async function query(fields) {
    const result = await fetchJson(base + '?' + new URLSearchParams({...fields, f: 'json'}),
      {label: 'Baltimore', attempts: 3, timeoutMs: 45000});
    if (result.error) throw new Error('Baltimore: ' + result.error.message);
    return result;
  }
  const latest = await query({where: shooting, outFields: 'CrimeDateTime', orderByFields: 'CrimeDateTime DESC',
    resultRecordCount: 1, returnGeometry: false});
  const raw = latest.features?.[0]?.attributes?.CrimeDateTime;
  if (!Number.isFinite(raw)) throw new Error('Baltimore: no latest date');
  const asof = new Date(raw).toISOString().slice(0, 10);
  if (asof > today) throw new Error('Baltimore: future date ' + asof);
  const year = Number(asof.slice(0, 4));
  const [ytd, prior] = await Promise.all([year, year - 1].map(async y => {
    const {count} = await query({where: windowFor(y, asof.slice(4)), returnCountOnly: true});
    if (!Number.isInteger(count) || count < 0) throw new Error('Baltimore: missing count');
    return count;
  }));
  if (ytd === 0) throw new Error('Baltimore: count missed the latest shooting');
  return {ytd, prior, asof};
}

module.exports = {fetchBaltimoreData};
