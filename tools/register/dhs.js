// Parse the "20XX Childcare DHS Billing Instructions" workbook.
//
// Each centre tab lays pay periods out in horizontal blocks of five columns:
//   Billed | Child's Name | Amount Paid | Applied to account | Notes
// A block starts with a "Pay Period #" row carrying the period number in the
// third column of each group, then a labels row, then one row per child.
//
// Reads the real .xlsx (exported from the Google Sheet), so nothing is
// truncated the way a plain-text export of this sheet is.
const XLSX = require('xlsx');

// Pay-period calendar lives on the "Billing Instructions" tab: period, start,
// end, reporting deadline, check/EFT date. We only need period -> EFT date.
function readCalendar(wb) {
  // The calendar table can sit on any tab; find the sheet holding a header row
  // with "Check/EFT Date" and read the period rows under it. (It is on
  // "Explanation of Duties" today - do not hard-code that.)
  for (const name of wb.SheetNames) {
    const rows = XLSX.utils.sheet_to_json(wb.Sheets[name], { header: 1, raw: false, defval: '' });
    const hi = rows.findIndex(r => r.some(c => /check\s*\/?\s*eft\s*date/i.test(String(c))) && r.some(c => /^start$/i.test(String(c).trim())));
    if (hi < 0) continue;
    const col = rows[hi].findIndex(c => /check\s*\/?\s*eft\s*date/i.test(String(c)));
    const cal = {};
    for (let i = hi + 1; i < rows.length; i++) {
      const p = parseInt(String(rows[i][0]).trim(), 10);
      if (!p || p < 500 || p > 799) { if (cal[Object.keys(cal).pop()]) break; else continue; }
      const eft = isoDate(rows[i][col]);
      if (eft) cal[p] = eft;
    }
    if (Object.keys(cal).length) return cal;
  }
  return {};
}

function isoDate(v) {
  const s = String(v || '').trim();
  if (!s) return null;
  const m = s.match(/^(\d{1,2})\/(\d{1,2})\/(\d{4})$/);
  if (m) return m[3] + '-' + m[1].padStart(2, '0') + '-' + m[2].padStart(2, '0');
  const d = new Date(s);
  return isNaN(d) ? null : d.toISOString().slice(0, 10);
}

const money = v => {
  const s = String(v || '').replace(/[$,\s]/g, '');
  if (!s) return 0;
  const n = parseFloat(s);
  return isNaN(n) ? 0 : n;
};

// Read one centre tab into { childName: { center, periods: {p: cell} } }
function readTab(wb, tab) {
  const ws = wb.Sheets[tab];
  if (!ws) throw new Error('no such tab: ' + tab);
  const A = XLSX.utils.sheet_to_json(ws, { header: 1, raw: false, defval: '' });
  const children = {};
  for (let i = 0; i < A.length; i++) {
    const row = A[i];
    if (!row.some(c => /^\s*Pay Period\s*#/i.test(String(c)))) continue;
    const groups = [];
    for (let g = 0; g * 5 < row.length; g++) {
      const p = parseInt(String(row[g * 5 + 2]).trim(), 10);
      if (p >= 500 && p <= 799) groups.push({ g, period: p });
    }
    if (!groups.length) continue;
    // i+1 is the labels row; data starts at i+2 and runs to the first blank
    for (let r = i + 2; r < A.length; r++) {
      const d = A[r] || [];
      let any = false;
      for (const { g, period } of groups) {
        const name = String(d[g * 5 + 1] || '').trim();
        if (!name || /child's name/i.test(name)) continue;
        any = true;
        const c = children[name] || (children[name] = { center: tab, periods: {} });
        c.periods[period] = {
          billed: String(d[g * 5] || '').trim(),
          amount: money(d[g * 5 + 2]),
          applied: String(d[g * 5 + 3] || '').trim(),
          note: String(d[g * 5 + 4] || '').trim(),
        };
      }
      if (!any) break;
    }
  }
  return children;
}

// The period that governs "current" standing for a tab: the latest period that
// appears on the tab AND whose EFT date has already arrived. A period billed
// but not yet deposited (618 with a future EFT) must not make everyone look
// unpaid.
function governingPeriod(children, cal, today) {
  let best = 0;
  for (const c of Object.values(children))
    for (const p of Object.keys(c.periods).map(Number))
      if (cal[p] && cal[p] <= today && p > best) best = p;
  return best || null;
}

// Standing at the governing period, in the vocabulary the register shows.
function standing(cell, period, center, eft) {
  if (!cell) return { label: 'Not billed', why: 'Not on the ' + center + ' billing list for pay period ' + period + ' — the most recent one deposited.' };
  if (cell.amount > 0) return { label: 'Active', why: '$' + cell.amount.toFixed(2) + ' received for pay period ' + period + ' (EFT ' + eft + ', ' + center + ' tab).' };
  if (/no auth/i.test(cell.applied)) return { label: 'No Auth', why: 'Billed for pay period ' + period + ', but the workbook records no authorisation, so nothing was paid.' };
  if (/not found/i.test(cell.note)) return { label: 'Not Found', why: cell.note + ' — pay period ' + period + '.' };
  if (/inactive/i.test(cell.note)) return { label: 'Inactive', why: cell.note + ' — pay period ' + period + '.' };
  return { label: 'No payment', why: (cell.note || 'Nothing recorded') + ' — pay period ' + period + '.' };
}

// Most recent period on the tab that actually carries money, for the
// "last payment" columns.
function lastPaid(child, cal, today) {
  const ps = Object.keys(child.periods).map(Number)
    .filter(p => cal[p] && cal[p] <= today && child.periods[p].amount > 0)
    .sort((a, b) => a - b);
  if (!ps.length) return null;
  const p = ps[ps.length - 1];
  return { period: p, amount: child.periods[p].amount, eft: cal[p], applied: child.periods[p].applied, center: child.center };
}

// Tri-Share tab: staff name | child name | benefit status, plus a weekly or
// monthly charge column. Credentials also live on this tab - never emit them.
function readTriShare(wb) {
  const ws = wb.Sheets['TRI-SHARE'];
  if (!ws) return {};
  const A = XLSX.utils.sheet_to_json(ws, { header: 1, raw: false, defval: '' });
  const out = {};
  let center = '';
  for (const row of A) {
    const c1 = String(row[1] || '').trim();
    if (/^(MONTESSORI|NILES|PEACE)/i.test(c1) && !String(row[2] || '').trim()) { center = c1; continue; }
    const child = String(row[2] || '').trim();
    if (!child || /child name/i.test(child)) continue;
    const status = String(row[3] || '').trim();
    const hold = /HOLD/i.test(String(row[0] || ''));
    const amount = money(row[0]);
    out[child] = { center: center || null, staff: String(row[1] || '').trim(), status, hold, weekly: amount || null };
  }
  return out;
}

function load(file) {
  const wb = XLSX.readFile(file);
  return { wb, calendar: readCalendar(wb), tabs: wb.SheetNames };
}

module.exports = { load, readTab, readTriShare, governingPeriod, standing, lastPaid, isoDate, money };
