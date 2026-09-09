// Build one centre's billing register HTML from a staging directory of raw
// Playground exports plus the DHS billing workbook.
//
//   node build.js --config peace.json --raw ./raw --out register.html
//
// Everything here is deterministic. The only agent-driven step is filling the
// staging directory; see .claude/skills/tcc-billing-register/SKILL.md.
const fs = require('fs');
const path = require('path');
const DHS = require('./dhs.js');

// "Today" is set once by the caller so every derived date agrees.
let TODAY = Date.now();
function setToday(isoDay) { TODAY = Date.parse(isoDay + 'T23:59:59Z'); return TODAY; }

// ---------- csv ----------
function splitCsvLine(l) {
  const o = []; let c = '', q = false;
  for (let i = 0; i < l.length; i++) {
    const ch = l[i];
    if (q) { if (ch === '"') { if (l[i + 1] === '"') { c += '"'; i++; } else q = false; } else c += ch; }
    else { if (ch === '"') q = true; else if (ch === ',') { o.push(c); c = ''; } else c += ch; }
  }
  o.push(c); return o;
}
// Read one or more MCP csv dumps. Each may carry a metadata line, a "data:"
// marker and its own header row; header rows repeat when pages are appended.
function readCsv(dir, name, keyCol) {
  const files = fs.readdirSync(dir).filter(f => f === name || f.startsWith(name.replace(/\.csv$/, '') + '.'))
    .filter(f => f.endsWith('.csv')).sort();
  if (!files.length) return [];
  const rows = []; let header = null;
  for (const f of files) {
    for (const raw of fs.readFileSync(path.join(dir, f), 'utf8').split('\n')) {
      const line = raw.replace(/\r$/, '');
      if (!line.trim()) continue;
      if (line.startsWith('{') || line.trim() === 'data:') continue;
      const cells = splitCsvLine(line);
      if (cells.includes(keyCol)) { header = cells; continue; }   // (repeated) header
      if (!header) continue;
      const r = {}; header.forEach((h, i) => r[h] = cells[i] === undefined ? '' : cells[i]);
      rows.push(r);
    }
  }
  return rows;
}
const num = v => { const n = parseFloat(String(v || '').replace(/[$,]/g, '')); return isNaN(n) ? 0 : n; };
const int = v => { const n = parseInt(String(v || ''), 10); return isNaN(n) ? null : n; };
const iso = t => t ? new Date(+t).toISOString().slice(0, 10) : null;
const ymk = t => { const d = new Date(+t); return d.getUTCFullYear() + '-' + String(d.getUTCMonth() + 1).padStart(2, '0'); };
// discounts are "discountId:amount", percentages suffixed %
function discountOf(amount, ds) {
  let d = 0;
  if (ds) String(ds).split('|').forEach(x => {
    const v = x.split(':')[1] || '';
    if (v.endsWith('%')) d += Math.round(amount * parseFloat(v) / 100); else d += (+v || 0);
  });
  return d;
}

// ---------- load one school's ledger ----------
function loadSchool(dir) {
  const classrooms = {};
  readCsv(dir, 'classrooms.csv', 'classroomId').forEach(r => classrooms[r.classroomId] = r.name);
  const students = readCsv(dir, 'students.csv', 'studentId');
  const accounts = {};
  readCsv(dir, 'accounts.csv', 'accountId').forEach(r => accounts[r.accountId] = r);

  const debits = [], seenD = new Set();
  readCsv(dir, 'debits.csv', 'paymentId').forEach(r => {
    if (!r.paymentId || seenD.has(r.paymentId)) return; seenD.add(r.paymentId);
    const amount = int(r.amount) || 0, discount = discountOf(amount, r.discounts);
    debits.push({
      paymentId: r.paymentId, studentId: r.studentId, itemName: r.itemName || '(unnamed)',
      due: int(r.due), postDate: int(r.postDate), amount, discount, net: amount - discount,
      subsidyAgencyId: r.subsidyAgencyId || '', status: r.status || '',
    });
  });
  const credits = [], seenC = new Set();
  readCsv(dir, 'credits.csv', 'paymentId').forEach(r => {
    if (!r.paymentId || seenC.has(r.paymentId)) return; seenC.add(r.paymentId);
    credits.push({
      paymentId: r.paymentId, studentId: r.studentId, date: int(r.date), amount: int(r.amount) || 0,
      status: r.status || '', creditType: r.creditType || '', paymentMethodType: r.paymentMethodType || '',
      description: r.description || '', subsidyAgencyId: r.subsidyAgencyId || '',
    });
  });
  return { classrooms, students, accounts, debits, credits };
}

// ---------- attendance ----------
const MON = { Jan: 0, Feb: 1, Mar: 2, Apr: 3, May: 4, Jun: 5, Jul: 6, Aug: 7, Sep: 8, Oct: 9, Nov: 10, Dec: 11 };
function lastPresent(dir) {
  const out = {};
  const adir = path.join(dir, 'attendance');
  if (!fs.existsSync(adir)) return out;
  for (const f of fs.readdirSync(adir).filter(f => f.endsWith('.json'))) {
    let d;
    try { d = JSON.parse(fs.readFileSync(path.join(adir, f), 'utf8')); } catch (e) { continue; }
    d = d.data || d;
    const rows = d.rows, cr = d.csvRows;
    if (!rows || !cr) continue;
    const hi = cr.findIndex(r => r && r[2] === 'Last name');
    if (hi < 0) continue;
    const hdr = cr[hi], tp = hdr.indexOf('Total Present');
    const days = hdr.slice(3, tp < 0 ? undefined : tp);
    const meta = cr[0] || [], sd = meta[4] || '';
    const [sm, , sy] = String(sd).split('/');
    const dates = days.map(lbl => {
      const p = String(lbl).trim().split(/\s+/);
      const mo = MON[p[1]], dd = +p[2];
      let yr = +sy; if (mo < (+sm - 1)) yr = +sy + 1;
      return new Date(Date.UTC(yr, mo, dd)).toISOString().slice(0, 10);
    });
    rows.forEach((r, i) => {
      const row = cr[hi + 1 + i];
      if (!row) return;
      if ((row[1] || '').trim() !== (r.firstName || '').trim()) return;
      for (let j = days.length - 1; j >= 0; j--) {
        if (row[3 + j] === 'P') {
          if (!out[r.studentId] || dates[j] > out[r.studentId]) out[r.studentId] = dates[j];
          break;
        }
      }
    });
  }
  return out;
}

// ---------- aggregate one student ----------
const PLAN_WINDOW_DAYS = 45;
function aggregate(school, aging) {
  const byS = (a) => a.reduce((o, r) => { (o[r.studentId] = o[r.studentId] || []).push(r); return o; }, {});
  const dS = byS(school.debits), cS = byS(school.credits);
  const posted = school.debits.filter(d => d.postDate && d.postDate <= TODAY);
  const pS = byS(posted);
  const famCount = {};
  school.students.forEach(r => famCount[r.accountId] = (famCount[r.accountId] || 0) + 1);

  return school.students.map(r => {
    const acct = school.accounts[r.accountId] || {};
    const pd = pS[r.studentId] || [], cr = cS[r.studentId] || [], ad = dS[r.studentId] || [];

    const billedGross = pd.reduce((s, d) => s + d.amount, 0);
    const billedDisc = pd.reduce((s, d) => s + d.discount, 0);
    const billedByItem = {};
    pd.forEach(d => {
      const k = d.itemName;
      (billedByItem[k] = billedByItem[k] || { item: k, n: 0, total: 0, unit: d.net });
      billedByItem[k].n++; billedByItem[k].total += d.net;
    });

    const ok = cr.filter(c => c.status === 'succeeded');
    const parentPaid = ok.filter(c => c.creditType === 'payment').reduce((s, c) => s + c.amount, 0);
    const adjCredits = ok.filter(c => c.creditType !== 'payment').reduce((s, c) => s + c.amount, 0);
    const methods = {};
    ok.filter(c => c.creditType === 'payment').forEach(c => {
      const m = c.paymentMethodType || 'Other'; methods[m] = (methods[m] || 0) + c.amount;
    });
    const creditNotes = [...new Set(ok.filter(c => c.creditType !== 'payment').map(c => c.description).filter(Boolean))];
    const lastOk = ok.length ? ok.reduce((a, b) => (a.date > b.date ? a : b)) : null;

    // current plan: every rate still charging inside the window or scheduled ahead
    const WINDOW = TODAY - PLAN_WINDOW_DAYS * 86400000;
    const groups = {};
    ad.forEach(d => { if (!d.due) return; (groups[d.itemName] = groups[d.itemName] || { item: d.itemName, rows: [] }).rows.push(d); });
    const plan = [];
    Object.values(groups).forEach(g => {
      g.rows.sort((a, b) => a.due - b.due);
      const last = g.rows[g.rows.length - 1];
      if (last.due < WINDOW) return;
      const gaps = [];
      for (let i = 1; i < g.rows.length; i++) gaps.push(g.rows[i].due - g.rows[i - 1].due);
      gaps.sort((a, b) => a - b);
      const days = Math.round((gaps.length ? gaps[Math.floor(gaps.length / 2)] : 0) / 86400000);
      const cadence = g.rows.length < 2 ? 'One-time' : days <= 9 ? 'Weekly' : days <= 17 ? 'Bi-weekly' : days <= 45 ? 'Monthly' : 'Periodic';
      const future = g.rows.filter(x => x.due > TODAY);
      plan.push({
        item: g.item, unit: last.net, gross: last.amount, discount: last.discount, cadence,
        charged: g.rows.length, scheduledAhead: future.length,
        nextDue: iso(future.length ? future[0].due : null), lastDue: iso(last.due),
        subsidy: !!last.subsidyAgencyId,
      });
    });
    plan.sort((a, b) => b.unit - a.unit || a.item.localeCompare(b.item));
    const weeklyRate = plan.reduce((s, p) => s + (p.cadence === 'Weekly' ? p.unit : p.cadence === 'Bi-weekly' ? Math.round(p.unit / 2) : 0), 0);
    const monthlyRate = plan.reduce((s, p) => s + (p.cadence === 'Monthly' ? p.unit : 0), 0);

    const billed = billedGross - billedDisc;
    const received = parentPaid + adjCredits;
    const ledgerBal = billed - received;
    const pgBal = aging[r.studentId] === undefined ? null : aging[r.studentId];

    return {
      studentId: r.studentId, accountId: r.accountId, name: r.name,
      classroom: school.classrooms[r.currentClassroomId || r.classroomId] || '(no classroom)',
      dob: r.dob, firstDay: int(r.firstDay),
      familyName: acct.name || '(no name on account)', accountNumber: acct.accountNumber || '',
      familySize: famCount[r.accountId] || 1,
      billingFrequency: r.billingFrequency || acct.billingFrequency || '',
      autopayOn: String(acct.isAutopayOn) === 'true',
      autopayAmount: acct.autopayAmount === 'balance' ? 'Full balance' : acct.autopayAmount ? '$' + (int(acct.autopayAmount) / 100).toFixed(2) : '',
      plan, planCount: plan.length, weeklyRate, monthlyRate,
      weeklyEquiv: weeklyRate + Math.round(monthlyRate * 12 / 52),
      lastChargeDate: iso(pd.length ? Math.max(...pd.map(d => d.postDate || d.due)) : null),
      billed, billedDisc, billedItems: Object.values(billedByItem).sort((a, b) => b.total - a.total),
      chargeCount: pd.length,
      firstCharge: iso(pd.length ? Math.min(...pd.map(d => d.postDate || d.due)) : null),
      received, parentPaid, adjCredits,
      pendingAmt: cr.filter(c => c.status === 'pending').reduce((s, c) => s + c.amount, 0),
      failedAmt: cr.filter(c => c.status === 'failed').reduce((s, c) => s + c.amount, 0),
      failedCount: cr.filter(c => c.status === 'failed').length,
      methods, creditNotes,
      herePay: lastOk ? { date: iso(lastOk.date), amt: lastOk.amount, via: lastOk.paymentMethodType || 'Credit', kind: lastOk.creditType } : null,
      ledgerBal, pgBal, reconDiff: pgBal === null ? null : ledgerBal - pgBal,
      series: (() => {
        const s = {};
        pd.forEach(d => { const k = ymk(d.postDate || d.due); (s[k] = s[k] || { billed: 0, received: 0 }).billed += d.net; });
        ok.forEach(c => { const k = ymk(c.date); (s[k] = s[k] || { billed: 0, received: 0 }).received += c.amount; });
        return s;
      })(),
    };
  });
}

module.exports = { loadSchool, aggregate, lastPresent, readCsv, splitCsvLine, iso, int, num, discountOf, setToday, getToday: () => TODAY, DHS };
