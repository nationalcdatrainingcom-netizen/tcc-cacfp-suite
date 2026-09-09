#!/usr/bin/env node
// Turn a staging directory into one centre's finished register HTML.
//
//   node render.js --config peace.json --raw ./raw --out register.html
//
// Reads: raw/{students,accounts,classrooms,debits,credits}.csv, raw/aging.json,
// raw/attendance/*.json, raw/dhs.xlsx, and optionally raw/prior/ holding the
// same ledger files for a merged legacy school.
const fs = require('fs');
const path = require('path');
const B = require('./build.js');
const DHS = require('./dhs.js');

const arg = n => { const i = process.argv.indexOf('--' + n); return i > 0 ? process.argv[i + 1] : null; };

const LONG = d => {
  const dt = new Date(d + 'T12:00:00Z');
  const day = ['Sunday', 'Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday'][dt.getUTCDay()];
  const mon = ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December'][dt.getUTCMonth()];
  return day + ', ' + dt.getUTCDate() + ' ' + mon + ' ' + dt.getUTCFullYear();
};
const LONGNODAY = d => LONG(d).replace(/^\w+,\s*/, '');
const SHORTMON = d => { const dt = new Date(d + 'T12:00:00Z');
  return ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'][dt.getUTCMonth()] + ' ' + dt.getUTCFullYear(); };
const norm = s => String(s || '').toLowerCase().replace(/[^a-z]/g, '');

function main() {
  const cfgFile = arg('config'), RAW = arg('raw'), OUT = arg('out');
  if (!cfgFile || !RAW || !OUT) { console.error('usage: render.js --config c.json --raw ./raw --out out.html'); process.exit(1); }
  const cfg = JSON.parse(fs.readFileSync(cfgFile, 'utf8'));
  const asOf = cfg.asOf || new Date().toISOString().slice(0, 10);
  B.setToday(asOf);
  const TODAY = B.getToday();
  const warn = [];

  // ---------- this centre ----------
  const school = B.loadSchool(RAW);
  if (!school.students.length) throw new Error('no students in ' + RAW + '/students.csv');
  const aging = {};
  const agingFile = path.join(RAW, 'aging.json');
  if (fs.existsSync(agingFile)) {
    const j = JSON.parse(fs.readFileSync(agingFile, 'utf8'));
    (j.data && j.data.data ? j.data.data : j.data || []).forEach(r => { if (r.studentId) aging[r.studentId] = r.total; });
  } else warn.push('no aging.json — the reconciliation check is skipped');

  // active children only; drop obvious non-children
  const skip = new RegExp(cfg.excludeNames || '^(test student|strong beginnings)', 'i');
  school.students = school.students.filter(s => String(s.active) === 'true' && !skip.test(s.name || ''));

  let out = B.aggregate(school, aging);

  // ---------- prior (merged) school ----------
  const priorDir = path.join(RAW, 'prior');
  const priorByName = {};
  if (cfg.priorName && fs.existsSync(priorDir)) {
    const p = B.loadSchool(priorDir);
    const pAgg = B.aggregate(p, {});
    pAgg.forEach(s => {
      if (!s.chargeCount && !s.received) return;
      const k = norm(s.name);
      const e = priorByName[k] || (priorByName[k] = { billed: 0, received: 0, charges: 0, items: [], notes: [], pay: null });
      e.billed += s.billed; e.received += s.received; e.charges += s.chargeCount;
      e.items = [...new Set([...e.items, ...s.billedItems.map(b => b.item)])];
      e.notes = [...new Set([...e.notes, ...s.creditNotes])];
      if (s.herePay && (!e.pay || s.herePay.date > e.pay.date)) e.pay = s.herePay;
    });
  } else if (cfg.priorName) warn.push('priorName is set but ' + priorDir + ' is missing — no prior history merged');

  // ---------- attendance ----------
  const att = B.lastPresent(RAW);
  const attPrior = fs.existsSync(priorDir) ? B.lastPresent(priorDir) : {};
  const attFrom = cfg.attendanceFrom || null;

  // ---------- DHS workbook ----------
  let dhsIdx = {}, gov = {}, cal = {}, triShare = {};
  const book = path.join(RAW, 'dhs.xlsx');
  if (fs.existsSync(book)) {
    const { wb, calendar } = DHS.load(book); cal = calendar;
    for (const tab of (cfg.dhsTabs || [])) {
      if (!wb.SheetNames.includes(tab)) { warn.push('DHS workbook has no "' + tab + '" tab'); continue; }
      const ch = DHS.readTab(wb, tab);
      gov[tab] = DHS.governingPeriod(ch, calendar, asOf);
      for (const [n, c] of Object.entries(ch)) dhsIdx[norm(n)] = Object.assign({ dhsName: n }, c);
    }
    triShare = DHS.readTriShare(wb);
  } else warn.push('no dhs.xlsx — the CDC column will read N/A for everyone');
  const tsIdx = {}; for (const [n, v] of Object.entries(triShare)) tsIdx[norm(n)] = v;

  // ---------- join ----------
  out.forEach(s => {
    const k = norm(s.name);
    const pr = priorByName[k];
    s.priorBilled = pr ? pr.billed : 0; s.priorReceived = pr ? pr.received : 0;
    s.priorItems = pr ? pr.items : []; s.priorNotes = pr ? pr.notes : []; s.priorCharges = pr ? pr.charges : 0;
    s.hasPrior = !!pr;
    s.priorPay = pr && pr.pay ? pr.pay : null;
    s.totalBilled = s.billed + s.priorBilled;
    s.totalReceived = s.received + s.priorReceived;
    s.totalBal = s.totalBilled - s.totalReceived;

    // attendance: the later of this centre and the prior record
    const a = att[s.studentId] || null, b = attPrior[s.studentId] || null;
    s.lastAtt = a && b ? (a > b ? a : b) : (a || b);
    s.lastAttSrc = s.lastAtt && b && s.lastAtt === b && s.lastAtt !== a ? 'prior' : 'here';
    s.attGap = s.lastAtt ? Math.round((TODAY - Date.parse(s.lastAtt + 'T12:00:00Z')) / 86400000) : null;

    // CDC standing from the workbook
    const r = dhsIdx[k];
    if (r) {
      const g = gov[r.center];
      const st = DHS.standing(r.periods[g], g, r.center, cal[g]);
      s.cdc = { label: st.label, why: st.why, period: g, center: r.center, eft: cal[g], amount: r.periods[g] ? r.periods[g].amount : 0 };
      const lp = DHS.lastPaid(r, cal, asOf);
      s.cdcPay = lp ? { date: lp.eft, amt: Math.round(lp.amount * 100), period: lp.period, center: lp.center, applied: lp.applied } : null;
    } else { s.cdc = null; s.cdcPay = null; }

    // headline last payment: whichever source holds the latest settled money
    const cands = [];
    if (s.herePay) cands.push({ ...s.herePay, src: 'here' });
    if (s.priorPay) cands.push({ ...s.priorPay, src: 'prior' });
    if (s.cdcPay) cands.push({ date: s.cdcPay.date, amt: s.cdcPay.amt, via: 'DHS CDC (EFT)', kind: 'subsidy', src: 'DHS/CDC' });
    if (cands.length) {
      cands.sort((x, y) => (x.date < y.date ? 1 : x.date > y.date ? -1 : 0));
      const w = cands[0];
      s.lastPayment = w.date; s.lastPayAmt = w.amt; s.lastPayVia = w.via; s.lastPayKind = w.kind; s.lastPaySrc = w.src;
      s.payGap = Math.round((TODAY - Date.parse(w.date + 'T12:00:00Z')) / 86400000);
    } else { s.lastPayment = null; s.lastPayAmt = null; s.lastPayVia = null; s.lastPayKind = null; s.lastPaySrc = null; s.payGap = null; }

    // status
    const zeroRatePlan = s.planCount > 0 && s.plan.every(p => p.unit === 0);
    s.zeroRate = zeroRatePlan || (s.planCount === 0 && s.chargeCount > 0 && s.billed === 0)
      || (s.planCount === 0 && s.chargeCount === 0 && s.hasPrior && s.priorBilled === 0 && s.priorCharges > 0);
    s.status = s.planCount > 0 ? (zeroRatePlan ? 'zero-rate' : 'active-plan')
      : (s.chargeCount > 0 ? (s.billed === 0 ? 'zero-rate' : 'stale')
        : (s.hasPrior ? (s.priorBilled === 0 && s.priorCharges > 0 ? 'zero-rate' : 'transferred-unbilled')
          : 'no-billing-set-up'));

    // payment-method suggestion, strongest evidence first
    const rates = [...s.plan.map(p => p.item), ...s.billedItems.map(b => b.item)].join(' ');
    const ts = tsIdx[k];
    let sug = '', why = '';
    if (s.cdc && s.cdc.label === 'Active') { sug = 'CDC'; why = 'a CDC payment in the latest deposit (period ' + s.cdc.period + ')'; }
    else if (ts && /active/i.test(ts.status)) { sug = 'TriShare'; why = 'listed Active on the workbook’s Tri-Share tab'; }
    else if (/tri-?share/i.test(rates)) { sug = 'TriShare'; why = 'a Tri-Share rate on the ledger'; }
    else if (/gsrp/i.test(rates)) { sug = 'GSRP'; why = 'a GSRP rate on the ledger'; }
    else if (/free rate|staff/i.test(rates)) { sug = 'Staff - does not qualify for subsidy'; why = 'the Staff Free Rate on the ledger'; }
    else if (/early pay/i.test(rates)) { sug = 'Pre-pay'; why = 'an "Early Pay" charge line'; }
    else if (s.plan.some(p => p.subsidy) || /cdc/i.test(rates) || s.creditNotes.some(t => /cdc/i.test(t))) {
      if (s.cdc) { sug = ''; why = 'a CDC rate was used before, but no CDC payment in the latest deposit'; }
      else { sug = 'CDC'; why = 'charges tagged to a subsidy agency'; }
    }
    s.fundSuggest = sug; s.fundWhy = why; s.fundAlso = [];

    // a child who carries a CDC label but is nowhere in the workbook
    if (!s.cdc && (sug === 'CDC' || why.startsWith('a CDC rate was used before'))) {
      s.cdc = { label: 'Not Found', why: 'A CDC rate appears on the Playground ledger, but there is no record of this child anywhere in the DHS billing workbook.', period: null, center: null, eft: null, amount: 0 };
    }
  });

  // ---------- attendance cut-off ----------
  const before = out.length;
  if (cfg.cutoff) out = out.filter(s => s.lastAtt && s.lastAtt >= cfg.cutoff);
  const excluded = before - out.length;
  out.sort((a, b) => a.name.localeCompare(b.name));

  // ---------- totals ----------
  const sum = (f) => out.reduce((s, x) => s + f(x), 0);
  const T = {
    students: out.length,
    billed: sum(x => x.billed), received: sum(x => x.received),
    parentPaid: sum(x => x.parentPaid), adjCredits: sum(x => x.adjCredits),
    outstanding: sum(x => Math.max(0, x.ledgerBal)), creditBal: sum(x => Math.min(0, x.ledgerBal)),
    weeklyRate: sum(x => x.weeklyRate), monthlyRate: sum(x => x.monthlyRate),
    weeklyEquiv: sum(x => x.weeklyEquiv),
    nWeekly: out.filter(x => x.weeklyRate).length, nMonthly: out.filter(x => x.monthlyRate).length,
    withPrior: out.filter(x => x.hasPrior).length,
    paid30: out.filter(x => x.payGap !== null && x.payGap <= 30).length,
    neverPaid: out.filter(x => !x.lastPayment).length,
    byStatus: out.reduce((a, x) => { a[x.status] = (a[x.status] || 0) + 1; return a; }, {}),
    recon: out.filter(x => x.reconDiff !== null && Math.abs(x.reconDiff) > 100).length,
    fromPrior: out.filter(x => x.hasPrior).length,
  };
  const reconOf = out.filter(x => x.reconDiff !== null && Math.abs(x.reconDiff) <= 100).length;

  // monthly series for the chart
  const monthly = {};
  out.forEach(s => Object.entries(s.series).forEach(([k, v]) => {
    const m = monthly[k] || (monthly[k] = { m: k, billed: 0, received: 0 });
    m.billed += v.billed; m.received += v.received;
  }));
  const months = Object.values(monthly).sort((a, b) => a.m.localeCompare(b.m));

  const classroomList = [...new Set(out.map(s => s.classroom))].sort();
  const govTab = (cfg.dhsTabs || []).find(t => gov[t]) || null;

  // ---------- payload ----------
  out.forEach(s => { delete s.series; delete s.accountId; });
  const DATA = { generated: asOf, cutoff: cfg.cutoff || null, students: out, totals: T, monthly: months, classrooms: classroomList };
  const CFG = {
    center: cfg.center, centerShort: cfg.centerShort || cfg.center,
    asOf, asOfLong: LONG(asOf),
    cutoffLong: cfg.cutoff ? LONGNODAY(cfg.cutoff) : 'the start of the record',
    attFromLong: attFrom ? LONGNODAY(attFrom) : 'the start of the attendance record',
    attFromShort: attFrom ? SHORTMON(attFrom) : 'the start of the record',
    priorName: cfg.priorName || null,
    dhsBook: cfg.dhsBook || 'DHS childcare billing workbook',
    dhsTab: govTab || '', dhsPeriod: govTab ? gov[govTab] : null, dhsEft: govTab ? cal[gov[govTab]] : null,
    excluded: excluded || 0, reconOf,
  };

  let html = fs.readFileSync(path.join(__dirname, 'template.html'), 'utf8');
  html = html
    .replace(/\{\{TITLE\}\}/g, cfg.title || (cfg.centerShort || cfg.center) + ' Billing Register')
    .replace(/\{\{EYEBROW\}\}/g, cfg.eyebrow || cfg.center)
    .replace(/\{\{ASOF_LONG\}\}/g, CFG.asOfLong)
    .replace(/\{\{CUTOFF_LONG\}\}/g, CFG.cutoffLong)
    .replace('/*__CFG__*/', JSON.stringify(CFG))
    .replace('/*__DATA__*/', JSON.stringify(DATA));
  fs.writeFileSync(OUT, html);

  console.log(JSON.stringify({
    centre: cfg.center, asOf, children: out.length, excludedByCutoff: excluded,
    billed: (T.billed / 100).toFixed(2), received: (T.received / 100).toFixed(2),
    owed: (T.outstanding / 100).toFixed(2), credit: (T.creditBal / 100).toFixed(2),
    weeklyTuition: (T.weeklyRate / 100).toFixed(2), monthlyTuition: (T.monthlyRate / 100).toFixed(2),
    byStatus: T.byStatus, reconMismatches: T.recon,
    cdc: out.reduce((a, s) => { const k = s.cdc ? s.cdc.label : 'N/A'; a[k] = (a[k] || 0) + 1; return a; }, {}),
    dhsGoverningPeriod: CFG.dhsPeriod, dhsEft: CFG.dhsEft,
    bytes: fs.statSync(OUT).size, warnings: warn,
  }, null, 1));
  if (warn.length) console.error('\nWARNINGS:\n - ' + warn.join('\n - '));
}

module.exports = { main };
if (require.main === module) main();
