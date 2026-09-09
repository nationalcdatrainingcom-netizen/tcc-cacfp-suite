---
name: tcc-billing-register
description: Rebuild and republish a Children's Center billing register artifact from live Playground data and the DHS childcare billing workbook. Use for the weekly Tuesday refresh, when Mary asks to update, refresh or rebuild the billing register for Peace/Montessori-at-Peace or Niles, or when she asks what a centre has billed, received and is owed per child. Takes a centre id (peace or niles).
---

# TCC billing register — weekly rebuild

Rebuilds one centre's register and republishes it **to the artifact URL it already
has**, so Mary's bookmark, her saved payment methods and the page's comment
history all survive.

Everything deterministic lives in `tools/register/`. The only judgement steps are
fetching the raw data and eyeballing the result before publishing.

## 0. Pick the centre

`tools/register/peace.json` and `tools/register/niles.json` hold the schoolId,
the artifact URL, the DHS tabs, the attendance cut-off and the classroom rules.
Read the config first; never hard-code any of it.

```bash
cd tools/register && npm i --no-audit --no-fund     # installs xlsx locally
CFG=peace.json          # or niles.json
RAW=/tmp/reg-$(node -p "require('./'+process.env.CFG).id")/raw
mkdir -p "$RAW/attendance"
```

Set `asOf` in the config to today's date (`YYYY-MM-DD`) before building, or the
run will date itself from the machine clock. Every derived figure keys off it.

## 1. Fetch (the only agent-driven step)

Make these Playground MCP calls with `schoolId` from the config. **Use
`format: "csv"`** — it is far more compact than JSON, and large results are
saved to a file automatically. After each call, copy that file into the staging
directory; if a result came back inline instead, write it there yourself with a
heredoc. Appending several pages into one file is fine — the reader skips
repeated header rows.

| Save as | Call |
|---|---|
| `$RAW/classrooms.csv` | `list_classrooms` · `limit: 100` · fields `classroomId,name,active` |
| `$RAW/students.csv` | `list_students` · `limit: 400` · fields `studentId,accountId,name,currentClassroomId,dob,firstDay,active,billingFrequency` |
| `$RAW/accounts.csv` | `list_family_accounts` · `limit: 400` · fields `accountId,accountNumber,name,billingFrequency,isAutopayOn,autopayAmount` |
| `$RAW/debits.NN.csv` | `list_payments` · `type: "debit"` · `paymentLimit: 500` · fields `paymentId,studentId,due,postDate,itemName,amount,discounts,status,subsidyAgencyId` |
| `$RAW/credits.NN.csv` | `list_payments` · `type: "credit"` · `paymentLimit: 500` · fields `paymentId,studentId,date,amount,status,creditType,paymentMethodType,description,subsidyAgencyId` |
| `$RAW/aging.json` | `run_report` · `reportType: "aging"` (no dates = as of today) |
| `$RAW/attendance/NN.json` | `run_report` · `reportType: "attendanceOverview"`, **two months at a time** from the config's `attendanceFrom` to today |

**Keep following the cursors.** `list_students`, `list_family_accounts` and
`list_payments` all paginate. Repeat with `startAfter` / `debitStartAfter` /
`creditStartAfter` until the response carries no `nextStartAfter`,
`nextDebitStartAfter` or `nextCreditStartAfter`. A ledger fetched halfway gives
wrong balances for everyone, silently. Number the files `debits.01.csv`,
`debits.02.csv`, … so nothing overwrites.

A full-year `attendanceOverview` times out. Two-month windows do not.

**If the config has `priorSchoolId`** (Peace was merged with the old Montessori
Children's Center record), repeat `classrooms / students / debits / credits` and
the attendance windows for that schoolId into `$RAW/prior/`. Its figures are
reported per child but deliberately kept out of the centre totals.

Then the DHS workbook, via Google Drive:

```
download_file_content  fileId = <dhsFileId from the config>
                       exportMimeType = application/vnd.openxmlformats-officedocument.spreadsheetml.sheet
```

The response is base64 JSON saved to a file; decode it to `$RAW/dhs.xlsx`:

```bash
node -e 'const fs=require("fs");const j=JSON.parse(fs.readFileSync(process.argv[1],"utf8"));
 fs.writeFileSync(process.argv[2],Buffer.from(j.content,"base64"))' <saved-file> "$RAW/dhs.xlsx"
```

Export the **.xlsx**, never the plain-text rendering. The text export of this
sheet truncates part-way through and silently drops later pay periods — that
mistake once put every Peace child three months out of date.

## 2. Build

```bash
node render.js --config $CFG --raw "$RAW" --out /tmp/register.html
```

It prints a JSON summary — child count, billed, received, owed, weekly and
monthly tuition, status split, CDC standing split, the governing pay period, and
any warnings. Read it.

## 3. Check before publishing

Stop and investigate rather than publishing if:

- **Child count moved by more than ~10%** week on week without an obvious reason.
- **Billed or received fell.** Both are cumulative; they should only ever rise.
- **`reconMismatches` jumped.** That is billed-minus-received disagreeing with
  Playground's own aging report — usually a half-fetched ledger.
- **A warning mentions a missing file.** A missing `dhs.xlsx` silently turns the
  whole CDC column to N/A; a missing `prior/` erases every Montessori history.
- **`dhsGoverningPeriod` went backwards**, or is more than ~5 weeks before today.

Render it once and look at it before publishing:

```bash
node -e 'const{chromium}=require("playwright-core");(async()=>{const b=await chromium.launch({executablePath:"/opt/pw-browsers/chromium-1194/chrome-linux/chrome"});
const p=await b.newPage({viewport:{width:1500,height:1000}});const e=[];p.on("pageerror",x=>e.push(String(x)));
await p.goto("file:///tmp/register.html");await p.waitForTimeout(1200);
console.log("errors:",e.length?e:"none","rows:",await p.locator("tbody tr.row").count());
await p.screenshot({path:"/tmp/register.png"});await b.close();})();'
```

Zero page errors, and the row count must match the summary.

## 4. Publish to the existing artifact

```
Artifact  file_path = /tmp/register.html
          url       = <artifactUrl from the config>
          label     = "Weekly refresh <date>"
```

Pass `url`. Publishing without it creates a **second** artifact and orphans
Mary's saved payment methods. Do not pass `favicon` on a refresh, and do not
pass `capabilities` — omitting it carries `db` and `downloads` forward. If the
config's `artifactUrl` is null, this centre has no register yet: create one,
pass `capabilities: {"db":{},"downloads":true}` and the config's `favicon`, then
write the new URL back into the config and commit it.

## 5. Report

Say what changed since last week: child count, billed, received, owed, and
anything newly wrong — children attending with no charge running, CDC families
whose payment stopped, failed autopays. Lead with what needs Mary's attention,
not with the fact that the job ran. If nothing needs attention, one line is
enough.

## The payment-method column

Values are stored in the artifact's own shared database, not in the HTML, so a
rebuild never disturbs them. `render.js` only ever fills the *suggestion* shown
in a dashed italic box; a value Mary has confirmed always wins.

Suggestions come from evidence, strongest first: a live CDC payment in the
current deposit → a Tri-Share tab entry marked Active → a Tri-Share or GSRP rate
name on the ledger → the Staff Free Rate → an "Early Pay" line (Pre-pay) → a
charge tagged to a subsidy agency. Pokagon, Owner Rate and Private pay appear
nowhere in any system and are Mary's to set.

To read or change stored values: `Artifact` with `action: "read_db"` /
`"write_db"`, `collection: "funding"`, `doc_id` = the studentId.

## The CDC column

Read from the workbook tabs named in the config, at the **governing pay
period** — the most recent one on the tab whose Check/EFT date has actually
arrived. A period that is billed but not yet deposited must not make everyone
look unpaid.

`Active` means money is logged for that period. `No Auth`, `Not Found`,
`Inactive`, `No payment` and `Not billed` all mean a CDC family with no current
payment and print red. `N/A` is a family the workbook does not bill.

## Never

- Never put anything from the workbook's **Billing Instructions** or
  **TRI-SHARE** tabs into an artifact, a document, a commit or a chat reply
  beyond what is needed. Both hold live portal logins, passwords, provider IDs
  and PINs for MiLogin, Kangarootime and the Tri-Share portal. The parser reads
  the Tri-Share *benefit status* only, and never the credential columns.
- Never publish without `url` when the config has one.
- Never change a payment method Mary has confirmed without saying so and why.
