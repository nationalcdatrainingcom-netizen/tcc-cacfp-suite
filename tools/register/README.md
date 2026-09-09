# Billing register toolkit

Rebuilds a Children's Center billing register from live Playground data and the
DHS childcare billing workbook, and republishes it to the artifact URL it
already has.

    cd tools/register && npm i
    node render.js --config peace.json --raw /tmp/reg-peace/raw --out /tmp/register.html

`render.js` is deterministic: it only reads a staging directory. Filling that
directory is the agent-driven step and is written up in
`.claude/skills/tcc-billing-register/SKILL.md` — follow it, don't improvise.

| file | what it does |
|---|---|
| `peace.json`, `niles.json` | per-centre config: schoolId, artifact URL, DHS tabs, attendance cut-off |
| `dhs.js` | reads the DHS workbook **.xlsx** — tabs, pay-period calendar, CDC standing, Tri-Share status |
| `build.js` | library: CSV readers, ledger aggregation, plan derivation, attendance |
| `render.js` | CLI: joins everything, fills `template.html`, prints a summary |
| `template.html` | the page, with `{{TOKENS}}` and a `CFG` object so both centres share it |

Its dependencies are declared here rather than in the app's own `package.json`,
so installing them never touches what the deployed server runs.

**The workbook holds live credentials** on its *Billing Instructions* and
*TRI-SHARE* tabs — MiLogin, Kangarootime and Tri-Share portal logins, passwords,
provider IDs and PINs. `dhs.js` reads neither. Nothing from those tabs may reach
an artifact, a document or a commit.
