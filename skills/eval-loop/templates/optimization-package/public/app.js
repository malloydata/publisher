// The package's one data app: both optimization loops (quality, and speed with
// cost) for one served package, in five tabs, each number a click away from
// what is behind it. It reads ../optimization.malloy and computes nothing: every
// rate, saving, split, frontier and overlap is a measure or dimension there. The
// page fetches views, formats them and lays them out. DOM is built with
// textContent only. A tab and a drill-down are addressed by the URL hash, so
// either can be linked: #quality/answer/<run>/<question>, #cost/option/<sim>/<option>.
const O = "optimization.malloy";

// ------------------------------------------------------------------ helpers
const el = (tag, cls, text) => {
  const n = document.createElement(tag);
  if (cls) n.className = cls;
  if (text != null) n.textContent = text;
  return n;
};
const has = (v) => v != null && v !== "";
const pct = (v) => (has(v) ? `${Math.round(v * 100)}%` : "n/a");
const num = (v, d = 0) => (has(v) ? Number(v).toLocaleString("en-US", { maximumFractionDigits: d }) : "");
const ms = (v) => (!has(v) ? "" : v >= 10000 ? `${num(v / 1000, 1)} s` : `${num(v)} ms`);
const secs = (v) => (has(v) ? `${num(v, Math.abs(v) < 10 ? 1 : 0)} s` : "");
// Bytes in decimal units, as warehouses bill them. Unknown is said, never 0.
const bytes = (v) => (!has(v) ? "unknown" : Math.abs(v) >= 1e12 ? `${num(v / 1e12, 2)} TB`
  : Math.abs(v) >= 1e9 ? `${num(v / 1e9, 2)} GB` : `${num(v / 1e6, 1)} MB`);
// Bytes a day with a warning when some queries reported none.
const scanned = (v, unknown) => (unknown ? `${bytes(v)} + ${unknown} unknown` : bytes(v));
// Warehouse bytes a day for queries and builds, or null when either is unknown.
const scanDay = (x) => (has(x.live_bytes_per_day) && has(x.build_bytes_per_day)
  ? Number(x.live_bytes_per_day) + Number(x.build_bytes_per_day) : null);
const when = (v) => String(v || "").slice(0, 16).replace("T", " ");
const pill = (text, kind) => el("span", `pill ${kind}`, text);
const note = (text) => el("p", "note", text);
const lit = (v) => `'${String(v).replace(/\\/g, "\\\\").replace(/'/g, "\\'")}'`;
const go = (...parts) => `#${parts.map((p) => encodeURIComponent(p)).join("/")}`;

// One query; never throws.
async function q(query) {
  try {
    return { rows: await Publisher.query(O, query), error: null };
  } catch (e) {
    return { rows: [], error: e && e.message ? e.message : String(e) };
  }
}

// A panel that fills itself: a skeleton while its queries run, then its
// content, or its own error. One failing tile never blanks the page.
function panel(parent, title, why, fill) {
  const p = el("div", "panel");
  if (title) p.append(el("h3", null, title));
  if (why) p.append(note(why));
  const body = el("div");
  body.append(el("div", "skeleton"));
  p.append(body);
  parent.append(p);
  Promise.resolve()
    .then(() => fill(body))
    .catch((e) => body.replaceChildren(el("div", "is-error", `Could not load: ${e && e.message ? e.message : e}`)));
  return p;
}

// Rows into `body`, or the empty message, or the error.
function rowsOr(body, res, empty, build) {
  if (res.error) return body.replaceChildren(el("div", "is-error", `Could not load: ${res.error}`));
  if (!res.rows.length) return body.replaceChildren(note(empty));
  body.replaceChildren(...[].concat(build(res.rows)));
}

// The line over a list cut to its first rows: "Showing the newest 100 of 140 eval runs." `total` is a count
// measure, never the number of rows. Nothing when every row is shown.
function shown(n, total, what, which = "newest") {
  return has(total) && Number(total) > n ? [note(`Showing the ${which} ${n} of ${num(total)} ${what}; the rest are not listed.`)] : [];
}
// The same line from a count query's result `res`, reading `field`. A count that failed says the list may be cut.
function shownOf(n, res, field, what) {
  if (res.error) return [note(`Showing the newest ${n} ${what}. Could not count them all, so there may be more: ${res.error}`)];
  return shown(n, res.rows[0] && res.rows[0][field], what);
}

// A headline tile from one query: the error when it failed, `none` when it has no row, else `make(row)`.
function tile(slot, res, label, make, none) {
  if (res.error) return slot.replaceWith(kpi(label, "could not load", res.error));
  slot.replaceWith(res.rows.length ? make(res.rows[0]) : none);
}

// cols: [heading, row => value or Node, right-aligned?]
function table(rows, cols, href) {
  const wrap = el("div", "scroll"), t = el("table"), head = el("tr");
  for (const [h, , r] of cols) head.append(el("th", r ? "r" : null, h));
  t.append(head);
  for (const row of rows) {
    const tr = el("tr", href ? "click" : null);
    for (const [, f, r] of cols) {
      const td = el("td", r ? "r" : null);
      const v = f(row);
      if (v instanceof Node) td.append(v); else td.textContent = v == null ? "" : String(v);
      tr.append(td);
    }
    if (href) {
      const h = href(row);
      if (h) { tr.tabIndex = 0; tr.addEventListener("click", () => (location.hash = h));
               tr.addEventListener("keydown", (e) => { if (e.key === "Enter") location.hash = h; }); }
    }
    t.append(tr);
  }
  wrap.append(t);
  return wrap;
}

function facts(pairs) {
  const dl = el("dl", "facts");
  for (const [k, v] of pairs) {
    if (!has(v) && !(v instanceof Node)) continue;
    dl.append(el("dt", null, k));
    const dd = el("dd");
    if (v instanceof Node) dd.append(v); else dd.textContent = String(v);
    dl.append(dd);
  }
  return dl;
}

function kpi(label, big, sub, href) {
  const b = el("button", "panel kpi");
  b.type = "button";
  b.append(el("div", "k", label), el("div", "big", big), el("div", "s", sub || ""));
  if (href) b.addEventListener("click", () => (location.hash = href));
  return b;
}

function bars(rows, name, value, label, href, amber) {
  const max = Math.max(...rows.map((r) => Math.abs(value(r)) || 0), 1e-9);
  const box = el("div", "bars");
  for (const r of rows) {
    const b = el("div", "bar"), tr = el("div", "track"), f = el("div", `fill${amber && amber(r) ? " amber" : ""}`);
    f.style.width = `${Math.max(0, (Math.abs(value(r)) || 0) / max) * 100}%`;
    tr.append(f);
    b.append(el("div", "name", name(r)), tr, el("div", "v", label(r)));
    if (href) b.addEventListener("click", () => (location.hash = href(r)));
    box.append(b);
  }
  return box;
}

const verdictPill = (o) => pill(o, o === "right" ? "good" : o === "wrong" ? "bad" : "grey");
const crumbs = (...links) => {
  const d = el("div", "crumbs");
  links.forEach(([text, href], i) => {
    if (i) d.append(" / ");
    if (href) { const a = el("a", null, text); a.href = href; d.append(a); } else d.append(text);
  });
  return d;
};

// ------------------------------------------------------------------ routing
const TABS = ["overview", "quality", "questions", "cost", "runs"];
const render = { overview, quality, questions, cost, runs };

function route() {
  const parts = (location.hash.slice(1) || "overview").split("/").map(decodeURIComponent);
  const tab = TABS.includes(parts[0]) ? parts[0] : "overview";
  for (const t of TABS) {
    document.getElementById(`tab-${t}`).hidden = t !== tab;
    const a = document.querySelector(`nav.tabs a[href="#${t}"]`);
    if (t === tab) a.setAttribute("aria-current", "page"); else a.removeAttribute("aria-current");
  }
  const root = document.getElementById(`tab-${tab}`);
  root.replaceChildren();
  render[tab](root, parts.slice(1));
  window.scrollTo(0, 0);
}
window.addEventListener("hashchange", route);

// ------------------------------------------------------------------ overview
const STEPS = [
  ["Objective", "Say what better means and what it may cost.",
   "Quality: more answers right.", "Speed: fewer seconds a day, within a cost limit."],
  ["Ingest", "Collect what happened.",
   "Each question, the agent's answer and its tool calls.", "Each query's time, bytes and what answered it."],
  ["Model", "Turn it into one Malloy model, so every number is defined once.",
   "Pass rate, by run, split and tag.", "Seconds and warehouse bytes a day, by replay."],
  ["Simulate", "Try changes before making them.",
   "Answer the eval set against an edited copy.", "Price each set of stored tables against the workload."],
  ["Strategy", "Pick the change worth making.",
   "The biggest diagnosed cause the model can fix.", "The fastest option under each cost limit."],
  ["Act", "Make the change as a pull request a person reviews.",
   "An edit to a doc or a definition.", "Annotations that store a table."],
  ["Learn", "Measure what happened and feed it back.",
   "Re-ask; keep the edit only if it helps twice and breaks nothing.", "Replay; compare the forecast with the measurement."],
];

function overview(root) {
  const intro = el("div", "panel");
  intro.append(el("h2", null, "How the optimizer improves this package"),
    note("Two loops run the same seven steps. The quality loop makes the agent's answers right more often. The speed and cost loop makes the package's queries faster without spending more than you allow. Each step's output is the next step's input, and every result lands in this package's model."));
  const flow = el("div", "flow");
  for (const [name, what, ql, sl] of STEPS) {
    const s = el("div", "step");
    const loops = el("div", "loops");
    loops.append(el("span", null, `Quality: ${ql}`), el("span", null, `Speed: ${sl}`));
    s.append(el("b", null, name), el("span", null, what), loops);
    flow.append(s);
  }
  intro.append(flow);
  root.append(intro);

  const kp = el("div", "kpis");
  root.append(kp);
  const k1 = el("div", "skeleton"), k2 = el("div", "skeleton"), k3 = el("div", "skeleton"), k4 = el("div", "skeleton");
  kp.append(k1, k2, k3, k4);
  // The newest full run on the main line that completed: a slice, an experiment or an aborted run is not the score.
  q("run: answers -> latest_full_run").then((r) => tile(k1, r, "Answers right, latest full eval run",
    (last) => kpi("Answers right, latest full eval run", `${last.right_count} of ${last.decided}`,
      `${pct(last.pass_rate)} in ${last.run_id}` + (last.holdout_decided ? `; holdout ${last.holdout_right} of ${last.holdout_decided}` : ""),
      go("quality", "run", last.run_id)),
    kpi("Answers right", "no full eval run yet", "Run the quality routine on the whole set to get a number.", "#quality")));
  Promise.all([q("run: replays -> today"), q("run: replays -> best_change")]).then(([t, c]) => {
    tile(k2, t, "Query time today, measured",
      (base) => kpi("Query time today, measured", `${secs(base.seconds_per_day)} a day`,
        `${base.workload_size} stored queries, weighted by how often each runs`, go("cost", "replay", base.run_id)),
      kpi("Query time", "no replay yet", "Run the speed routine to time the queries.", "#cost"));
    tile(k3, c, "Best measured change",
      (best) => kpi("Best measured change", `${secs(best.seconds_saved)} a day faster`,
        `Version line ${best.line} (${best.run_id}); the warehouse scans ${scanned(best.warehouse_bytes_per_day, best.bytes_unknown)} a day. Some lines change the model's shape: see Speed and cost.`,
        go("cost", "replay", best.run_id)),
      kpi("Best measured change", "none measured yet", "No replay of a built change.", "#cost"));
  });
  q("run: options -> named_setpoints + { where: is_latest and setpoint = 'fastest' }").then((r) => tile(k4, r,
    "Forecast: fastest within today's cost",
    (f) => kpi("Forecast: fastest within today's cost", `${secs(f.seconds_saved)} a day faster`,
      `${has(f.scan_ratio) ? `scans ${pct(f.scan_ratio)} of today's warehouse bytes` : "warehouse bytes unknown"}; simulation ${f.simulation}${f.model_change ? ", changes the model" : ""}`,
      go("cost", "option", f.simulation, f.option)),
    kpi("Forecast", "no simulation yet", "Simulate options to forecast a saving.", "#cost")));

  panel(root, "What the optimizer did", "Each line links to the work behind it.", async (body) => {
    const r = await q("run: work_done -> totals");
    rowsOr(body, r, "Nothing recorded yet.", (rows) => {
      const t = rows[0];
      const ul = el("ul", "did");
      const item = (text, href) => {
        const li = el("li");
        if (href) { const a = el("a", null, text); a.href = href; li.append(a); } else li.textContent = text;
        ul.append(li);
      };
      item(`Built an eval set of ${t.questions} questions, and verified ${t.verified_keys} goldens two ways`, "#questions");
      if (t.holdout_questions) item(`Created a holdout test set of ${t.holdout_questions} questions you can trust`, "#questions");
      item(`Ran the agent on it ${t.eval_runs} times and judged ${num(t.answers_judged)} answers`, "#quality");
      item(`Read ${num(t.tool_calls_read)} tool calls to see how each answer was found`, "#quality");
      item(`Diagnosed ${t.causes_diagnosed} causes of wrong answers, each with an owner`, "#quality");
      item(`Tried ${t.edits_tried} edits and kept ${t.edits_kept}`, "#quality");
      item(`Timed ${num(t.queries_timed)} queries across ${t.replays} replays`, "#cost");
      item(`Priced ${num(t.options_priced)} ways to store tables in ${t.simulations} simulations`, "#cost");
      item(`Ran ${t.routines} routines`, "#runs");
      return ul;
    });
  });
}

// ------------------------------------------------------------------ quality
function quality(root, path) {
  if (path[0] === "run" && path[1]) return qualityRun(root, path[1]);
  if (path[0] === "answer" && path[2]) return qualityAnswer(root, path[1], path[2]);
  root.append(el("h2", null, "Quality: is the agent right?"),
    note("An agent answers every question in the eval set. A judge compares each answer with a verified golden. Click a run to see every question, then a question to see what the agent did."));
  panel(root, "Score by run", "Right answers over answers the judge could decide, newest run first. The holdout column is the score on questions kept back from tuning.", async (body) => {
    const [r, t] = await Promise.all([q("run: answers -> by_run"), q("run: answers -> run_total")]);
    rowsOr(body, r, "No eval run yet.", (rows) => [...shownOf(rows.length, t, "eval_run_count", "eval runs"),
      bars(rows, (x) => x.run_id, (x) => x.pass_rate || 0, (x) => `${x.right_count}/${x.decided} ${pct(x.pass_rate)}`,
           (x) => go("quality", "run", x.run_id)),
      table(rows, [["Run", (x) => x.run_id], ["Right", (x) => `${x.right_count} of ${x.decided}`, 1],
                   ["Dev", (x) => (x.dev_decided ? pct(x.dev_pass_rate) : ""), 1],
                   ["Holdout", (x) => (x.holdout_decided ? pct(x.holdout_pass_rate) : "none"), 1],
                   ["Search recall", (x) => (has(x.mean_recall) ? pct(x.mean_recall) : "not scored"), 1]],
                   (x) => go("quality", "run", x.run_id))]);
  });
  const two = el("div", "two");
  root.append(two);
  panel(two, "Where it goes wrong", "Each diagnosed cause, the one that explains the most questions first. The owner is who fixes it: the model, a package skill, the agent's skill, or the test question itself.", async (body) => {
    const r = await q("run: issues -> by_issue");
    rowsOr(body, r, "No wrong answers diagnosed yet.", (rows) => [...shown(12, rows.length, "causes", "first"), table(rows.slice(0, 12), [
      ["Cause", (x) => x.issue_id.split(":").pop()], ["Owner", (x) => pill(x.owner || "?", "blue")],
      ["Questions", (x) => x.questions, 1]], (x) => go("quality", "run", x.run_id))]);
  });
  panel(two, "Hardest questions", "Each question across every run, the least often right first.", async (body) => {
    const r = await q("run: answers -> by_question");
    rowsOr(body, r, "No answers yet.", (rows) => [...shown(12, rows.length, "questions", "first"), table(rows.slice(0, 12), [
      ["Question", (x) => x.question], ["Right", (x) => `${x.right_count} of ${x.decided}`, 1]],
      (x) => go("questions", "q", x.qid))]);
  });
  panel(root, "Edits tried", "Each change to the model the loop measured. It is kept only when, over every working question, the pass rate rises and more questions gain than lose, and no holdout question that passed every try before fails two or more of its tries with the edit (one failure is noise). The pass rate of the questions it aimed at decides nothing on its own. Some losses, such as a question that always passed or a critical one, are kept only with a written reason.", async (body) => {
    const r = await q("run: attempts -> recent");
    rowsOr(body, r, "No edit has been measured in this package's history yet.", (rows) => table(rows, [
      ["When", (x) => when(x.at)], ["Outcome", (x) => pill(x.outcome, x.outcome === "kept" ? "good" : x.outcome === "undecided" ? "" : "bad")],
      ["What", (x) => x.what], ["Fixed", (x) => `${x.targets_fixed ?? ""} of ${x.targets ?? ""}`, 1],
      ["Rule it failed", (x) => x.failed_rule], ["Lesson", (x) => x.lesson]]));
  });
}

function qualityRun(root, run) {
  root.append(crumbs(["Quality", "#quality"], [run]), el("h2", null, `Eval run ${run}`));
  panel(root, null, null, async (body) => {
    const r = await q(`run: answers -> by_run + { where: run_id = ${lit(run)} }`);
    rowsOr(body, r, "This run has no judged answers.", (rows) => {
      const x = rows[0];
      return facts([["Right", `${x.right_count} of ${x.decided} decided (${pct(x.pass_rate)})`],
        ["Dev questions", x.dev_decided ? `${x.dev_right} of ${x.dev_decided}` : null],
        ["Holdout questions", x.holdout_decided ? `${x.holdout_right} of ${x.holdout_decided}` : "none in this run"],
        ["Search recall", has(x.mean_recall) ? pct(x.mean_recall) : "this set's keys name no entities to check"]]);
    });
  });
  panel(root, "Every question", "Click a question to see the agent's tool calls, its answer and the judge's reasons.", async (body) => {
    const r = await q(`run: answers -> run_questions + { where: run_id = ${lit(run)} }`);
    rowsOr(body, r, "No questions in this run.", (rows) => table(rows, [
      ["Question", (x) => x.question || x.qid], ["Verdict", (x) => verdictPill(x.outcome)],
      ["Split", (x) => x.split], ["Searches", (x) => x.n_get_context, 1], ["Queries", (x) => x.n_execute, 1],
      ["Recall", (x) => (has(x.recall) ? pct(x.recall) : ""), 1]],
      (x) => go("quality", "answer", run, x.qid)));
  });
  panel(root, "Why answers in this run were wrong", null, async (body) => {
    const r = await q(`run: issues -> by_issue + { where: run_id = ${lit(run)} }`);
    rowsOr(body, r, "No diagnosed causes in this run.", (rows) => rows.map((x) => {
      const d = el("div", "call");
      d.append(el("b", null, `${x.issue_id.split(":").pop()} `), pill(`owner: ${x.owner}`, "blue"), " ",
               pill(x.primary_code || "", "grey"), el("p", "note", x.diagnosis || ""));
      return d;
    }));
  });
}

function qualityAnswer(root, run, qid) {
  const key = `${run}|${qid}`;
  root.append(crumbs(["Quality", "#quality"], [run, go("quality", "run", run)], [qid]));
  panel(root, null, null, async (body) => {
    const r = await q(`run: answers -> detail + { where: answer_key = ${lit(key)} }`);
    rowsOr(body, r, "No answer recorded.", (rows) => {
      const x = rows[0];
      return [el("h2", null, x.question || qid), facts([
        ["Verdict", verdictPill(x.outcome)], ["Judge said", x.judge_reason],
        ["Judge confidence", has(x.confidence) ? `${x.confidence} of 10` : null],
        ["Split", x.split], ["Searches, queries", `${x.n_get_context ?? 0} searches, ${x.n_execute ?? 0} queries (${x.n_execute_errors ?? 0} failed)`],
        ["Search recall", has(x.recall) ? `${pct(x.recall)} of what the golden needs came back; ${pct(x.precision)} of what came back was needed` : null],
        ["Time", `${num(x.wall_seconds, 1)} s`]]),
        el("h3", null, "The agent's answer"), el("pre", null, x.answer || "(not captured)"),
        el("h3", null, "Its final query"), el("pre", null, x.final_query || "(none)")];
    });
  });
  panel(root, "What the agent did, step by step", "Blue is a search of the model (what it asked for, and what came back, best first). Amber is a query it ran.", async (body) => {
    const r = await q(`run: tool_calls -> timeline + { where: answer_key = ${lit(key)} }`);
    rowsOr(body, r, "No tool calls recorded.", (rows) => {
      const box = el("div", "calls");
      for (const c of rows) {
        const d = el("div", `call ${c.tool === "get_context" ? "search" : "query"}${c.error ? " err" : ""}`);
        d.append(el("b", null, `${c.seq}. ${c.tool === "get_context" ? "Searched the model" : "Ran a query"}`));
        if (c.asked) d.append(el("div", "muted", `Asked for: ${c.asked}`));
        if (c.returned) d.append(el("div", "muted", `Got back ${c.n_returned}: ${c.returned}`));
        if (c.query) d.append(el("pre", null, c.query));
        if (c.error) d.append(el("div", "is-error", `Error: ${c.error}`));
        box.append(d);
      }
      return box;
    });
  });
  const two = el("div", "two");
  root.append(two);
  panel(two, "The golden", "What a right answer must say, and how the golden itself was checked.", async (body) => {
    const r = await q(`run: questions -> key + { where: qid = ${lit(qid)} }`);
    rowsOr(body, r, "This question is not in the current eval set.", (rows) => {
      const x = rows[0];
      return facts([["Must say", x.must_state], ["Rubric", x.rubric], ["Key status", x.golden_status],
        ["First derivation", x.derived_first], ["Second derivation", x.derived_second], ["Note", x.verify_note],
        ["Key query", x.canonical_query ? el("pre", null, x.canonical_query) : null],
        ["Check query", x.verify_query ? el("pre", null, x.verify_query) : null]]);
    });
  });
  panel(two, "Why it was wrong", null, async (body) => {
    const r = await q(`run: issues -> { where: answer_key = ${lit(key)}; group_by: issue_id, primary_code, owner, severity, diagnosis }`);
    rowsOr(body, r, "No diagnosis: the answer was right, or the run was not diagnosed.", (rows) => rows.map((x) =>
      facts([["Cause", x.issue_id.split(":").pop()], ["Owner", x.owner], ["Code", x.primary_code], ["Diagnosis", x.diagnosis]])));
  });
  panel(root, "The judge's write-up and the transcript", "The transcript is cut to keep this page small; the run directory has all of it.", async (body) => {
    const r = await q(`run: answers -> detail + { where: answer_key = ${lit(key)} }`);
    rowsOr(body, r, "Nothing recorded.", (rows) => [el("h3", null, "Judge"), el("pre", null, rows[0].judge || "(none)"),
      el("h3", null, "Transcript"), el("pre", null, rows[0].transcript || "(none)")]);
  });
}

// ------------------------------------------------------------------ questions
function questions(root, path) {
  if (path[0] === "q" && path[1]) return questionDetail(root, path[1]);
  root.append(el("h2", null, "Questions: what we test, and what people run"),
    note("Two sets of questions drive the two loops. The eval set holds questions with verified answers, for measuring whether the agent is right. The workload holds the queries people and dashboards actually run, for measuring speed and cost."));
  panel(root, "How the eval set was made", null, async (body) => {
    const r = await q("run: questions -> how_built");
    rowsOr(body, r, "No eval set yet.", (rows) => {
      const x = rows[0];
      const out = [facts([["Set", x.set_name], ["Where the questions came from", x.source_note],
        ["Questions", x.question_count], ["Goldens verified", `${x.verified_count} of ${x.question_count}: two queries written differently had to agree before a golden was trusted`],
        ["Dev questions", `${x.dev_count}: used to find causes and try fixes`],
        ["Holdout questions", `${x.holdout_count}: kept back`]])];
      if (x.holdout_count) out.push(note("We created a holdout test set for you. A fix is tuned on the dev questions, so its score there can flatter it. The holdout questions are never used to diagnose or edit, so their score tells you whether a change helps questions nobody tuned for."));
      else out.push(note("This set has no holdout yet, so every score here is on questions the loop also tunes on."));
      return out;
    });
  });
  const two = el("div", "two");
  root.append(two);
  panel(two, "Eval set vs workload: what each covers", "Each source and measure in the model, and how many eval questions and workload queries use it. A measure the workload uses that no eval question covers is untested.", async (body) => {
    const r = await q("run: touches -> overlap");
    rowsOr(body, r, "No questions or workload recorded yet.", (rows) => table(rows, [
      ["Kind", (x) => x.kind], ["Name", (x) => x.name],
      ["Eval questions", (x) => x.eval_questions, 1], ["Workload queries", (x) => x.workload_queries, 1],
      ["", (x) => (x.eval_questions && x.workload_queries ? pill("both", "good") : x.workload_queries ? pill("workload only", "amber") : pill("eval only", "grey"))]]));
  });
  panel(two, "Every eval question", "Click one to see its golden and every answer to it.", async (body) => {
    const r = await q("run: questions -> list");
    rowsOr(body, r, "No eval set yet.", (rows) => table(rows, [
      ["Question", (x) => x.question], ["Split", (x) => pill(x.split, x.split === "holdout" ? "amber" : "grey")],
      ["Key", (x) => x.golden_status]], (x) => go("questions", "q", x.qid)));
  });
}

function questionDetail(root, qid) {
  root.append(crumbs(["Questions", "#questions"], [qid]));
  panel(root, null, null, async (body) => {
    const r = await q(`run: questions -> key + { where: qid = ${lit(qid)} }`);
    rowsOr(body, r, "Not in the eval set.", (rows) => {
      const x = rows[0];
      return [el("h2", null, x.question), facts([["Split", x.split], ["Tags", x.tags], ["Must say", x.must_state],
        ["Rubric", x.rubric], ["Key status", x.golden_status], ["First derivation", x.derived_first],
        ["Second derivation", x.derived_second], ["Note", x.verify_note],
        ["Key query", x.canonical_query ? el("pre", null, x.canonical_query) : null],
        ["Check query", x.verify_query ? el("pre", null, x.verify_query) : null]])];
    });
  });
  panel(root, "Every answer to it", "Click a run to see what the agent did.", async (body) => {
    const r = await q(`run: answers -> { where: qid = ${lit(qid)}; group_by: run_id, verdict, outcome, n_get_context, n_execute; order_by: run_id }`);
    rowsOr(body, r, "Never asked in a recorded run.", (rows) => table(rows, [
      ["Run", (x) => x.run_id], ["Verdict", (x) => verdictPill(x.outcome)], ["Searches", (x) => x.n_get_context, 1],
      ["Queries", (x) => x.n_execute, 1]], (x) => go("quality", "answer", x.run_id, qid)));
  });
}

// ------------------------------------------------------------------ speed and cost
function cost(root, path) {
  if (path[0] === "option" && path[2]) return costOption(root, path[1], path[2]);
  if (path[0] === "replay" && path[1]) return costReplay(root, path[1]);
  if (path[0] === "query" && path[1]) return costQuery(root, path[1]);
  root.append(el("h2", null, "Speed and cost: how long queries take, and what they use"),
    note("A table (a summary, a copy, or an extract of the columns the queries use) can answer a query in place of the warehouse. Each option is a set of such tables. A simulation forecasts each option's seconds a day, the bytes the warehouse scans, and the seconds the lake spends, without building anything; a replay builds an option and measures it. Forecasts are amber, measurements blue."));
  panel(root, "Measured: every replay of the stored queries", "Each replay times the same queries. Saved is against the first replay of those queries; positive is better. Warehouse bytes are what the queries served live scanned; building tables is not in a replay.", async (body) => {
    const r = await q("run: replays -> measured");
    rowsOr(body, r, "No replay yet.", (rows) => table(rows, [
      ["Replay", (x) => x.run_id], ["What it ran", (x) => x.line || ""], ["Queries", (x) => x.workload_size, 1],
      ["Seconds a day", (x) => secs(x.seconds_per_day), 1], ["Saved", (x) => (x.is_baseline ? pill("baseline", "blue") : secs(x.seconds_saved)), 1],
      ["Warehouse bytes a day", (x) => scanned(x.warehouse_bytes_per_day, x.bytes_unknown), 1],
      ["Lake seconds a day", (x) => secs(x.lake_seconds_per_day), 1],
      ["Live", (x) => x.live_queries, 1], ["From a table", (x) => x.table_answered, 1]], (x) => go("cost", "replay", x.run_id)));
  });
  const holder = el("div", "tab");
  root.append(holder);
  q("run: options -> simulations").then((s) => {
    if (s.error) return holder.append(el("div", "is-error", `Could not load: ${s.error}`));
    if (!s.rows.length) return holder.append(el("div", "panel", null), note("No simulation yet: no option has been forecast."));
    const pick = el("select");
    for (const x of s.rows) pick.append(new Option(`${x.simulation} (${when(x.made_at)}, ${x.option_count} options)`, x.simulation));
    const label = el("label", "muted", "Simulation ");
    label.append(pick);
    const slot = el("div", "tab");
    holder.append(label, slot);
    const draw = () => { slot.replaceChildren(); frontier(slot, pick.value); };
    pick.addEventListener("change", draw);
    draw();
  });
}

function frontier(root, sim) {
  panel(root, "Forecast: warehouse bytes against time for every option", "Each dot is an option: further left scans fewer warehouse bytes a day (queries and builds), lower is faster. An option whose bytes are unknown is left off the chart. Ringed dots are on the frontier (nothing else scans as little and is as fast). Named setpoints: today, the cheapest, and the fastest within today's cost (fastest-100), 110% and 150% of it. Red dots change the model's shape and are never picked without approval. Click a dot or a row.", async (body) => {
    const r = await q(`run: options -> frontier + { where: simulation = ${lit(sim)} }`);
    rowsOr(body, r, "No options in this simulation.", (rows) => {
      const pts = rows.filter((x) => has(scanDay(x)) && has(x.seconds_per_day));
      for (const p of pts) {
        p.on_frontier = !!p.feasible && !pts.some((o) => o !== p && o.feasible
          && scanDay(o) <= scanDay(p) && o.seconds_per_day <= p.seconds_per_day
          && (scanDay(o) < scanDay(p) || o.seconds_per_day < p.seconds_per_day));
      }
      const out = [scatter(pts, sim)];
      const named = rows.filter((x) => x.setpoint || x.setpoints || x.on_frontier);
      out.push(table(named, [["Option", (x) => x.option], ["Setpoint", (x) => [x.setpoint, x.setpoints].filter(Boolean).join(", ")],
        ["Seconds a day", (x) => `${secs(x.seconds_per_day)} (${secs(x.seconds_low)} to ${secs(x.seconds_high)})`, 1],
        ["Time saved", (x) => secs(x.seconds_saved), 1],
        ["Warehouse bytes a day", (x) => bytes(scanDay(x)), 1], ["Scan ratio", (x) => (has(x.scan_ratio) ? pct(x.scan_ratio) : "unknown"), 1],
        ["Lake seconds a day", (x) => secs(x.lake_compute_seconds_per_day), 1],
        ["Live, failing", (x) => `${x.queries_served_live ?? "unknown"}, ${x.queries_failing ?? "unknown"}`, 1],
        ["", (x) => (x.model_change ? pill("changes the model", "bad") : !x.feasible ? pill("over a limit", "grey") : x.on_frontier ? pill("frontier", "blue") : "")]],
        (x) => go("cost", "option", sim, x.option)));
      out.push(note("The range after each forecast is how sure it is: an option whose tables were built and timed has a narrow range; one never built is shown with no gain and a wide range until it is measured."));
      return out;
    });
  });
}

function scatter(rows, sim) {
  const NS = "http://www.w3.org/2000/svg";
  const W = 640, H = 300, L = 56, B = 34, T = 10, R = 14;
  const xs = rows.map(scanDay), ys = rows.map((r) => r.seconds_per_day);
  const x0 = Math.min(...xs, 0), x1 = Math.max(...xs) * 1.05 || 1, y0 = 0, y1 = Math.max(...ys) * 1.05 || 1;
  const sx = (v) => L + ((v - x0) / (x1 - x0)) * (W - L - R), sy = (v) => H - B - ((v - y0) / (y1 - y0)) * (H - B - T);
  const svg = document.createElementNS(NS, "svg");
  svg.setAttribute("viewBox", `0 0 ${W} ${H}`);
  svg.setAttribute("class", "chart");
  svg.setAttribute("role", "img");
  svg.setAttribute("aria-label", "Warehouse bytes a day against seconds a day for each option");
  const line = (a, b, c, d) => { const l = document.createElementNS(NS, "line");
    l.setAttribute("x1", a); l.setAttribute("y1", b); l.setAttribute("x2", c); l.setAttribute("y2", d); l.setAttribute("class", "axis"); svg.append(l); };
  const text = (x, y, s, anchor) => { const t = document.createElementNS(NS, "text"); t.setAttribute("x", x); t.setAttribute("y", y);
    if (anchor) t.setAttribute("text-anchor", anchor); t.textContent = s; svg.append(t); };
  line(L, H - B, W - R, H - B); line(L, T, L, H - B);
  for (let i = 0; i <= 4; i++) {
    const xv = x0 + ((x1 - x0) * i) / 4, yv = y0 + ((y1 - y0) * i) / 4;
    text(sx(xv), H - B + 16, bytes(xv), "middle"); text(L - 6, sy(yv) + 4, secs(yv), "end");
  }
  text((L + W) / 2, H - 4, "Warehouse bytes a day, queries and builds", "middle");
  const css = getComputedStyle(document.documentElement);
  for (const r of rows) {
    const c = document.createElementNS(NS, "circle");
    c.setAttribute("cx", sx(scanDay(r))); c.setAttribute("cy", sy(r.seconds_per_day));
    c.setAttribute("r", r.setpoint ? 7 : 5);
    const color = r.model_change ? css.getPropertyValue("--bad") : r.setpoint === "today" ? css.getPropertyValue("--accent") : css.getPropertyValue("--amber");
    c.setAttribute("fill", color.trim()); c.setAttribute("fill-opacity", r.feasible ? "0.85" : "0.3");
    if (r.on_frontier) { c.setAttribute("stroke", css.getPropertyValue("--text").trim()); c.setAttribute("stroke-width", "1.5"); }
    c.setAttribute("class", "pt");
    const tt = document.createElementNS(NS, "title");
    tt.textContent = `${r.option}: ${secs(r.seconds_per_day)} a day, ${bytes(scanDay(r))} scanned a day`;
    c.append(tt);
    c.addEventListener("click", () => (location.hash = go("cost", "option", sim, r.option)));
    svg.append(c);
    if (r.setpoint) text(sx(scanDay(r)) + 9, sy(r.seconds_per_day) - 6, r.setpoint);
  }
  return svg;
}

function costOption(root, sim, option) {
  const key = `${sim}|${option}`;
  root.append(crumbs(["Speed and cost", "#cost"], [`${sim}: ${option}`]));
  panel(root, null, null, async (body) => {
    const r = await q(`run: options -> frontier + { where: option_key = ${lit(key)} }`);
    rowsOr(body, r, "No such option.", (rows) => {
      const x = rows[0];
      return [el("h2", null, option), facts([["Tables it stores", x.tables || "none (today)"],
        ["Forecast", `${secs(x.seconds_per_day)} a day (range ${secs(x.seconds_low)} to ${secs(x.seconds_high)})`],
        ["Today", `${secs(x.baseline_seconds)} a day; the warehouse scans ${bytes(x.baseline_live_bytes)} a day`],
        ["Time saved, forecast", `${secs(x.seconds_saved)} a day`],
        ["Warehouse bytes a day", `${bytes(x.live_bytes_per_day)} for queries, ${bytes(x.build_bytes_per_day)} for builds`],
        ["Scan ratio", has(x.scan_ratio) ? `${pct(x.scan_ratio)} of today's bytes` : "unknown: some bytes were not reported"],
        ["Lake seconds a day", secs(x.lake_compute_seconds_per_day)],
        ["Stored", has(x.stored_bytes) ? bytes(x.stored_bytes) : "unknown"],
        ["Queries served live", x.queries_served_live], ["Queries failing", x.queries_failing ?? "unknown"],
        ["Queries answered by a table", x.covered], ["Setpoints", [x.setpoint, x.setpoints].filter(Boolean).join(", ")],
        ["Changes the model", x.model_change ? "yes: never picked without approval" : "no: annotations only"],
        ["Within limits", x.feasible ? "yes" : `no: ${x.why_not || ""}`]])];
    });
  });
  panel(root, "Each query under this option", "Today's time and the forecast, what would answer it, and why not when nothing would. Click a query for its measured history.", async (body) => {
    const r = await q(`run: option_queries -> per_query + { where: option_key = ${lit(key)} }`);
    rowsOr(body, r, "No per-query forecast recorded.", (rows) => table(rows, [
      ["Query", (x) => x.qid], ["Runs a day", (x) => x.runs_a_day, 1], ["Today", (x) => ms(x.before_ms), 1],
      ["Forecast", (x) => ms(x.predicted_ms), 1], ["Answered by", (x) => x.table_name || x.answered_by || "live"],
      ["How forecast", (x) => x.method], ["Why not", (x) => x.why_not]], (x) => go("cost", "query", x.qid)));
  });
}

function costReplay(root, run) {
  root.append(crumbs(["Speed and cost", "#cost"], [run]), el("h2", null, `Replay ${run}`));
  panel(root, "Every query, slowest first", "Median of the timed calls. Answered by says whether the warehouse ran it (live) or a stored table did; skipped says why a table was passed over.", async (body) => {
    const r = await q(`run: timings -> run_queries + { where: run_id = ${lit(run)} }`);
    rowsOr(body, r, "No queries in this replay.", (rows) => table(rows, [
      ["Query", (x) => x.qid], ["Time", (x) => ms(x.median_ms), 1], ["Runs a day", (x) => x.runs_a_day, 1],
      ["Answered by", (x) => (x.answered_by === "live" ? "live" : pill(x.answered_by || "unknown", "blue"))],
      ["Bytes read", (x) => num(x.query_cost_bytes), 1], ["Why a table was skipped", (x) => x.skipped || x.error]],
      (x) => go("cost", "query", x.qid)));
  });
}

function costQuery(root, qid) {
  root.append(crumbs(["Speed and cost", "#cost"], [qid]), el("h2", null, qid));
  panel(root, "Measured in every replay", null, async (body) => {
    const r = await q(`run: timings -> query_history + { where: qid = ${lit(qid)} }`);
    rowsOr(body, r, "Never replayed.", (rows) => [el("pre", null, rows[0].query || ""), table(rows, [
      ["Replay", (x) => x.run_id], ["Time", (x) => ms(x.median_ms), 1], ["Fastest call", (x) => ms(x.min_ms), 1],
      ["Answered by", (x) => x.table_id ? `${x.answered_by} (${x.table_id.slice(0, 10)})` : x.answered_by],
      ["Bytes read", (x) => num(x.query_cost_bytes), 1], ["Why a table was skipped", (x) => x.skipped]],
      (x) => go("cost", "replay", x.run_id))]);
  });
}

// ------------------------------------------------------------------ runs
function runs(root) {
  root.append(el("h2", null, "Every run"), note("Each routine is one scheduled pass of a loop; each run is one eval run or one replay inside it."));
  panel(root, "Routines", "Newest first. Exit says whether its number can be used.", async (body) => {
    const [r, t] = await Promise.all([q("run: routines -> latest"), q("run: routines -> total")]);
    rowsOr(body, r, "No routine has run yet.", (rows) => [...shownOf(rows.length, t, "routine_count", "routines"), table(rows, [
      ["Started", (x) => when(x.started)], ["Loop", (x) => `${x.kind} ${x.mode || ""}`], ["Result", (x) => x.outcome],
      ["Number", (x) => (has(x.decided) ? `${x.passed} of ${x.decided}` : has(x.total_ms) ? ms(x.total_ms) : "")],
      ["Edits", (x) => (has(x.edits_tried) ? `${x.edits_accepted} of ${x.edits_tried} kept` : "")]],
      (x) => (x.run ? (x.kind === "speed" ? go("cost", "replay", x.run) : go("quality", "run", x.run)) : null))]);
  });
  panel(root, "Runs", "Newest first. Eval runs score answers; replays time queries.", async (body) => {
    const [r, t] = await Promise.all([q("run: runs -> newest"), q("run: runs -> total")]);
    rowsOr(body, r, "No run yet.", (rows) => [...shownOf(rows.length, t, "run_count", "runs"), table(rows, [
      ["Started", (x) => when(x.started)], ["Run", (x) => x.run], ["Kind", (x) => (x.kind === "perf" ? "replay" : "eval run")],
      ["Line", (x) => x.line], ["Result", (x) => (x.kind === "perf" ? ms(x.total_ms) : has(x.decided) ? `${x.passed} of ${x.decided}` : "")]],
      (x) => (x.kind === "perf" ? go("cost", "replay", x.run) : go("quality", "run", x.run)))]);
  });
}

route();
