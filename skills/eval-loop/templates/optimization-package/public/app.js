// The package's one data app: production quality by version, why answers were
// wrong, what the loop changed, whether it worked, and what to look at next.
// Names come from ../history.malloy (production) and ../optimization.malloy
// (the loop's runs). DOM built with textContent only.
const H = "history.malloy";
const O = "optimization.malloy";

const el = (tag, cls, text) => {
  const n = document.createElement(tag);
  if (cls) n.className = cls;
  if (text != null) n.textContent = text;
  return n;
};
const pct = (v) => (v == null ? "n/a" : `${(v * 100).toFixed(1)}%`);
const num = (v) => (v == null ? "" : Number(v).toLocaleString("en-US"));
const day = (v) => String(v || "").slice(0, 10);
const when = (v) => String(v || "").slice(0, 16).replace("T", " ");
const q = (model, query) => Publisher.query(model, query).catch(() => []);
const pill = (text, kind) => el("span", `pill ${kind}`, text);
// The diagnosis codes in plain words (skill:eval-diagnose has the full list).
const CAUSE = {
  "RULE_UNWRITTEN": "The data is there, but the model never wrote down the business rule, so the agent invented one.",
  "AMBIGUOUS": "Several fields could answer it and nothing says which one this question means.",
  "NEVER-ASKED": "The agent never searched for a concept the answer needed.",
  "NOT-RETURNED": "The field exists and the agent searched for it, but search did not return it.",
  "WRONG-PICK": "Search returned the right field and the agent used a different one.",
  "ASSUMED": "The agent assumed a scope or definition instead of checking.",
  "MISLED": "A doc, a skill or a name pointed the agent the wrong way.",
  "model-definition": "A field or measure in the model is defined wrong.",
};
const OWNER = { "model": "the model's docs and definitions", "agent-skill": "the agent's skills",
                "package-skill": "the package's skills", "dataset": "the eval set" };

function table(rows, cols) {
  const t = el("table"), head = el("tr");
  for (const [h, , r] of cols) head.append(el("th", r ? "r" : null, h));
  t.append(head);
  for (const row of rows) {
    const tr = el("tr");
    for (const [, f, r] of cols) {
      const td = el("td", r ? "r" : null);
      const v = f(row);
      if (v instanceof Node) td.append(v); else td.textContent = v == null ? "" : String(v);
      tr.append(td);
    }
    t.append(tr);
  }
  return t;
}

function show(id, ...nodes) {
  document.getElementById(id).replaceChildren(...nodes);
}

// The quality numbers to read: one metric version (judge and rubric) and one
// basis, never mixed. The most judged pair wins, preferring judged answers.
function mainMetric(rows) {
  const score = (r) => (r.basis === "answer" ? 1e9 : 0) + (r.judged || 0);
  const best = [...rows].sort((a, b) => score(b) - score(a))[0];
  return best ? { metric: best.metric_version, basis: best.basis } : null;
}
const same = (m) => (r) => r.metric_version === m.metric && r.basis === m.basis;

async function main() {
  const [byVersion, timeline, failures, examples, attempts, routines, evalVersions, flips,
         predictions, byQuestion, mixed, effort, latency] = await Promise.all([
    q(H, "run: judgments -> by_version"), q(H, "run: versions -> timeline"),
    q(H, "run: judgments -> failures"), q(H, "run: judgments -> failure_examples"),
    q(O, "run: attempts -> recent"), q(O, "run: routines -> latest"),
    q(O, "run: versions -> by_version"), q(O, "run: flips -> by_version"),
    q(O, "run: predictions -> recent"), q(H, "run: judgments -> by_question_version"),
    q(H, "run: judgments -> mixed_verdicts"), q(H, "run: judgments -> effortful_right_answers"),
    q(H, "run: latency -> worst"),
  ]);
  const m = mainMetric(byVersion);
  const published = new Map(timeline.map((v) => [v.version, v]));
  const order = (v) => published.get(v)?.published_at || v;
  const versions = (m ? byVersion.filter(same(m)) : [])
    .sort((a, b) => String(order(a.model_version)).localeCompare(String(order(b.model_version))));

  versionsSection(versions, published, attempts);
  causesSection(m, failures, examples);
  changesSection(routines, attempts);
  evalSection(evalVersions, flips);
  predictionSection(predictions, versions, timeline);
  prodFlipsSection(m, byQuestion, versions);
  nextSection(m, mixed, effort, latency);
}

function versionsSection(versions, published, attempts) {
  if (!versions.length) return show("versions", el("div", "muted", "No production turn judged yet."));
  const rates = versions.map((v) => v.quality_rate ?? 0);
  const floor = Math.max(0, Math.floor((Math.min(...rates) - 0.05) * 20) / 20);
  const bars = el("div", "bars");
  const axis = el("div", "bar");
  axis.append(el("span"), el("span", "v", `${Math.round(floor * 100)}% to 100%`), el("span"));
  bars.append(axis);
  const accepted = attempts.filter((a) => a.outcome === "accepted");
  versions.forEach((v, i) => {
    const row = el("div", `bar${i === versions.length - 1 ? " now" : ""}`);
    const track = el("div", "track"), fill = el("div", "fill");
    fill.style.width = `${Math.max(0, ((v.quality_rate ?? 0) - floor) / (1 - floor)) * 100}%`;
    track.append(fill);
    row.append(el("span", "v", v.model_version), track,
               el("span", "v", `${v.right_count} / ${v.decided} · ${pct(v.quality_rate)}`));
    bars.append(row);
    // The edits accepted after the version before went live and before this one did.
    const start = i ? published.get(versions[i - 1].model_version)?.published_at : null;
    const end = published.get(v.model_version)?.published_at;
    const made = accepted.filter((a) => end && a.at <= end && (!start || a.at > start));
    if (made.length) {
      const ul = el("ul", "changes");
      for (const a of made) ul.append(el("li", null, a.what));
      bars.append(ul);
    }
  });
  show("versions", bars);
}

function causesSection(m, failures, examples) {
  const rows = m ? failures.filter(same(m)) : [];
  if (!rows.length) return show("causes", el("div", "muted", "No wrong answer judged yet."));
  const ex = m ? examples.filter(same(m)) : [];
  const frag = document.createDocumentFragment();
  for (const f of rows) {
    const box = el("div", "cause"), head = el("div", "head");
    head.append(el("strong", null, CAUSE[f.failure_code] || f.failure_code || "Not diagnosed."),
                el("span", "muted", `${f.judged} wrong`));
    box.append(head, el("div", "ex", `${f.failure_code || "undiagnosed"} · fix belongs to ${OWNER[f.owner] || f.owner || "nobody yet"}`));
    for (const e of ex.filter((x) => x.failure_code === f.failure_code && x.owner === f.owner).slice(0, 3)) {
      box.append(el("div", "ex", `"${e.question}" (${e.model_version})`));
    }
    frag.append(box);
  }
  show("causes", frag);
}

function changesSection(routines, attempts) {
  const improve = routines.filter((r) => r.mode === "improve");
  show("routines", improve.length
    ? table(improve, [
        ["routine", (r) => r.label], ["when", (r) => when(r.started)],
        ["edits kept", (r) => `${num(r.edits_accepted)} of ${num(r.edits_tried)}`, 1],
        ["branch for the pull request", (r) => r.branch || "none"],
        ["model cost", (r) => (r.cost_usd == null ? "" : `$${Number(r.cost_usd).toFixed(2)}`), 1]])
    : el("div", "muted", "No improve routine has run yet."));
  show("attempts", attempts.length
    ? table(attempts, [
        ["when", (r) => when(r.at)],
        ["change", (r) => r.what],
        ["aimed at", (r) => (r.issue || "").replace(/^[^:]*:/, "").replace(/-/g, " ")],
        ["targets fixed", (r) => `${num(r.targets_fixed)} of ${num(r.targets)}`, 1],
        ["kept?", (r) => pill(r.outcome, r.outcome === "accepted" ? "good" : "bad")],
        ["why not", (r) => r.failed_rule || ""]])
    : el("div", "muted", "No edit tried yet."));
}

function evalSection(evalVersions, flips) {
  const vs = [...evalVersions].filter((v) => v.decided).sort((a, b) => String(a.version).localeCompare(String(b.version)));
  if (!vs.length) return show("evalset", el("div", "muted", "No eval run yet."));
  const stats = el("div", "stats");
  for (const v of vs.slice(-2)) {
    const s = el("div", "stat");
    s.append(el("div", "k", `eval set on ${v.version}`), el("div", "big", `${v.passed} / ${v.decided}`),
             el("div", "k", v.vs ? `${pct(v.pass_rate)} · ${num(v.fixed)} fixed, ${num(v.broke)} broke vs ${v.vs}` : pct(v.pass_rate)));
    stats.append(s);
  }
  const newest = vs[vs.length - 1];
  const mine = flips.filter((f) => f.version === newest.version);
  const frag = document.createDocumentFragment();
  frag.append(stats);
  if (mine.length) {
    frag.append(el("p", "muted", `Questions that changed verdict on ${newest.version}:`));
    frag.append(table(mine, [
      ["question", (r) => r.question || r.qid],
      ["was", (r) => pill(r.before, r.before === "right" ? "good" : "bad")],
      ["now", (r) => pill(r.after, r.after === "right" ? "good" : "bad")]]));
  }
  show("evalset", frag);
}

function predictionSection(predictions, versions, timeline) {
  const quality = predictions.filter((p) => p.loop === "quality");
  if (!quality.length) return show("prediction", el("div", "muted", "No prediction recorded yet."));
  const frag = document.createDocumentFragment();
  for (const p of quality.slice(0, 3)) {
    const commit = String(p.candidate_commit || "");
    const v = timeline.find((t) => commit && String(t.commit || "").startsWith(commit.slice(0, 7)));
    const got = v && versions.find((x) => x.model_version === v.version);
    const stats = el("div", "stats");
    const a = el("div", "stat"), b = el("div", "stat");
    a.append(el("div", "k", `predicted for ${v ? v.version : commit.slice(0, 7)}, from eval run ${p.made_from}`),
             el("div", "big", pct(p.predicted)), el("div", "k", `likely between ${pct(p.low)} and ${pct(p.high)}; production before: ${pct(p.baseline)}`));
    if (got) {
      const inside = got.quality_rate >= p.low && got.quality_rate <= p.high;
      b.append(el("div", "k", `measured in production on ${v.version}${p.state === "waiting" ? " so far" : ""}`),
               el("div", "big", pct(got.quality_rate)),
               el("div", "k", `${got.right_count} of ${got.decided} judged turns · ${inside ? "inside" : "outside"} the predicted range${p.state === "waiting" ? ` · formal check due ${day(p.check_after)}` : ""}`));
    } else {
      b.append(el("div", "k", "measured in production"), el("div", "big", "not yet"),
               el("div", "k", "the version has not served judged traffic"));
    }
    stats.append(a, b);
    frag.append(stats);
  }
  show("prediction", frag);
}

function prodFlipsSection(m, byQuestion, versions) {
  if (!m || versions.length < 2) return show("prodflips", el("div", "muted", "Production questions change verdict between versions here once two versions are judged."));
  const [prev, cur] = versions.slice(-2).map((v) => v.model_version);
  const rows = byQuestion.filter(same(m));
  const by = new Map();
  for (const r of rows) {
    const e = by.get(r.question_text) || {};
    e[r.model_version] = r;
    by.set(r.question_text, e);
  }
  const rightMost = (r) => r && r.right_count > r.wrong_count;
  const wrongMost = (r) => r && r.wrong_count >= r.right_count && r.wrong_count > 0;
  const out = [];
  for (const [question, e] of by) {
    if (wrongMost(e[prev]) && rightMost(e[cur])) out.push({ question, was: "wrong", now: "right", e });
    if (rightMost(e[prev]) && wrongMost(e[cur])) out.push({ question, was: "right", now: "wrong", e });
  }
  out.sort((a, b) => (a.now === b.now ? 0 : a.now === "wrong" ? -1 : 1));
  const frag = document.createDocumentFragment();
  frag.append(el("p", "muted", `Production questions whose verdict changed from ${prev} to ${cur} (most of their judged turns). A question that broke is the next thing to fix.`));
  frag.append(out.length ? table(out, [
    ["question", (r) => r.question],
    [prev, (r) => pill(`${r.was} (${r.e[prev].right_count}/${r.e[prev].decided})`, r.was === "right" ? "good" : "bad")],
    [cur, (r) => pill(`${r.now} (${r.e[cur].right_count}/${r.e[cur].decided})`, r.now === "right" ? "good" : "bad")]])
    : el("div", "muted", "None."));
  show("prodflips", frag);
}

function nextSection(m, mixed, effort, latency) {
  const mx = m ? mixed.filter((r) => r.metric_version === m.metric) : mixed;
  const a = document.createDocumentFragment();
  a.append(el("p", "muted", "Same question, different verdicts: usually the docs leave the agent guessing."));
  a.append(mx.length ? table(mx.slice(0, 15), [
    ["question", (r) => r.question], ["judged", (r) => num(r.judged), 1],
    ["right", (r) => num(r.right_count), 1], ["wrong", (r) => num(r.wrong_count), 1]])
    : el("div", "muted", "None."));
  show("mixed", a);
  const b = document.createDocumentFragment();
  b.append(el("p", "muted", "Right answers that took the most tool calls: a doc may be steering the agent the long way."));
  b.append(effort.length ? table(effort.slice(0, 10), [
    ["question", (r) => r.question], ["calls", (r) => num(r.tool_calls), 1],
    ["failed queries", (r) => num(r.n_errors), 1]])
    : el("div", "muted", "None."));
  show("effort", b);
  if (latency.some((r) => r.p50_ms != null)) {
    const s = document.getElementById("speed");
    s.hidden = false;
    show("speed", el("p", "muted", "Slowest sources in production, by day:"), table(latency.slice(0, 10), [
      ["day", (r) => day(r.on_day)], ["source", (r) => r.source], ["served by", (r) => r.served_by],
      ["p50 ms", (r) => num(r.p50_ms), 1], ["p95 ms", (r) => num(r.p95_ms), 1], ["queries", (r) => num(r.query_count), 1]]));
  }
}

main().catch((e) => show("versions", el("div", "is-error", `Could not load: ${e.message}`)));
