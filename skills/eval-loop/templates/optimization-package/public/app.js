// The package's one data app: both optimization loops (quality, and latency
// with cost) for one served package. Names come from ../history.malloy
// (production, and the latency forecasts beside it) and ../optimization.malloy
// (the loop's runs, edits and predictions). Each tile runs its own queries and
// shows its own empty or error state, so one failure never blanks the page.
// DOM built with textContent only.
const H = "history.malloy";
const O = "optimization.malloy";

const el = (tag, cls, text) => {
  const n = document.createElement(tag);
  if (cls) n.className = cls;
  if (text != null) n.textContent = text;
  return n;
};
const has = (v) => v != null && v !== "";
const pct = (v) => (has(v) ? `${(v * 100).toFixed(0)}%` : "n/a");
const num = (v, d = 0) => (has(v) ? Number(v).toLocaleString("en-US", { maximumFractionDigits: d }) : "");
const ms = (v) => (!has(v) ? "" : v >= 10000 ? `${num(v / 1000, 1)} s` : `${num(v)} ms`);
const secs = (v) => (has(v) ? `${num(v, v < 10 ? 1 : 0)} s` : "");
const usd = (v) => (has(v) ? `$${Number(v).toFixed(Number(v) < 1 ? 3 : 2)}` : "");
const when = (v) => String(v || "").slice(0, 16).replace("T", " ");
const pill = (text, kind) => el("span", `pill ${kind}`, text);
const muted = (text) => el("div", "muted", text);

// One query; never throws. `error` is set when the server refused it.
async function q(model, query) {
  try {
    return { rows: await Publisher.query(model, query), error: null };
  } catch (e) {
    return { rows: [], error: e && e.message ? e.message : String(e) };
  }
}

function show(id, ...nodes) {
  document.getElementById(id).replaceChildren(...nodes);
}

// Run `fill` for one tile, turning a query error or a thrown bug into a
// message in that tile alone.
async function tile(id, fill) {
  try {
    await fill();
  } catch (e) {
    show(id, el("div", "is-error", `Could not load: ${e && e.message ? e.message : e}`));
  }
}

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

function kpi(id, label, big, sub) {
  show(id, el("div", "k", label), el("div", "big", big), el("div", "k", sub));
}

// A row of horizontal bars. `items`: {name, value, label, cls}. Bars are drawn
// against the largest value, or against [floor, 1] for rates.
function bars(items, { rate = false } = {}) {
  const box = el("div", "bars");
  const vals = items.map((i) => i.value).filter(has);
  const floor = rate ? Math.max(0, Math.floor((Math.min(...vals) - 0.1) * 10) / 10) : 0;
  const top = rate ? 1 : Math.max(...vals, 1);
  for (const i of items) {
    const row = el("div", `bar ${i.cls || ""}`);
    const track = el("div", "track"), fill = el("div", "fill");
    fill.style.width = `${has(i.value) ? Math.max(0, (i.value - floor) / (top - floor)) * 100 : 0}%`;
    track.append(fill);
    row.append(el("span", "name", i.name), track, el("span", "v", i.label));
    box.append(row);
  }
  if (rate) box.append(el("div", "note", `Bars run from ${Math.round(floor * 100)}% to 100%.`));
  return box;
}

const isMain = (r) => !has(r.line) || r.line === "main";
const lineName = (r) => (isMain(r) ? r.run : `${r.run} (${r.line})`);

async function main() {
  const pkg = decodeURIComponent((location.pathname.match(/\/packages\/([^/]+)/) || [])[1] || "");
  if (pkg) document.getElementById("title").textContent = `Model optimization: ${pkg.replace(/^optimization-/, "")}`;

  // Shared by several tiles; each tile still reports its own error.
  const timeline = q(O, "run: runs -> timeline");
  const scenarios = q(H, "run: scenarios -> forecast_vs_actual");
  const attempts = q(O, "run: attempts -> recent");
  const routines = q(O, "run: routines -> latest");

  await Promise.all([
    tile("kpi-quality", async () => kpiQuality(await timeline)),
    tile("kpi-latency", async () => kpiLatency(await timeline)),
    tile("kpi-day", async () => kpiDay(await scenarios)),
    tile("kpi-edits", async () => kpiEdits(await attempts, await routines)),
    tile("timeline-quality", async () => timelineQuality(await timeline)),
    tile("timeline-latency", async () => timelineLatency(await timeline)),
    tile("tags", async () => tags(await q(O, "run: tag_scores -> tag_by_run"), await timeline)),
    tile("attempts", async () => attemptsTile(await attempts)),
    tile("flips", async () => flipsTile(await q(O, "run: flips -> by_version"))),
    tile("production", async () => production(await q(H, "run: judgments -> by_version"),
                                              await q(H, "run: judgments -> failures"))),
    tile("scenarios", async () => scenariosTile(await scenarios)),
    tile("replays", async () => replays(await q(O, "run: versions -> by_version"),
                                        await q(H, "run: latency -> worst"))),
    tile("predictions", async () => predictionsTile(await q(O, "run: predictions -> recent"))),
    tile("routines", async () => routinesTile(await routines)),
  ]);
}

function need(res) {
  if (res.error) throw new Error(res.error);
  return res.rows;
}

// ------------------------------------------------------------------ 1. Where it stands

function kpiQuality(res) {
  const runs = need(res).filter((r) => r.kind === "run" && isMain(r) && r.full && r.decided);
  const last = runs[runs.length - 1];
  if (!last) return kpi("kpi-quality", "Quality", "none", "No full eval run on the main line yet.");
  kpi("kpi-quality", "Quality: eval set answered right", `${last.passed} / ${last.decided}`,
      `${pct(last.passed / last.decided)} on ${last.run} (version ${last.version || "?"})`);
}

function kpiLatency(res) {
  const runs = need(res).filter((r) => r.kind === "perf" && isMain(r) && !has(r.slice));
  const last = runs[runs.length - 1];
  if (!last) return kpi("kpi-latency", "Latency", "none", "No replay of the stored queries yet.");
  kpi("kpi-latency", `Latency: ${num(last.cases)} stored queries`, ms(last.total_ms),
      `median ${ms(last.p50_ms)} a query, on ${last.run} (version ${last.version || "?"})`);
}

function kpiDay(res) {
  const rows = need(res);
  const actual = rows.filter((r) => !r.is_forecast);
  if (actual.length) {
    const a = actual[0];
    return kpi("kpi-day", "A day in production", `${secs(a.serve_seconds_per_day)} · ${usd(a.usd_per_day)}`,
               `serving time and cost a day on ${a.model_version || "?"}, over ${num(a.day_count)} day(s)`);
  }
  const base = rows.find((r) => String(r.scenario).endsWith(":baseline"));
  if (!base) return kpi("kpi-day", "A day in production", "none", "No production queries ingested and no simulation written to history.");
  kpi("kpi-day", "A day, as simulated today", `${secs(base.serve_seconds_per_day)} · ${usd(base.usd_per_day)}`,
      `${num(base.queries_per_day)} queries; no production queries ingested yet, so this is the simulation's baseline`);
}

function kpiEdits(att, rout) {
  const a = need(att), r = need(rout);
  if (a.length) {
    const kept = a.filter((x) => x.outcome === "accepted").length;
    return kpi("kpi-edits", "Edits kept", `${kept} of ${a.length}`, "measured by the acceptance check; the rest are recorded with the rule they failed");
  }
  const tried = r.reduce((s, x) => s + (x.edits_tried || 0), 0);
  const kept = r.reduce((s, x) => s + (x.edits_accepted || 0), 0);
  const spent = r.reduce((s, x) => s + (x.cost_usd || 0), 0);
  kpi("kpi-edits", "Edits kept", tried ? `${kept} of ${tried}` : "none tried",
      `${r.length} routine(s) so far, ${usd(spent)} in model calls`);
}

// ------------------------------------------------------------------ 2. Over time

function timelineQuality(res) {
  const runs = need(res).filter((r) => r.kind === "run" && r.decided);
  if (!runs.length) return show("timeline-quality", el("h3", null, "Quality"), muted("No eval run yet."));
  const mains = runs.filter(isMain);
  const lastMain = mains[mains.length - 1];
  // A partial run answered only some of the set's questions: named so.
  const items = runs.map((r) => ({
    name: lineName(r) + (r.full || !isMain(r) ? "" : " partial"), value: r.passed / r.decided,
    label: `${r.passed}/${r.decided} ${pct(r.passed / r.decided)}`,
    cls: !isMain(r) ? "exp" : r === lastMain ? "now" : "",
  }));
  show("timeline-quality", el("h3", null, "Quality: share of decided questions answered right"), bars(items, { rate: true }),
       el("div", "note", "A run marked partial answered only some of the set's questions."));
}

function timelineLatency(res) {
  const runs = need(res).filter((r) => r.kind === "perf" && has(r.total_ms) && !has(r.slice));
  if (!runs.length) return show("timeline-latency", el("h3", null, "Latency"), muted("No replay of the stored queries yet."));
  // Replays compare only over the same queries: one chart per workload size.
  const sizes = [...new Set(runs.map((r) => r.cases))].sort((a, b) => b - a);
  const frag = [el("h3", null, "Latency: total time to answer the stored queries once")];
  for (const n of sizes) {
    const rs = runs.filter((r) => r.cases === n);
    const mains = rs.filter(isMain);
    const lastMain = mains[mains.length - 1];
    frag.push(el("div", "note", `${num(n)} queries`));
    frag.push(bars(rs.map((r) => ({
      name: lineName(r), value: r.total_ms, label: `${ms(r.total_ms)} · p50 ${ms(r.p50_ms)}`,
      cls: !isMain(r) ? "exp" : r === lastMain ? "now" : "",
    }))));
  }
  show("timeline-latency", ...frag);
}

// ------------------------------------------------------------------ 3. Quality loop

function tags(res, tl) {
  const rows = need(res);
  const full = need(tl).filter((r) => r.kind === "run" && isMain(r) && r.full);
  const last = full[full.length - 1];
  const mine = last ? rows.filter((r) => r.run === last.run && r.decided) : [];
  if (!mine.length) return show("tags", el("h3", null, "Failures by kind of question"), muted("No tagged eval run yet."));
  mine.sort((a, b) => a.pass_rate - b.pass_rate || b.decided - a.decided);
  show("tags", el("h3", null, `Failures by kind of question, on ${last.run}`),
       table(mine, [
         ["tag", (r) => r.tag],
         ["right", (r) => `${r.passed} of ${r.decided}`, 1],
         ["", (r) => (r.passed < r.decided ? pill(`${r.decided - r.passed} wrong`, "bad") : pill("all right", "good"))]]),
       el("div", "note", "A question carries several tags, so the rows overlap."));
}

function attemptsTile(res) {
  const rows = need(res);
  if (!rows.length) return show("attempts", el("h3", null, "Edits tried"), muted("No edit has reached the acceptance check yet."));
  show("attempts", el("h3", null, "Edits tried"), table(rows, [
    ["when", (r) => when(r.at)],
    ["change", (r) => r.what],
    ["aimed at", (r) => String(r.issue || "").replace(/^[^:]*:/, "").replace(/-/g, " ")],
    ["targets fixed", (r) => `${num(r.targets_fixed)} of ${num(r.targets)}`, 1],
    ["broke", (r) => num(r.regressions), 1],
    ["kept?", (r) => pill(r.outcome, r.outcome === "accepted" ? "good" : "bad")],
    ["rule it failed", (r) => r.failed_rule || ""],
    ["lesson", (r) => r.lesson || ""]]));
}

function flipsTile(res) {
  const rows = need(res);
  if (!rows.length) return show("flips", el("h3", null, "Questions that changed verdict"), muted("No question has changed verdict between two versions yet: that needs an eval run on each."));
  show("flips", el("h3", null, "Questions that changed verdict between versions"), table(rows, [
    ["version", (r) => `${r.vs} → ${r.version}`],
    ["question", (r) => r.question || r.qid],
    ["was", (r) => pill(r.before, r.before === "right" ? "good" : "bad")],
    ["now", (r) => pill(r.after, r.after === "right" ? "good" : "bad")]]));
}

// The production numbers to read: one metric version (judge and rubric) and
// one basis, never mixed. The most judged pair wins, preferring answers.
function mainMetric(rows) {
  const score = (r) => (r.basis === "answer" ? 1e9 : 0) + (r.judged || 0);
  const best = [...rows].sort((a, b) => score(b) - score(a))[0];
  return best ? { metric: best.metric_version, basis: best.basis } : null;
}

function production(byVersion, failures) {
  const rows = need(byVersion);
  if (!rows.length) return show("production", el("h3", null, "In production"), muted("No production verdicts ingested yet: judge a sample of production turns (eval.py judge-sample) to see quality where people use it."));
  const m = mainMetric(rows);
  const same = (r) => r.metric_version === m.metric && r.basis === m.basis;
  const vs = rows.filter(same).sort((a, b) => String(a.model_version).localeCompare(String(b.model_version)));
  const fails = need(failures).filter(same);
  const frag = [el("h3", null, "In production: share of judged turns answered right, by version"),
    bars(vs.map((v, i) => ({ name: v.model_version, value: v.quality_rate,
      label: `${v.right_count}/${v.decided} ${pct(v.quality_rate)}`, cls: i === vs.length - 1 ? "now" : "" })), { rate: true })];
  if (fails.length) {
    frag.push(el("div", "note", "Why production answers were wrong, and who can fix it:"));
    frag.push(table(fails, [["cause", (r) => r.failure_code || "not diagnosed"], ["fix belongs to", (r) => r.owner || ""],
      ["wrong", (r) => num(r.judged), 1]]));
  }
  show("production", ...frag);
}

// ------------------------------------------------------------------ 4. Latency and cost loop

function scenariosTile(res) {
  const rows = need(res);
  if (!rows.length) return show("scenarios", el("h3", null, "Forecast against actual, a day"), muted("No simulation written to history and no production queries ingested: eval.py simulate --to-history writes a forecast."));
  const sorted = [...rows].sort((a, b) => (a.is_forecast === b.is_forecast ? (a.serve_seconds_per_day ?? 0) - (b.serve_seconds_per_day ?? 0) : a.is_forecast ? 1 : -1));
  show("scenarios", el("h3", null, "Forecast against actual, a day"), table(sorted, [
    ["scenario", (r) => (r.is_forecast ? pill(r.scenario, "exp") : pill(`actual ${r.model_version || ""}`, "plain"))],
    ["queries", (r) => num(r.queries_per_day), 1],
    ["serving time", (r) => secs(r.serve_seconds_per_day), 1],
    ["could be", (r) => (r.is_forecast && r.serve_seconds_low_per_day !== r.serve_seconds_high_per_day
      ? `${secs(r.serve_seconds_low_per_day)} to ${secs(r.serve_seconds_high_per_day)}` : ""), 1],
    ["p95 query", (r) => ms(r.p95_ms_avg), 1],
    ["answered by a table", (r) => pct(r.table_share_avg), 1],
    ["cost a day", (r) => usd(r.usd_per_day), 1]]),
    el("div", "note", "Cost is serving plus table builds, at the price card's rates. A forecast's range is wide where a table no replay has measured would answer: build it and replay to narrow it."));
}

function replays(versions, worst) {
  const vs = need(versions).filter((v) => has(v.perf_run));
  const frag = [el("h3", null, "Each version's replay of the stored queries")];
  // A replay compared with an earlier one carries total_ratio; without it the
  // faster, slower and changed counts are sums over nothing, not zeros.
  const cmp = (r, f) => (has(r.total_ratio) ? f(r) : "");
  frag.push(vs.length ? table(vs, [
    ["version", (r) => r.version], ["replay", (r) => r.perf_run],
    ["median", (r) => ms(r.p50_ms), 1], ["total", (r) => ms(r.total_ms), 1],
    ["vs the replay before", (r) => (has(r.total_ratio) ? `× ${num(r.total_ratio, 2)}` : "not compared"), 1],
    ["faster", (r) => cmp(r, (x) => num(x.faster)), 1], ["slower", (r) => cmp(r, (x) => num(x.slower)), 1],
    ["answers changed", (r) => cmp(r, (x) => (x.rows_changed ? pill(`${x.rows_changed}`, "bad") : pill("none", "good"))), 1]])
    : muted("No version has a replay yet."));
  const w = worst.error ? [] : worst.rows.filter((r) => has(r.p50_ms));
  if (w.length) {
    frag.push(el("div", "note", "Slowest sources in production, by day:"));
    frag.push(table(w.slice(0, 10), [["day", (r) => String(r.on_day || "").slice(0, 10)], ["source", (r) => r.source],
      ["served by", (r) => r.served_by], ["p50", (r) => ms(r.p50_ms), 1], ["p95", (r) => ms(r.p95_ms), 1],
      ["queries", (r) => num(r.query_count), 1]]));
  }
  show("replays", ...frag);
}

// ------------------------------------------------------------------ 5 and 6

function predictionsTile(res) {
  const rows = need(res);
  if (!rows.length) return show("predictions", muted("No prediction recorded yet: eval.py predict records one when a change goes to review."));
  const fmt = (r, v) => (r.loop === "quality" ? pct(v) : num(v, 1));
  show("predictions", table(rows, [
    ["made", (r) => when(r.made_at)], ["loop", (r) => r.loop], ["metric", (r) => r.metric],
    ["from", (r) => r.made_from], ["before", (r) => fmt(r, r.baseline), 1],
    ["predicted", (r) => `${fmt(r, r.predicted)} (${fmt(r, r.low)} to ${fmt(r, r.high)})`, 1],
    ["measured", (r) => (has(r.measured) ? `${fmt(r, r.measured)} on ${r.version}` : ""), 1],
    ["state", (r) => pill(r.state, r.state === "inside range" ? "good" : r.state === "outside range" ? "bad" : "plain")]]));
}

function routinesTile(res) {
  const rows = need(res);
  if (!rows.length) return show("routines", muted("No routine has run yet: eval.py routine runs one pass of a loop."));
  show("routines", table(rows, [
    ["when", (r) => when(r.started)], ["routine", (r) => r.label],
    ["loop", (r) => (r.kind === "speed" ? "latency" : r.kind)], ["mode", (r) => r.mode],
    ["ended", (r) => pill(r.outcome, r.outcome === "done" ? "good" : r.outcome === "done, needs a look" ? "exp" : "bad")],
    ["edits kept", (r) => (r.edits_tried ? `${num(r.edits_accepted)} of ${num(r.edits_tried)}` : ""), 1],
    ["model cost", (r) => usd(r.cost_usd), 1],
    ["what it said", (r) => r.reason || ""]]));
}

main();
