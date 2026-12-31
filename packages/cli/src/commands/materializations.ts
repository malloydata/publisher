// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { PublisherClient } from "../api/client.js";
import Table from "cli-table3";
import {
  logSuccess,
  logInfo,
  logOutput,
  logWarning,
  truncate,
} from "../utils/logger.js";

// A build settles at MANIFEST_FILE_READY or a failure/cancellation. For an
// auto-run, MANIFEST_FILE_READY means the tables are built and the package
// serves them: the manifest was loaded into it before the status moved (its
// metadata says `autoLoad: "failed"` when that load did not take, as when a
// host manifest was bound to the package while the run built). A package or
// version already bound to a host manifest refuses the run up front (409).
const SETTLED_STATUSES = ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"];
const SUCCESS_STATUSES = ["MANIFEST_FILE_READY"];

/**
 * The exit code of `--wait` for a run that built but is not served: its
 * manifest did not load into the package (`metadata.autoLoad: "failed"`), or
 * an item the run's manifest names answers live for a reason that is not by
 * design ({@link builtButNotServed}). Not 0, since queries are not answered
 * from those tables, and not 1, which is a failed build.
 */
export const BUILT_NOT_SERVED_EXIT_CODE = 2;

/** How long `--wait` waits for a run to settle unless `--timeout` says. */
export const DEFAULT_WAIT_TIMEOUT_MS = 900_000;

/** One row of the server's `MaterializationSummary`, as the CLI prints it. */
interface SummaryItem {
  name: string;
  kind: string;
  source?: string;
  sourceEntityId?: string;
  tier: string;
  destination?: string;
  state: string;
  serves: string;
  reason?: string;
  fixes?: string[];
}

const SERVES_TEXT: Record<string, string> = {
  serves: "served from its table",
  after_build: "served from its table once built",
  live: "answered live",
  extract: "answered from the extract it reads",
  not_judged: "serving not judged",
};

/**
 * One line per item of a materialization summary: what it is, where its
 * table lives, its state, whether queries are answered from it, and the
 * server's reason and fix when it gives them.
 */
export function summaryLines(items: readonly SummaryItem[]): string[] {
  return items.map((item) => {
    const named =
      item.kind === "view" && item.source
        ? `${item.source} -> ${item.name}`
        : item.name;
    const where = item.destination
      ? `${item.tier} on ${item.destination}`
      : item.tier;
    const serves = SERVES_TEXT[item.serves] ?? item.serves;
    const reason = item.reason !== undefined ? `, reason ${item.reason}` : "";
    const fix =
      item.fixes && item.fixes.length > 0
        ? `; fix: ${item.fixes.join(" ")}`
        : "";
    return `${item.kind} ${named} (${where}): ${item.state.replace(/_/g, " ")}; ${serves}${reason}${fix}`;
  });
}

/**
 * Live verdict reasons that are the author's design, not a failure to serve:
 * nothing on the published surface reaches the source, or a row-level gate
 * the table cannot keep sends its queries live. A built item answered live
 * for one of these does not make a run "built but not served".
 */
const LIVE_BY_DESIGN = new Set([
  "unreachable",
  "row_level_gate",
  "inherited_gate",
]);

/**
 * The items this run built that answer live for a reason that is not by
 * design: those the run's manifest names (by `sourceEntityId`), narrowed to
 * `sourceNames` when the run named sources. An item the server's summary
 * gives no `sourceEntityId` (an older server) is matched by `sourceNames`
 * alone, or counted when the run named none.
 */
export function builtButNotServed(
  items: readonly SummaryItem[],
  run: { manifest?: { entries?: Record<string, { error?: unknown }> } | null },
  sourceNames?: readonly string[],
): SummaryItem[] {
  const entries = run.manifest?.entries;
  const built = entries
    ? new Set(
        Object.entries(entries)
          .filter(([, e]) => !e?.error)
          .map(([id]) => id),
      )
    : undefined;
  const named =
    sourceNames && sourceNames.length > 0 ? new Set(sourceNames) : undefined;
  return items.filter(
    (item) =>
      item.state === "bound" &&
      item.serves === "live" &&
      !LIVE_BY_DESIGN.has(item.reason ?? "") &&
      (built === undefined ||
        item.sourceEntityId === undefined ||
        built.has(item.sourceEntityId)) &&
      (named === undefined ||
        named.has(item.name) ||
        (item.source !== undefined && named.has(item.source))),
  );
}

/** The server's `MaterializationSummary`, the parts the CLI prints. */
export interface Summary {
  items: SummaryItem[];
  /** Items off the package's published surface: counted, never named. */
  hiddenItems: number;
  /** Every item by state, hidden ones included. */
  counts: Record<string, number>;
}

/**
 * The package's materialization summary as the server computes it, read off
 * its serving state; undefined (with a warning) when the server answers none.
 * A current server leaves it out only when the served copy materializes
 * nothing; one that predates it still answers `serveVerdicts`.
 */
async function readSummary(
  client: PublisherClient,
  environmentName: string,
  packageName: string,
): Promise<Summary | undefined> {
  try {
    const state = await client.getPackageStatus(environmentName, packageName);
    const summary = state?.materializationSummary;
    const items = summary?.items;
    if (Array.isArray(items)) {
      return {
        items: items as SummaryItem[],
        hiddenItems:
          typeof summary.hiddenItems === "number" ? summary.hiddenItems : 0,
        counts: (summary.counts ?? {}) as Record<string, number>,
      };
    }
    if (Array.isArray(state?.serveVerdicts)) {
      logWarning(
        `No materialization summary for package ${packageName}: the server predates it`,
      );
      return undefined;
    }
    return { items: [], hiddenItems: 0, counts: {} };
  } catch (error) {
    logWarning(
      `Could not read the materialization summary for package ${packageName}: ${
        error instanceof Error ? error.message : String(error)
      }`,
    );
  }
  return undefined;
}

/**
 * The extracts a run built since it started. An extract is no `#(materialize)`
 * or `#(rollup)` item, so the summary does not list it; an older `builtAt` is
 * an entry the run carried forward, as the server's tally reads it.
 */
export function extractsBuilt(run: {
  startedAt?: string | null;
  manifest?: RunManifest | null;
}): number {
  const startedAt = Date.parse(run.startedAt ?? "");
  let built = 0;
  for (const entry of Object.values(run.manifest?.entries ?? {})) {
    if (entry?.error || entry?.extract === undefined) continue;
    // The server's `builtBefore` (domain/types.ts), which this package cannot import.
    const builtAt = Date.parse(entry.builtAt ?? "");
    if (!Number.isNaN(startedAt) && builtAt < startedAt) continue;
    built++;
  }
  return built;
}

const extractCount = (n: number) => `${n} ${n === 1 ? "extract" : "extracts"}`;

/**
 * The summary's text. An item off the package's published surface (a
 * building block its `index.malloy` does not export) is counted by the
 * server and never named, so a package whose every item is hidden still
 * materializes something: say how many, and their states from `counts`.
 * The `extracts` the run built are not items, so they are counted beside them.
 */
export function summaryText(
  packageName: string,
  summary: Summary,
  extracts = 0,
): string[] {
  const { items, hiddenItems, counts } = summary;
  const plural = (n: number) => (n === 1 ? "item" : "items");
  const ran = extractCount(extracts);
  if (items.length === 0) {
    if (hiddenItems === 0) {
      return extracts === 0
        ? [`Package ${packageName} materializes nothing.`]
        : [
            `Package ${packageName} has no #(materialize) or #(rollup) item. This run built ${ran}.`,
          ];
    }
    const states = Object.entries(counts)
      .filter(([, n]) => n > 0)
      .map(([state, n]) => `${n} ${state.replace(/_/g, " ")}`)
      .join(", ");
    return [
      `Materialization summary (${packageName}): ${hiddenItems} ${plural(
        hiddenItems,
      )} off the package's published surface, counted but not named${
        states ? `: ${states}` : ""
      }.`,
      ...(extracts === 0 ? [] : [`This run also built ${ran}.`]),
    ];
  }
  return [
    `Materialization summary (${packageName}):`,
    ...summaryLines(items).map((line) => `  ${line}`),
    ...(hiddenItems > 0
      ? [
          `  and ${hiddenItems} ${plural(
            hiddenItems,
          )} off the package's published surface, counted but not named`,
        ]
      : []),
    ...(extracts === 0 ? [] : [`  This run also built ${ran}.`]),
  ];
}

/** Print the summary and return it. */
async function printSummary(
  client: PublisherClient,
  environmentName: string,
  packageName: string,
  extracts?: number,
): Promise<Summary | undefined> {
  const summary = await readSummary(client, environmentName, packageName);
  if (summary === undefined) {
    // A build worker refuses the package status; the run itself still says what it built.
    if (extracts) logOutput(`This run built ${extractCount(extracts)}.`);
    return undefined;
  }
  for (const line of summaryText(packageName, summary, extracts)) {
    logOutput(line);
  }
  return summary;
}

/** One source a run failed to build, as its manifest reports it. */
interface RunFailure {
  sourceName?: string;
  refused?: boolean;
}

/** A run record's manifest: what it built, and what it failed to build. */
interface RunManifest {
  entries?: Record<
    string,
    {
      error?: unknown;
      sourceName?: string;
      extract?: unknown;
      builtAt?: string;
    }
  >;
  failures?: Record<string, RunFailure>;
}

/**
 * The sources a settled run failed to build, read off the run's own
 * manifest: `failures`, or on a server that predates it the `entries`
 * carrying an `error`. A refused source is left out: a refusal is the
 * model's, reported in the summary, not a build failure. Each failure is
 * named by the summary items it matches (by `sourceEntityId`, or by name
 * when the server gives the item none); one that matches no item is off
 * the package's published surface and only counted. With no summary (the
 * read failed, or the server predates it) nothing can be named, so every
 * failure is counted. Every failure here is this run's, the upstream sources
 * a `--source` run pulled in included.
 */
export function failedInRun(
  summary: Summary | undefined,
  run: { manifest?: RunManifest | null },
): { named: SummaryItem[]; hidden: number } {
  const items = summary?.items ?? [];
  const manifest = run.manifest;
  const failures: [string, RunFailure][] = manifest?.failures
    ? Object.entries(manifest.failures)
    : Object.entries(manifest?.entries ?? {})
        .filter(([, entry]) => Boolean(entry?.error))
        .map(([id, entry]) => [id, { sourceName: entry.sourceName }]);
  const named = new Set<SummaryItem>();
  let hidden = 0;
  for (const [id, failure] of failures) {
    if (failure?.refused) continue;
    const matches = items.filter((item) =>
      item.sourceEntityId !== undefined
        ? item.sourceEntityId === id
        : failure?.sourceName !== undefined &&
          (item.name === failure.sourceName ||
            item.source === failure.sourceName),
    );
    if (matches.length === 0) hidden++;
    for (const item of matches) named.add(item);
  }
  return { named: [...named], hidden };
}

/** A model file that a run went without (`metadata.omittedFiles`). */
interface OmittedFile {
  file: string;
  retryable?: boolean;
}

/**
 * What `--wait` says of the model files that a run went without; undefined
 * when there are none, and from a server that does not list them. No failure
 * of the run names their sources.
 */
export function leftOutText(run: { metadata?: unknown }): string | undefined {
  const { omittedFiles } = (run.metadata ?? {}) as {
    omittedFiles?: OmittedFile[];
  };
  if (!Array.isArray(omittedFiles) || omittedFiles.length === 0) {
    return undefined;
  }
  const n = omittedFiles.length;
  const again = omittedFiles.filter((each) => each.retryable === true);
  return `Left out: ${n} ${n === 1 ? "file" : "files"} (${omittedFiles
    .map(({ file }) => file)
    .join(
      ", ",
    )}). What they declare was not built; tables built before from the same text go on being used.${
    again.length > 0
      ? ` Run it again once what ${again.map(({ file }) => file).join(", ")} reads is back.`
      : ""
  }`;
}

// Each run records metadata.trigger (scheduler | on_demand) so a scheduled
// rebuild is distinguishable from a manual one; it lives in the free-form
// metadata object rather than a top-level field.
function triggerOf(m: any): string {
  return (m?.metadata as { trigger?: string } | null)?.trigger ?? "";
}

export async function listMaterializations(
  client: PublisherClient,
  environmentName: string,
  packageName: string,
  options: { limit?: number; offset?: number } = {},
): Promise<void> {
  const materializations = await client.listMaterializations(
    environmentName,
    packageName,
    options.limit,
    options.offset,
  );

  if (materializations.length === 0) {
    logInfo(`No materializations in package: ${packageName}`);
    return;
  }

  const table = new Table({
    head: ["ID", "Status", "Trigger", "Started", "Completed", "Error"],
  });

  materializations.forEach((m: any) => {
    table.push([
      m.id ?? "",
      m.status ?? "",
      triggerOf(m),
      m.startedAt ?? "",
      m.completedAt ?? "",
      m.error ? truncate(m.error) : "",
    ]);
  });

  logOutput(table.toString());
}

export async function getMaterialization(
  client: PublisherClient,
  environmentName: string,
  packageName: string,
  materializationId: string,
): Promise<void> {
  const materialization = await client.getMaterialization(
    environmentName,
    packageName,
    materializationId,
  );
  logOutput(JSON.stringify(materialization, null, 2));
}

/**
 * Create a materialization (auto-run): the publisher compiles, self-assigns
 * table names, builds every persist source (or those `sourceNames` names), and
 * auto-loads the manifest, settling at MANIFEST_FILE_READY. With `wait`, poll
 * until the run settles and print the package's materialization summary;
 * without it, return immediately with a status hint.
 *
 * Resolves to the process exit code the caller should set: 0,
 * BUILT_NOT_SERVED_EXIT_CODE, or 1 when the run settled but items in it
 * failed to build, those off the published surface included (read off the
 * run's manifest, so a summary that could not be read still exits 1), or the
 * run went without a model file ({@link leftOutText}). A
 * failed or timed-out build throws instead,
 * and so does a refused one: a package or version bound to a host manifest
 * answers 409 and nothing is built, so the CLI exits 1, `--wait` or not.
 */
export async function materialize(
  client: PublisherClient,
  environmentName: string,
  packageName: string,
  options: {
    forceRefresh?: boolean;
    reseed?: boolean;
    sourceNames?: string[];
    wait?: boolean;
    pollIntervalMs?: number;
    timeoutMs?: number;
  } = {},
): Promise<number> {
  const created = await client.createMaterialization(
    environmentName,
    packageName,
    {
      forceRefresh: options.forceRefresh,
      reseed: options.reseed,
      ...(options.sourceNames &&
        options.sourceNames.length > 0 && { sourceNames: options.sourceNames }),
    },
  );
  const id = created.id as string | undefined;
  if (!id) {
    throw new Error("Publisher returned a materialization with no id");
  }
  logSuccess(`Created materialization: ${id} (status: ${created.status})`);

  if (!options.wait) {
    logInfo(
      `Run "malloy-pub get materialization ${id} --environment ${environmentName} --package ${packageName}" to check status.`,
    );
    return 0;
  }

  const settledStatuses = SETTLED_STATUSES;
  const successStatuses = SUCCESS_STATUSES;

  const pollIntervalMs = options.pollIntervalMs ?? 2000;
  const timeoutMs = options.timeoutMs ?? DEFAULT_WAIT_TIMEOUT_MS;
  const deadline = Date.now() + timeoutMs;

  let current = created;
  while (!settledStatuses.includes(current.status) && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, pollIntervalMs));
    current = await client.getMaterialization(environmentName, packageName, id);
  }

  // Always print the final record for visibility.
  logOutput(JSON.stringify(current, null, 2));

  // A settled run, built or not: what each item's state now is, and why.
  const summary = settledStatuses.includes(current.status)
    ? await printSummary(
        client,
        environmentName,
        packageName,
        extractsBuilt(current),
      )
    : undefined;

  if (successStatuses.includes(current.status)) {
    // Built, but its manifest did not load into the package: queries are not
    // answered from the new tables. Reported after the build failures below,
    // because a failed build is exit 1 even when the load failed too.
    const metadata = (current.metadata ?? {}) as Record<string, unknown>;
    const loadFailed = metadata.autoLoad === "failed";
    if (loadFailed) {
      logWarning(
        `Materialization ${id} built but not served: ${String(
          metadata.autoLoadError ?? current.error ?? "the manifest load failed",
        )}`,
      );
    }
    // The run settled, but sources in it failed to build, named or off the
    // published surface (counted, never named): a failed build, exit 1. The
    // run's own manifest says so, so this does not wait on the summary: with
    // none, the failures are counted rather than named.
    const leftOut = leftOutText(current);
    if (leftOut) logWarning(leftOut);
    {
      const failed = failedInRun(summary, current);
      const plural = (n: number) => (n === 1 ? "item" : "items");
      const parts = [
        ...failed.named.map((item) => item.name),
        ...(failed.hidden > 0
          ? [
              summary
                ? `${failed.hidden} ${plural(
                    failed.hidden,
                  )} off the package's published surface`
                : `${failed.hidden} ${plural(failed.hidden)}`,
            ]
          : []),
      ];
      if (parts.length > 0) {
        // A failed rebuild leaves an older table serving; say which is which.
        const names = (items: SummaryItem[]) =>
          items.map((item) => item.name).join(", ");
        const live = failed.named.filter((item) => item.serves === "live");
        const kept = failed.named.filter((item) => item.serves === "serves");
        const after = [
          ...(live.length > 0
            ? [
                ` Queries on ${names(live)} are answered live until a build succeeds.`,
              ]
            : []),
          ...(kept.length > 0
            ? [
                ` Queries on ${names(kept)} are served from the last good build.`,
              ]
            : []),
        ].join("");
        logWarning(
          `Materialization ${id} built, but ${parts.join(
            " and ",
          )} failed to build.${after}`,
        );
        return 1;
      }
    }
    if (leftOut) return 1;
    // Only the load failed: not a failure of the build, so its own exit
    // code, distinct from 1.
    if (loadFailed) return BUILT_NOT_SERVED_EXIT_CODE;
    // Built and loaded, but an item it built answers live for a reason that
    // is not by design: the same exit.
    const builtLive = builtButNotServed(
      summary?.items ?? [],
      current,
      options.sourceNames,
    );
    if (builtLive.length > 0) {
      logWarning(
        `Materialization ${id} built but not served: ${builtLive
          .map((item) => `${item.name} (${item.reason ?? "live"})`)
          .join(", ")} answered live`,
      );
      return BUILT_NOT_SERVED_EXIT_CODE;
    }
    logSuccess(`Materialization ${id} ready: ${current.status}`);
    return 0;
  }

  // Non-success: throw so the CLI exits non-zero. The index.ts action's catch
  // turns a thrown error into logError + process.exit(1), which is what a
  // CI/automation caller relying on --wait's exit code needs.
  if (!settledStatuses.includes(current.status)) {
    throw new Error(
      `Timed out waiting for materialization ${id} after ${Math.round(
        timeoutMs / 1000,
      )}s (last status: ${current.status}). The build may still be running.`,
    );
  }
  throw new Error(
    `Materialization ${id} finished: ${current.status}${
      current.error ? ` - ${current.error}` : ""
    }`,
  );
}

export async function stopMaterialization(
  client: PublisherClient,
  environmentName: string,
  packageName: string,
  materializationId: string,
): Promise<void> {
  const result = await client.materializationAction(
    environmentName,
    packageName,
    materializationId,
    "cancel",
  );
  logSuccess(
    `Stopped materialization: ${materializationId} (status: ${result.status})`,
  );
}

export async function deleteMaterialization(
  client: PublisherClient,
  environmentName: string,
  packageName: string,
  materializationId: string,
): Promise<void> {
  await client.deleteMaterialization(
    environmentName,
    packageName,
    materializationId,
  );
  logSuccess(`Deleted materialization: ${materializationId}`);
}
