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
 * an item it built answers live (the package's materialization summary says
 * `state: built`, `serves: live`). Not 0, since queries are not answered from
 * those tables, and not 1, which is a failed build.
 */
export const BUILT_NOT_SERVED_EXIT_CODE = 2;

/** How long `--wait` waits for a run to settle unless `--timeout` says. */
export const DEFAULT_WAIT_TIMEOUT_MS = 900_000;

/** One row of the server's `MaterializationSummary`, as the CLI prints it. */
interface SummaryItem {
  name: string;
  kind: string;
  source?: string;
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
 * The package's materialization summary as the server computes it, read off
 * its serving state; undefined (with a warning) when the server answers none,
 * as a server that predates it does.
 */
async function readSummary(
  client: PublisherClient,
  environmentName: string,
  packageName: string,
): Promise<SummaryItem[] | undefined> {
  try {
    const state = await client.getPackageStatus(environmentName, packageName);
    const items = state?.materializationSummary?.items;
    if (Array.isArray(items)) return items as SummaryItem[];
    logWarning(
      `No materialization summary for package ${packageName}: the server does not report one`,
    );
  } catch (error) {
    logWarning(
      `Could not read the materialization summary for package ${packageName}: ${
        error instanceof Error ? error.message : String(error)
      }`,
    );
  }
  return undefined;
}

/** Print the summary, one line per item, and return its items. */
async function printSummary(
  client: PublisherClient,
  environmentName: string,
  packageName: string,
): Promise<SummaryItem[] | undefined> {
  const items = await readSummary(client, environmentName, packageName);
  if (items === undefined) return undefined;
  if (items.length === 0) {
    logInfo(`Package ${packageName} materializes nothing.`);
    return items;
  }
  logOutput(`Materialization summary (${packageName}):`);
  for (const line of summaryLines(items)) logOutput(`  ${line}`);
  return items;
}

// Each run records metadata.trigger (scheduler | on_demand; servers before
// 0.15 wrote SCHEDULER | ON_DEMAND) so a scheduled rebuild is distinguishable
// from a manual one; it lives in the free-form metadata object rather than a
// top-level field. Shown lower-cased, so both spellings read the same.
function triggerOf(m: any): string {
  return (
    (m?.metadata as { trigger?: string } | null)?.trigger ?? ""
  ).toLowerCase();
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
 * Resolves to the process exit code the caller should set: 0, or
 * BUILT_NOT_SERVED_EXIT_CODE. A failed or timed-out build throws instead,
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
  const items = settledStatuses.includes(current.status)
    ? await printSummary(client, environmentName, packageName)
    : undefined;

  if (successStatuses.includes(current.status)) {
    // Built, but its manifest did not load into the package: queries are not
    // answered from the new tables. Not a failure of the build, so its own
    // exit code, distinct from 1.
    const metadata = (current.metadata ?? {}) as Record<string, unknown>;
    if (metadata.autoLoad === "failed") {
      logWarning(
        `Materialization ${id} built but not served: ${String(
          metadata.autoLoadError ?? current.error ?? "the manifest load failed",
        )}`,
      );
      return BUILT_NOT_SERVED_EXIT_CODE;
    }
    // Built and loaded, but an item it built answers live: the same exit.
    const builtLive = (items ?? []).filter(
      (item) => item.state === "built" && item.serves === "live",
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
    "stop",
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
