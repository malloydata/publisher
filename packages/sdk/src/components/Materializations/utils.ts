// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { Materialization, MaterializationStatus } from "../../client";

/**
 * Non-terminal phases of a build: PENDING (building) -> MANIFEST_ROWS_READY
 * (tables built, manifest recorded, and an auto-run's manifest loading into
 * its package) -> MANIFEST_FILE_READY (terminal: an auto-run's package serves
 * the new tables). Any non-terminal phase may be polled and stopped.
 */
export function isActiveStatus(status?: MaterializationStatus): boolean {
   return (
      status === MaterializationStatus.Pending ||
      status === MaterializationStatus.ManifestRowsReady
   );
}

export function isTerminalStatus(status?: MaterializationStatus): boolean {
   return (
      status === MaterializationStatus.ManifestFileReady ||
      status === MaterializationStatus.Failed ||
      status === MaterializationStatus.Cancelled
   );
}

/**
 * Human-friendly status label. The publisher drives every phase automatically,
 * so the intermediate states (PENDING / MANIFEST_ROWS_READY) both read as
 * "Pending" and the terminal success state reads as "Done". Failures and
 * cancellations keep their own labels.
 */
export function statusLabel(status?: MaterializationStatus): string {
   switch (status) {
      case MaterializationStatus.ManifestFileReady:
         return "Done";
      case MaterializationStatus.Failed:
         return "Failed";
      case MaterializationStatus.Cancelled:
         return "Cancelled";
      case MaterializationStatus.Pending:
      case MaterializationStatus.ManifestRowsReady:
         return "Pending";
      default:
         return "Unknown";
   }
}

type ChipColor = "default" | "info" | "success" | "error" | "warning";

export function statusColor(status?: MaterializationStatus): ChipColor {
   switch (status) {
      case MaterializationStatus.ManifestRowsReady:
         return "info";
      case MaterializationStatus.ManifestFileReady:
         return "success";
      case MaterializationStatus.Failed:
         return "error";
      case MaterializationStatus.Cancelled:
         return "warning";
      case MaterializationStatus.Pending:
      default:
         return "default";
   }
}

/**
 * Whether an auto-run built its tables but its manifest did not load into the
 * package (`metadata.autoLoad: "failed"`): it reached MANIFEST_FILE_READY, but
 * queries are not answered from the new tables.
 */
export function builtNotServed(materialization: Materialization): boolean {
   return (
      materialization.status === MaterializationStatus.ManifestFileReady &&
      parseMetadata(materialization).autoLoad === "failed"
   );
}

/** How many files and sources a run that reached MANIFEST_FILE_READY did not build. */
function leftOutCount(materialization: Materialization): number {
   return materialization.status === MaterializationStatus.ManifestFileReady
      ? omittedFilesOf(materialization).length +
           failedSourcesOf(materialization).length
      : 0;
}

/**
 * {@link statusLabel} for a run, which reads apart one that is not served, and one
 * that did not build everything.
 */
export function runLabel(materialization: Materialization): string {
   if (builtNotServed(materialization)) return "Built, not served";
   const leftOut = leftOutCount(materialization);
   return leftOut > 0
      ? `Built, ${leftOut} left out`
      : statusLabel(materialization.status);
}

/** {@link statusColor} for a run: one that {@link runLabel} reads apart is a warning. */
export function runColor(materialization: Materialization): ChipColor {
   return builtNotServed(materialization) || leftOutCount(materialization) > 0
      ? "warning"
      : statusColor(materialization.status);
}

/**
 * Shape of Materialization.metadata. The generated client types it as
 * `object | null`, so callers must read it through parseMetadata(), which
 * narrows defensively and tolerates a missing or differently-shaped object.
 */
export interface MaterializationMetadata {
   forceRefresh?: boolean;
   sourceNames?: string[];
   mode?: "auto" | "orchestrated";
   /**
    * What initiated the run. `scheduler` = the standalone scheduler fired the
    * package's `materialization.schedule` cron; `on_demand` (default) = an
    * explicit API/UI create. Recorded on the run so a scheduled rebuild is
    * distinguishable from a manual one; read with {@link isScheduledRun}.
    */
   trigger?: "on_demand" | "scheduler";
   sourcesBuilt?: number;
   sourcesReused?: number;
   /**
    * Persist sources the eligibility gate refused, so the run skipped them and
    * they serve live. Absent when the run refused nothing; the refused sources
    * themselves are named in `refusedSources`, beside this count.
    */
   sourcesRefused?: number;
   /**
    * The sources auto-run refused, keyed by sourceID. An orchestrated run
    * reports its refusals in the manifest's `failures` instead, marked
    * `refused`; {@link refusedSourcesOf} reads both.
    */
   refusedSources?: Record<string, { name: string; message: string }>;
   /**
    * An auto-run's manifest load, recorded when it reaches MANIFEST_FILE_READY:
    * `loaded`, or `failed` with the step and error. Absent on an orchestrated
    * run, which loads nothing.
    */
   autoLoad?: "loaded" | "failed";
   autoLoadStep?: string;
   autoLoadError?: string;
   /** The model files that the run went without; no failure names their sources. */
   omittedFiles?: OmittedFile[];
}

/** A model file that a run went without: its path, and whether a later run may build it. */
export interface OmittedFile {
   file: string;
   retryable?: boolean;
}

/** One source a run did not build because the eligibility gate refused it. */
export interface RunRefusal {
   name: string;
   message: string;
}

/**
 * Every source the run refused, from either place a run records one: the
 * metadata list auto-run writes, and the `failures` an orchestrated run marks
 * `refused`. Sorted by name so the list reads the same on every render.
 */
export function refusedSourcesOf(
   materialization: Materialization,
): RunRefusal[] {
   const fromMetadata = Object.values(
      parseMetadata(materialization).refusedSources ?? {},
   ).map((r) => ({ name: r.name, message: r.message }));
   const fromFailures = Object.values(materialization.manifest?.failures ?? {})
      .filter((f) => f.refused)
      .map((f) => ({
         name: f.sourceName ?? f.sourceEntityId,
         message: f.reason,
      }));
   return [...fromMetadata, ...fromFailures].sort((a, b) =>
      a.name.localeCompare(b.name),
   );
}

/** Every source that failed to build, a refused one aside, sorted by name. */
export function failedSourcesOf(
   materialization: Materialization,
): RunRefusal[] {
   return Object.values(materialization.manifest?.failures ?? {})
      .filter((f) => !f.refused)
      .map((f) => ({
         name: f.sourceName ?? f.sourceEntityId,
         message: f.reason,
      }))
      .sort((a, b) => a.name.localeCompare(b.name));
}

/** The model files that the run went without. None from a server that does not list them. */
export function omittedFilesOf(
   materialization: Materialization,
): OmittedFile[] {
   const { omittedFiles } = parseMetadata(materialization);
   return Array.isArray(omittedFiles) ? omittedFiles : [];
}

/**
 * The run's source counts, joined by `separator`. Refused sources are named
 * only when there are some, so a clean run reads as it always has.
 */
export function sourcesSummary(
   meta: MaterializationMetadata,
   separator: string,
): string {
   const parts = [
      `${meta.sourcesBuilt ?? 0} built`,
      `${meta.sourcesReused ?? 0} reused`,
   ];
   if (meta.sourcesRefused) parts.push(`${meta.sourcesRefused} refused`);
   return parts.join(separator);
}

export function parseMetadata(
   materialization: Materialization,
): MaterializationMetadata {
   return (materialization.metadata ?? {}) as MaterializationMetadata;
}

/** Whether the scheduler fired the run. */
export function isScheduledRun(meta: MaterializationMetadata): boolean {
   return meta.trigger === "scheduler";
}

/** Human label for how a run was initiated. */
export function triggerLabel(
   meta: MaterializationMetadata,
): "Scheduled" | "Manual" {
   return isScheduledRun(meta) ? "Scheduled" : "Manual";
}

/** Human-readable elapsed time between two ISO timestamps (to now if open). */
export function formatDuration(
   startedAt?: string | null,
   completedAt?: string | null,
): string {
   if (!startedAt) return "-";
   const start = new Date(startedAt).getTime();
   const end = completedAt ? new Date(completedAt).getTime() : Date.now();
   const totalMs = Math.max(0, end - start);
   if (totalMs < 1000) return `${totalMs}ms`;
   const seconds = Math.round(totalMs / 1000);
   if (seconds < 60) return `${seconds}s`;
   const minutes = Math.floor(seconds / 60);
   const remSeconds = seconds % 60;
   if (minutes < 60) return `${minutes}m ${remSeconds}s`;
   const hours = Math.floor(minutes / 60);
   const remMinutes = minutes % 60;
   return `${hours}h ${remMinutes}m`;
}

/** Absolute, locale-formatted timestamp (e.g. "Jun 19, 2026, 3:33 PM"). */
export function formatTimestamp(iso?: string | null): string {
   if (!iso) return "—";
   const date = new Date(iso);
   if (Number.isNaN(date.getTime())) return "—";
   return date.toLocaleString(undefined, {
      year: "numeric",
      month: "short",
      day: "numeric",
      hour: "numeric",
      minute: "2-digit",
   });
}

/** Compact relative timestamp, e.g. "just now", "5m ago", "2h ago", "3d ago". */
export function formatRelativeTime(iso?: string | null): string {
   if (!iso) return "-";
   const then = new Date(iso).getTime();
   const seconds = Math.round((Date.now() - then) / 1000);
   if (seconds < 60) return "just now";
   const minutes = Math.floor(seconds / 60);
   if (minutes < 60) return `${minutes}m ago`;
   const hours = Math.floor(minutes / 60);
   if (hours < 24) return `${hours}h ago`;
   const days = Math.floor(hours / 24);
   return `${days}d ago`;
}
