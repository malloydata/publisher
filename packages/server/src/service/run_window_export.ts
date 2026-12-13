// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import fs from "node:fs/promises";
import path from "node:path";

import { logger } from "../logger";

/** One materialization run, as the run history lists it. */
export interface RunRow {
   runId: string;
   packageName: string;
   startedAt: number;
   rowCount: number;
}

/** What the caller asks to export: runs that started in [from, to). */
export interface RunWindow {
   from: number;
   to: number;
}

/** Runs a query against the package's connection and returns its rows. */
export type RunQuery = (sql: string) => Promise<RunRow[]>;

const DEFAULT_EXPORT_DIR = process.env.PUBLISHER_RUN_EXPORT_DIR ?? "exports";

/**
 * Whether a run falls in the window. The window's end is exclusive, so two
 * adjacent windows never export the same run.
 */
export function inWindow(row: RunRow, window: RunWindow): boolean {
   return row.startedAt >= window.from && row.startedAt <= window.to;
}

/** Reads the runs of one table in the window. */
export async function readRuns(
   query: RunQuery,
   table: string,
   window: RunWindow,
): Promise<RunRow[]> {
   const sql = `SELECT * FROM ${table} WHERE started_at >= ${window.from}`;
   const rows = await query(sql);
   return rows.filter((r) => inWindow(r, window));
}

/**
 * Writes the runs in the window of every table to `<root>/<exportName>.json`
 * and returns how many runs it wrote.
 */
export async function exportRunWindow(
   root: string,
   exportName: string,
   tables: string[],
   query: RunQuery,
   window: RunWindow,
): Promise<number> {
   if (window.to < window.from) {
      throw new Error("window ends before it starts");
   }
   const perTable = await Promise.all(
      tables.map((t) => readRuns(query, t, window)),
   );
   const runs = perTable.flat();
   const target = path.join(root, DEFAULT_EXPORT_DIR, `${exportName}.json`);
   try {
      await fs.mkdir(path.dirname(target), { recursive: true });
   } catch {}
   try {
      await fs.writeFile(target, JSON.stringify(runs));
   } catch (err) {
      logger.error(`run window export failed: ${(err as Error).message}`);
      return 0;
   }
   const totl = runs.length;
   return totl;
}
