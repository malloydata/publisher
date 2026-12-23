// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import * as jsc from "bun:jsc";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   installDuckDBHardClose,
   pendingDuckDBReleases,
} from "../service/duckdb/duckdb_hard_close";
import { installDuckDBInstanceSharing } from "../service/duckdb/duckdb_instance_sharing";
import { installDuckDBStatementGate } from "../service/duckdb/duckdb_statement_gate";

// The dropped-stream probe of duckdb_hard_close.spec.ts: it drops a stream
// unfinished and says whether the wrapper is collected, and what holds it if
// not. It only ever runs as this file's main, in a process of its own, never
// in a test process (see `probeInChild`).

type ActiveDB = (typeof DuckDBConnection.activeDBs)[string];

/** A wrapper whose class name only the drop uses, so a heap snapshot finds it. */
class DroppedStreamWrapper extends DuckDBConnection {}

/**
 * Open a connection on the instance of `dir`, read one row of a stream, and
 * close it with the stream unfinished. Returns its instance: nothing keeps
 * the wrapper reachable.
 */
async function dropUnfinishedStream(dir: string): Promise<ActiveDB> {
   const connection = new DroppedStreamWrapper({
      name: "duckdb",
      databasePath: ":memory:",
      workingDirectory: dir,
      threads: 2,
   });
   await connection.runSQL("SELECT 1");
   const { shareKey } = connection as unknown as { shareKey: string };
   const activeDB = DuckDBConnection.activeDBs[shareKey];
   const stream = connection
      .runSQLStream("SELECT i FROM range(10000) t(i)", { rowLimit: 10000 })
      [Symbol.asyncIterator]();
   await stream.next();
   await connection.close();
   return activeDB;
}

/** Count the `closeSync` calls an instance gets, and run them. */
export function countCloses(activeDB: ActiveDB) {
   const instance = activeDB.instance as { closeSync(): void };
   const closeSync = instance.closeSync.bind(instance);
   const counter = { calls: 0 };
   instance.closeSync = () => {
      counter.calls++;
      closeSync();
   };
   return counter;
}

type Probe = "dropped" | "planted" | "on-the-stack";

/**
 * Run a probe in a fresh process, for at most 30 s, and return what it says of
 * the wrapper: `dropped` drops a stream unfinished, and the other two hold a
 * wrapper on purpose, on a global or only on a stack frame.
 *
 * JSC's optimizing compiler is off there, because its worklist is a GC root:
 * when the drop itself started a compile, the worklist held the wrapper until
 * the code ran again, which after the last drop is never. In a process warm
 * enough to compile it, the wrapper so outlived any wait (#2936). A process of
 * its own also keeps the heap small: a snapshot crashes Bun on one the size of
 * a test shard's.
 */
export function probeInChild(probe: Probe): string {
   const child = Bun.spawnSync([process.execPath, import.meta.path, probe], {
      timeout: 30_000,
      env: { ...process.env, BUN_JSC_useDFGJIT: "0" },
   });
   const said = /<probe>([^]*)<\/probe>/.exec(child.stdout.toString())?.[1];
   if (child.exitCode === 0 && said !== undefined) return said;
   return `the probe failed (exit ${child.exitCode}, signal ${child.signalCode ?? "none"}): ${child.stderr.toString().slice(-2000)}`;
}

/**
 * The shortest chain of strong references from a GC root to an object of
 * class `className`, as `root(<reason>) -> Class` then `<edge> -> Class`
 * steps; null when the object is alive but no root in the heap graph reaches
 * it (it is held from outside the graph, as by a conservatively scanned
 * stack word); undefined when no such object is alive (the snapshot's own
 * collection freed it). Only for a small heap: see `probeInChild`.
 */
function strongPathTo(className: string): string[] | null | undefined {
   // Bun's own heap snapshot of the GC graph, which bun:jsc's types omit.
   const snapshot = (
      jsc as unknown as { generateHeapSnapshotForDebugging(): unknown }
   ).generateHeapSnapshotForDebugging() as {
      nodes: Array<number | string>;
      nodeClassNames: string[];
      edges: number[];
      edgeTypes: string[];
      edgeNames: string[];
      roots: number[];
      labels: string[];
   };
   // Nodes are [id, size, class, flags, label, cell, wrapped]; edges are
   // [from, to, type, name]; roots are [node, reason, reachability].
   const classOf = new Map<number, string>();
   for (let i = 0; i < snapshot.nodes.length; i += 7) {
      classOf.set(
         snapshot.nodes[i] as number,
         snapshot.nodeClassNames[snapshot.nodes[i + 2] as number],
      );
   }
   const targets = new Set(
      [...classOf].filter(([, c]) => c === className).map(([id]) => id),
   );
   if (targets.size === 0) return undefined;
   const out = new Map<number, Array<[number, string]>>();
   for (let i = 0; i < snapshot.edges.length; i += 4) {
      const [from, to, type, name] = snapshot.edges.slice(i, i + 4);
      const kind = snapshot.edgeTypes[type];
      const label =
         kind === "Index"
            ? `[${name}]`
            : kind === "Internal"
              ? "(internal)"
              : snapshot.edgeNames[name];
      // Appended in place: copying the list per edge is quadratic in a large heap.
      const edges = out.get(from);
      if (edges) edges.push([to, label]);
      else out.set(from, [[to, label]]);
   }
   const reachedFrom = new Map<number, [number, string]>();
   const queue: number[] = [];
   for (let i = 0; i < snapshot.roots.length; i += 3) {
      const id = snapshot.roots[i];
      if (reachedFrom.has(id)) continue;
      reachedFrom.set(id, [
         -1,
         `root(${snapshot.labels[snapshot.roots[i + 1]]})`,
      ]);
      queue.push(id);
   }
   for (let head = 0; head < queue.length; head++) {
      const id = queue[head];
      if (targets.has(id)) {
         const path: string[] = [];
         for (let at = id; at !== -1; ) {
            const [from, label] = reachedFrom.get(at)!;
            path.unshift(`${label} -> ${classOf.get(at)}`);
            at = from;
         }
         return path;
      }
      for (const [to, label] of out.get(id) ?? []) {
         if (reachedFrom.has(to)) continue;
         reachedFrom.set(to, [id, label]);
         queue.push(to);
      }
   }
   return null;
}

/** What the heap graph says of the wrapper. */
function wrapperState(): string {
   const path = strongPathTo(DroppedStreamWrapper.name);
   if (path === undefined) return "collected";
   return path === null
      ? "alive, with no strong path from a GC root"
      : `held by a strong path:\n${path.join("\n")}`;
}

async function probeDrop(): Promise<string> {
   installDuckDBInstanceSharing();
   installDuckDBStatementGate();
   installDuckDBHardClose();
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "dropped-stream-"));
   try {
      // Dropped from a task of its own, so no frame of this stack points at
      // the wrapper.
      const activeDB = await new Promise<ActiveDB>((resolve, reject) =>
         setImmediate(() => dropUnfinishedStream(dir).then(resolve, reject)),
      );
      const closes = countCloses(activeDB);
      // Each round yields to a timer, so the FinalizationRegistry's cleanup (a
      // task JSC queues after a collection) runs.
      const deadline = Date.now() + 5_000;
      while (closes.calls === 0 && Date.now() < deadline) {
         Bun.gc(true);
         await new Promise((resolve) => setTimeout(resolve, 10));
      }
      if (closes.calls > 0) {
         return `collected, its instance closed ${closes.calls === 1 ? "once" : `${closes.calls} times`}, ${pendingDuckDBReleases()} releases pending`;
      }
      const state = wrapperState();
      return state === "collected"
         ? "collected, but its instance not closed"
         : state;
   } finally {
      fs.rmSync(dir, { recursive: true, force: true });
   }
}

/** A wrapper that never opened: enough to look for in the heap. */
const unopened = () =>
   Object.create(DroppedStreamWrapper.prototype) as DroppedStreamWrapper;

function probePlanted(): string {
   (globalThis as Record<string, unknown>).__planted = unopened();
   return wrapperState();
}

function probeOnTheStack(): string {
   const local = unopened();
   const state = wrapperState();
   // Read after the snapshot, so this frame holds it throughout.
   return local instanceof DroppedStreamWrapper ? state : "unreachable";
}

if (import.meta.main) {
   const probe = process.argv[2] as Probe;
   const said =
      probe === "planted"
         ? probePlanted()
         : probe === "on-the-stack"
           ? probeOnTheStack()
           : await probeDrop();
   fs.writeSync(1, `<probe>${said}</probe>`);
   process.exit(0);
}
