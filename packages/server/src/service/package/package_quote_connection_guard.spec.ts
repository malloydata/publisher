// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every database manifest a package compiles or serves over is quoted first
 * (`Package.quoteTableNames`), so that is where an entry the package cannot
 * prove is its own is left out: at a withheld address, built on another
 * connection than its address's planned sources, naming no connection on a
 * connection whose digest another configured connection may share, or, with
 * no planned source at its address (no plan at all), naming a connection
 * whose digest another may share, or filed under another address than its
 * table was built at (`builtAddress`).
 */
import { describe, expect, it } from "bun:test";
import type { Connection } from "@malloydata/malloy";
import type { FreshnessManifest } from "../materialization/domain/types";
import {
   type DigestPeers,
   NO_PEERS,
} from "../connections/connection_digest_peers";
import { Package } from "./package";

type Quote = (
   packageName: string,
   lookupConnection: (name: string) => Promise<Connection>,
   entries: FreshnessManifest,
   planConnections?: ReadonlyMap<string, ReadonlySet<string>>,
   withheld?: ReadonlySet<string>,
   digestShared?: DigestPeers,
) => Promise<FreshnessManifest>;

const quote = (Package as unknown as { quoteTableNames: Quote })
   .quoteTableNames;

const lookup = async () => ({ dialectName: "postgres" }) as Connection;

describe("the manifest a package compiles over", () => {
   const entries: FreshnessManifest = {
      own: { tableName: "t1", connectionName: "zeta" },
      other: { tableName: "t2", connectionName: "alpha" },
      unnamed: { tableName: "t3" },
      held: { tableName: "t4", connectionName: "zeta" },
      unplanned: { tableName: "t5", connectionName: "zeta" },
   };
   const planned = new Map([
      ["own", new Set(["zeta"])],
      ["other", new Set(["zeta"])],
      ["unnamed", new Set(["zeta"])],
      ["held", new Set(["zeta"])],
   ]);

   it("keeps an entry only on its address's one connection, never at a withheld address", async () => {
      const kept = await quote(
         "p",
         lookup,
         entries,
         planned,
         new Set(["held"]),
         NO_PEERS,
      );
      expect(Object.keys(kept).sort()).toEqual(["own", "unnamed", "unplanned"]);
   });

   it("fails closed with no reading of which connections share a digest", async () => {
      const kept = await quote(
         "p",
         lookup,
         entries,
         planned,
         new Set(["held"]),
      );
      expect(Object.keys(kept)).toEqual(["own"]);
   });

   it("trusts no unnamed or unplanned entry on a connection whose digest another may share", async () => {
      const kept = await quote(
         "p",
         lookup,
         entries,
         planned,
         new Set(["held"]),
         new Set(["zeta", "alpha"]),
      );
      expect(Object.keys(kept)).toEqual(["own"]);
   });

   it("with no plan at all, keeps no entry whose connection's digest another may share", async () => {
      const kept = await quote(
         "p",
         lookup,
         entries,
         new Map(),
         new Set(),
         new Set(["alpha"]),
      );
      // `unnamed` names no connection and no plan names one: left out too.
      expect(Object.keys(kept).sort()).toEqual(["held", "own", "unplanned"]);
   });

   it("keeps no entry whose builtAddress is not its key, and keeps one with none or its own", async () => {
      const kept = await quote(
         "p",
         lookup,
         {
            // The pre-edit table, filed under the source's new address.
            moved: {
               tableName: "t_old",
               connectionName: "zeta",
               builtAddress: "before",
            },
            legacy: { tableName: "t_legacy", connectionName: "zeta" },
            own: {
               tableName: "t_own",
               connectionName: "zeta",
               builtAddress: "own",
            },
         },
         new Map([
            ["moved", new Set(["zeta"])],
            ["legacy", new Set(["zeta"])],
            ["own", new Set(["zeta"])],
         ]),
         new Set(),
         NO_PEERS,
      );
      expect(Object.keys(kept).sort()).toEqual(["legacy", "own"]);
   });
});
