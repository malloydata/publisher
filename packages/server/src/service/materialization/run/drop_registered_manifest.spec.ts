// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The drop guard on registered manifests (Reclaimer.dropRecordedTable, guard
 * 4), on both sites: a caller's drop refuses `TABLE_IN_USE` while a build
 * manifest a registered copy of any package in the environment binds when it
 * loads names the table, loaded or not, as its bytes read now; and when one
 * cannot be read, or changed between that read and the locks. An archived
 * version's manifest holds as its runs do: a connection's table, not a
 * destination's. The real Environment's listing, across a memory unload and
 * a restart, is tests/component/drop_registered_manifest.component.spec.ts.
 */

import type { Connection as MalloyConnection } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import { MaterializedTableDropRefusedError } from "../../../errors";
import type { Materialization } from "../../../storage/DatabaseInterface";
import type { ManifestEntry } from "../domain/types";
import type { RegisteredManifest } from "../host";
import { ManifestUnusableError } from "./manifest_loader";
import { Reclaimer } from "./reclaimer";
import { testFileURL } from "../../../test_helpers/test_file_url";
import { ownedTableComment } from "./table_ownership";

const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pa";
const CONN = "warehouse";
const DEST = "lake";
/** The connection site's table, and where the catalog says it is. */
const CONN_TABLE = "analytics.orders_t";
const LOC = `warehouse_db.${CONN_TABLE}`;
/** The destination site's table: an extract generation's. */
const DEST_TABLE = "orders__x0123456789abcdef__g3";

/** One site the guard is checked on. */
interface Site {
   label: string;
   table: string;
   /** A manifest entry naming `name` at this site. */
   entry(name: string): ManifestEntry;
   /** Whether an archived version's manifest holds the table here. */
   archivedHolds: boolean;
   /** Drop the table; resolves when the guards let it through. */
   drop(environment: object): Promise<unknown>;
}

const entryOf = (
   name: string,
   extra: Partial<ManifestEntry> = {},
): ManifestEntry =>
   ({
      sourceEntityId: "orders__x0123456789abcdef",
      sourceName: "orders",
      physicalTableName: name,
      connectionName: CONN,
      ...extra,
   }) as ManifestEntry;

function reclaimer(runs: Materialization[]): Reclaimer {
   return new Reclaimer({
      repository: () =>
         ({
            listMaterializations: async () => runs,
            listVersionsByEnvironment: async () => [],
            deleteIncrementalLedgerEntry: async () => undefined,
         }) as never,
      host: {} as never,
      lifecycle: {} as never,
      dropManifestEntries: async () => [],
   });
}

const SITES: Site[] = [
   {
      label: "a connection's table",
      table: CONN_TABLE,
      entry: (name) => entryOf(name),
      archivedHolds: true,
      drop: (environment) => {
         // The table is there and marked as the package's: past the guards
         // it is dropped.
         const connection = {
            name: CONN,
            dialectName: "postgres",
            runSQL: async (sql: string) => {
               if (/^DROP /.test(sql)) return { rows: [] };
               const [database, schema, name] = LOC.split(".");
               return {
                  rows: [
                     {
                        kind: "BASE TABLE",
                        comment: ownedTableComment(`${ENV}/${PKG}`, LOC),
                        location_database: database,
                        location_schema: schema,
                        location_name: name,
                     },
                  ],
               };
            },
         } as unknown as MalloyConnection;
         return reclaimer([]).dropConnectionTable({
            environment: environment as never,
            environmentName: ENV,
            environmentId: ENV_ID,
            packageName: PKG,
            connectionName: CONN,
            connection,
            physicalTableName: CONN_TABLE,
         });
      },
   },
   {
      label: "a destination's table",
      table: DEST_TABLE,
      entry: (name) => entryOf(name, { storageDestinationName: DEST }),
      archivedHolds: false,
      drop: (environment) =>
         // A failed run records it: past the guards, the drop reaches a
         // destination this harness does not configure ("could not be
         // dropped").
         reclaimer([
            {
               id: "1",
               environmentId: ENV_ID,
               packageName: PKG,
               version: null,
               status: "FAILED",
               manifest: {
                  entries: {
                     e: entryOf(DEST_TABLE, { storageDestinationName: DEST }),
                  },
               },
               metadata: { mode: "orchestrated" },
               error: null,
               createdAt: new Date("2026-12-01T00:00:00Z"),
               completedAt: null,
            } as unknown as Materialization,
         ]).dropDestinationTable({
            environment: environment as never,
            environmentId: ENV_ID,
            packageName: PKG,
            destinationName: DEST,
            physicalTableName: DEST_TABLE,
         }),
   },
];

/** A fetched manifest holding `entries`, split as the loader splits it. */
function fetched(entries: ManifestEntry[]) {
   const tableNameManifest: Record<string, unknown> = {};
   const extractEntries: Record<string, ManifestEntry> = {};
   entries.forEach((e, i) => {
      if (
         e.storageDestinationName ||
         (e as { destination?: string }).destination
      ) {
         extractEntries[`x${i}`] = e;
      } else {
         tableNameManifest[`d${i}`] = {
            tableName: e.physicalTableName,
            connectionName: e.connectionName,
         };
      }
   });
   return { tableNameManifest, extractEntries };
}

/**
 * An environment with no loaded copy, whose registry lists `listed` (each
 * call takes the next list, the last repeating) and whose manifest store
 * answers `read`.
 */
function environment(
   listed: RegisteredManifest[] | RegisteredManifest[][],
   read: (location: string) => Promise<ReturnType<typeof fetched>>,
   reads: string[] = [],
) {
   const lists = Array.isArray(listed[0])
      ? (listed as RegisteredManifest[][])
      : [listed as RegisteredManifest[]];
   let call = 0;
   return {
      getEnvironmentName: () => ENV,
      getApiConnection: () => ({}),
      getLoadedPackages: () => [],
      getVersionService: () => null,
      registeredManifests: async () =>
         lists[Math.min(call++, lists.length - 1)],
      readRegisteredManifest: (location: string) => {
         reads.push(location);
         return read(location);
      },
   };
}

const manifest = (
   location: string,
   extra: Partial<RegisteredManifest> = {},
): RegisteredManifest => ({
   packageName: PKG,
   versionId: "1.0.0",
   manifestLocation: location,
   archived: false,
   loaded: false,
   ...extra,
});

async function refusal(
   p: Promise<unknown>,
): Promise<MaterializedTableDropRefusedError> {
   const err = await p.then(
      () => {
         throw new Error("expected a refusal");
      },
      (e: unknown) => e as Error,
   );
   expect(err).toBeInstanceOf(MaterializedTableDropRefusedError);
   expect((err as MaterializedTableDropRefusedError).reason as string).toBe(
      "TABLE_IN_USE",
   );
   return err as MaterializedTableDropRefusedError;
}

/** Resolves when the drop got past every guard. */
async function passes(site: Site, p: Promise<unknown>): Promise<void> {
   if (site.archivedHolds) {
      expect(await p).toBe("dropped");
      return;
   }
   const err = await p.then(
      () => undefined,
      (e: Error) => e,
   );
   expect(err?.message).toContain("could not be dropped");
}

for (const site of SITES) {
   describe(`dropping ${site.label}: registered manifests`, () => {
      const naming = async () => fetched([site.entry(site.table)]);
      const other = async () => fetched([site.entry("analytics.other_t")]);

      it("refuses while an unloaded registered version's manifest names it, naming the holder", async () => {
         const err = await refusal(
            site.drop(environment([manifest("gs://b/m1.json")], naming)),
         );
         expect(err.message).toContain(
            `version 1.0.0 of package '${PKG}' is registered on this server (not loaded) and its manifest names it. ${
               // Archiving releases only a destination's table: an archived
               // version's manifest still holds a connection's.
               site.archivedHolds
                  ? "Delete that version, or bind a manifest without it, first."
                  : "Archive or delete that version, or bind a manifest without it, first."
            }`,
         );
         expect(err.heldBy).toEqual({
            packageName: PKG,
            versionId: "1.0.0",
            loaded: false,
            via: "manifest",
         });
      });

      it("reports the holder as loaded when it was loaded between the reads and the locks", async () => {
         // Listed unloaded before the locks, loaded by the time they are held.
         const err = await refusal(
            site.drop(
               environment(
                  [
                     [manifest("gs://b/m1.json")],
                     [manifest("gs://b/m1.json", { loaded: true })],
                  ],
                  naming,
               ),
            ),
         );
         expect(err.message).toContain("is registered on this server (loaded)");
         expect(err.heldBy).toEqual({
            packageName: PKG,
            versionId: "1.0.0",
            loaded: true,
            via: "manifest",
         });
      });

      it("reports an unreadable manifest's holder as the listing under the locks has it", async () => {
         const err = await refusal(
            site.drop(
               environment(
                  [
                     [manifest("gs://b/m1.json", { loaded: true })],
                     [manifest("gs://b/m1.json")],
                  ],
                  async () => {
                     throw new Error("503 Service Unavailable");
                  },
               ),
            ),
         );
         expect(err.heldBy?.loaded).toBe(false);
      });

      it("lets the drop through when no registered manifest names it", async () => {
         await passes(
            site,
            site.drop(environment([manifest("gs://b/m1.json")], other)),
         );
      });

      it("refuses for another package's registered manifest", async () => {
         const err = await refusal(
            site.drop(
               environment(
                  [manifest("gs://b/pb.json", { packageName: "pb" })],
                  naming,
               ),
            ),
         );
         expect(err.heldBy).toMatchObject({ packageName: "pb" });
      });

      it("refuses for the unversioned slot's manifestLocation", async () => {
         const err = await refusal(
            site.drop(
               environment(
                  [
                     {
                        packageName: PKG,
                        manifestLocation: testFileURL("m.json"),
                        archived: false,
                        loaded: true,
                     },
                  ],
                  naming,
               ),
            ),
         );
         expect(err.message).toContain(
            `package '${PKG}' is registered on this server (loaded)`,
         );
         expect(err.heldBy).toEqual({
            packageName: PKG,
            loaded: true,
            via: "manifest",
         });
      });

      it(
         site.archivedHolds
            ? "refuses for an archived version's manifest, as its runs hold a connection's table"
            : "lets an archived version's manifest go, as its runs do not hold a destination's table",
         async () => {
            const p = site.drop(
               environment(
                  [manifest("gs://b/m1.json", { archived: true })],
                  naming,
               ),
            );
            if (site.archivedHolds) await refusal(p);
            else await passes(site, p);
         },
      );

      it("lets the drop through once the version is deleted (no longer registered)", async () => {
         await passes(site, site.drop(environment([], naming)));
      });

      for (const [label, read] of [
         [
            "answers a server error (5xx)",
            async () => {
               throw Object.assign(new Error("backend error"), { code: 503 });
            },
         ],
         [
            "times out",
            async () => {
               throw new Error(
                  "Timed out after 15000ms fetching manifest gs://b/m1.json",
               );
            },
         ],
      ] as const) {
         it(`refuses, failing closed, when a registered manifest ${label}`, async () => {
            const err = await refusal(
               site.drop(environment([manifest("gs://b/m1.json")], read)),
            );
            expect(err.message).toContain(
               `the manifest of version 1.0.0 of package '${PKG}' could not be read`,
            );
            expect(err.message).toContain("so it may name it. Retry.");
            expect(err.heldBy).toMatchObject({ versionId: "1.0.0" });
         });
      }

      for (const problem of ["not_found", "invalid"] as const) {
         it(`refuses, naming the fix rather than a retry, when a registered manifest is unusable (${problem})`, async () => {
            const err = await refusal(
               site.drop(
                  environment([manifest("gs://b/m1.json")], async () => {
                     throw new ManifestUnusableError(
                        problem,
                        "No build manifest at gs://b/m1.json",
                     );
                  }),
               ),
            );
            expect(err.message).toContain(
               `the manifest of version 1.0.0 of package '${PKG}' cannot be used`,
            );
            expect(err.message).toContain(
               site.archivedHolds
                  ? "Bind that version to a manifest that can be read, or delete it, first."
                  : "Bind that version to a manifest that can be read, or archive or delete it, first.",
            );
            expect(err.message).not.toContain("Retry");
         });
      }

      it("reads at most 8 manifests at a time", async () => {
         let inFlight = 0;
         let most = 0;
         const listed = Array.from({ length: 20 }, (_, i) =>
            manifest(`gs://b/m${i}.json`, { versionId: `1.0.${i}` }),
         );
         await passes(
            site,
            site.drop(
               environment(listed, async () => {
                  most = Math.max(most, ++inFlight);
                  await new Promise((resolve) => setTimeout(resolve, 2));
                  inFlight--;
                  return other();
               }),
            ),
         );
         expect(most).toBe(8);
      });

      it("refuses when a manifest_path changes between the read and the locks", async () => {
         const reads: string[] = [];
         const err = await refusal(
            site.drop(
               environment(
                  [
                     [manifest("gs://b/m1.json")],
                     // Rebound under the drop: m2 was never read.
                     [manifest("gs://b/m2.json")],
                  ],
                  other,
                  reads,
               ),
            ),
         );
         expect(reads).toEqual(["gs://b/m1.json"]);
         expect(err.message).toContain("changed while the drop was checked");
         expect(err.heldBy).toMatchObject({ versionId: "1.0.0" });
      });

      it("reads the current bytes, so a manifest rewritten in place counts as it is now", async () => {
         let bytes = other;
         const env = environment([manifest("gs://b/m1.json")], () => bytes());
         await passes(site, site.drop(env));
         bytes = naming;
         await refusal(site.drop(env));
      });

      it("reads each location once, however many versions bind it", async () => {
         const reads: string[] = [];
         await passes(
            site,
            site.drop(
               environment(
                  [
                     manifest("gs://b/m1.json"),
                     manifest("gs://b/m1.json", { versionId: "2.0.0" }),
                  ],
                  other,
                  reads,
               ),
            ),
         );
         expect(reads).toEqual(["gs://b/m1.json"]);
      });

      it("refuses every drop while the environment cannot list its registered manifests", async () => {
         const env = environment([], naming) as Partial<
            ReturnType<typeof environment>
         >;
         delete env.registeredManifests;
         const err = await refusal(site.drop(env));
         expect(err.message).toContain("cannot list the build manifests");
      });
   });
}

describe("dropping a destination's table: an incremental generation", () => {
   it("refuses while a registered manifest binds a generation that extends it, sharing its table", async () => {
      const site = SITES[1];
      const g4 = entryOf(DEST_TABLE, {
         storageDestinationName: DEST,
         // The next generation, which extends g3 in g3's own table.
         extract: {
            address: "orders__x0123456789abcdef",
            generation: 4,
            base: { generation: 3 },
         },
      } as Partial<ManifestEntry>);
      const err = await refusal(
         site.drop(
            environment([manifest("gs://b/m1.json")], async () =>
               fetched([g4]),
            ),
         ),
      );
      expect(err.heldBy).toMatchObject({ via: "manifest" });
   });
});
