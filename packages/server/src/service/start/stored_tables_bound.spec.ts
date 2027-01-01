// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A start binds each stored table that a build has made, or that the version's
 * manifest names.
 */

import { afterAll, beforeAll, expect, it, mock } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   contractServer,
   type ContractServer,
} from "../../test_helpers/contract_server";
import { ConnectionPoolExhaustedError } from "../../errors";
import type { ResourceRepository } from "../../storage/DatabaseInterface";
import { NO_CHECKS, modelsIn } from "../../test_helpers/held_checks";
import { VersionMaker } from "../compile/saves/version_maker";
import { PackageLoadPool } from "../package/load/package_load_pool";
import { Away } from "./away";
import { backgroundWorkInFlight } from "../core/background_work";
import { bindAtStart } from "./bind_at_start";
import { HeldVersions } from "./held_versions";
import { startVersions } from "./start_versions";

const ORDERS = `source: orders is warehouse.table('orders') extend {
   #(rollup) grain=["region"]
   measure: n is count()
}
#(materialize)
source: kept is orders -> { group_by: region; aggregate: n }
#(materialize)
query: asked is orders -> { group_by: customer_id; aggregate: n }`;

const directory = fs.mkdtempSync(path.join(os.tmpdir(), "start-bound-"));
let server: ContractServer;
let pool: PackageLoadPool;

beforeAll(async () => {
   pool = new PackageLoadPool(1);
   server = await contractServer();
   await server.publish({ "orders.malloy": ORDERS });
});
afterAll(async () => {
   await server.close();
   await pool.shutdown();
   fs.rmSync(directory, { recursive: true, force: true });
});

const started = async (changes: Partial<Environment> = {}) => {
   const { started } = await startVersions({
      environments: [{ ...server.environment.atStart(), ...changes }],
      inStore: undefined,
      directory,
      maker: new VersionMaker(pool),
      workers: 1,
      bind: bindAtStart,
      hold: NO_CHECKS.hold,
      progress: () => {},
   });
   const [version] = started;
   if (version?.state !== "loaded") throw new Error(version?.state);
   return version;
};
type Environment = ReturnType<ContractServer["environment"]["atStart"]>;
const startOne = async (changes?: Partial<Environment>) =>
   (await started(changes)).record.current;
const KEY = ["env-1", "pkg", "1.0.0"] as const;

let addresses: string[];
it("binds every stored table that the last build made", async () => {
   const { status, built } = await server.build();
   expect({ status, tables: built.length }).toEqual({
      status: "MANIFEST_FILE_READY",
      tables: 3,
   });
   addresses = built.map((table) => table.split(" ").at(-1)!).sort();
   const { compiled, binding } = await startOne();
   const planned = compiled!.version.storedTables!;
   if ("failed" in planned) throw new Error(planned.failed);
   expect(Object.keys(planned.tables)).toHaveLength(3);
   expect(Object.keys(binding.tables).sort()).toEqual(addresses);
   expect(binding.manifestDigest).toBeUndefined();

   // Its models are saved, and no stored table is one of the package's own DuckDB.
   const filesGone = await startOne({
      folderOf: () => Promise.reject(new Error("It cannot be fetched.")),
   });
   expect(Object.keys(filesGone.binding.tables).sort()).toEqual(addresses);
}, 60_000);

it("binds what the version's manifest names, and while it cannot be read, what it named before", async () => {
   const repo = server.store as ResourceRepository;
   const [run] = await repo.listMaterializations("env-1", "pkg");
   const [one] = addresses;
   const manifest = path.join(directory, "manifest.json");
   fs.writeFileSync(
      manifest,
      JSON.stringify({ entries: { [one!]: run!.manifest!.entries![one!] } }),
   );
   await repo.setVersionManifestPath(...KEY, manifest);
   const { binding } = await startOne();
   expect(Object.keys(binding.tables)).toEqual([one!]);
   expect(binding.manifestDigest).toMatch(/^[0-9a-f]{64}$/);

   // Its location does not answer.
   const { manifestTables } = server.environment.atStart();
   const noAnswer = {
      manifestTables: (row) => manifestTables(row, AbortSignal.abort()),
   } satisfies Partial<Environment>;
   const away = await startOne(noAnswer);
   expect(Object.keys(away.binding.tables)).toEqual([one!]);
   expect(away.binding.manifestDigest).toBe(binding.manifestDigest);

   // It answers that nothing is there, which its host has to put right.
   fs.rmSync(manifest);
   const empty = await startOne();
   expect(empty.binding.tables).toEqual({});
   expect(empty.binding.bound!.status.manifestBindingStatus).toBe(
      "bind_failed",
   );

   // Another one, which no bind has read: not the tables of the last.
   await repo.setVersionManifestPath(...KEY, `${manifest}.other`);
   const unread = await startOne(noAnswer);
   expect(unread.binding.tables).toEqual({});
   expect(unread.binding.bound!.status.manifestBindingStatus).toBe(
      "bind_failed",
   );
}, 60_000);

const NAME = { environmentName: "e1", packageName: "pkg", versionId: "1.0.0" };
type Version = Awaited<ReturnType<typeof started>>;
const boundOf = ({ record }: Version) =>
   Object.keys(record.current.binding.tables).sort();
const entriesOfRun = async () => {
   const [run] = await (
      server.store as ResourceRepository
   ).listMaterializations("env-1", "pkg");
   return run!.manifest!.entries!;
};
const heldWith = (version: Version, changes: () => Partial<Environment>) => {
   const binds: number[] = [];
   const held = new HeldVersions({
      models: modelsIn(directory),
      inStore: async () => undefined,
      checks: () => NO_CHECKS,
      pool,
      directory,
      maker: new VersionMaker(pool),
      bind: (...given) => {
         binds.push(Date.now());
         return bindAtStart(...given);
      },
      environment: () => ({ ...server.environment.atStart(), ...changes() }),
   });
   held.hold(version);
   return { held, binds };
};
const until = async (done: () => boolean) => {
   for (let i = 0; i < 400 && !done(); i++) await Bun.sleep(10);
   expect(done()).toBe(true);
};

it("binds again, by the timer or a reload, once the manifest can be read", async () => {
   const [one] = addresses;
   const entries = await entriesOfRun();
   const manifest = path.join(directory, "manifest.json");
   const name = (...some: string[]) =>
      fs.writeFileSync(
         manifest,
         JSON.stringify({
            entries: Object.fromEntries(some.map((a) => [a, entries[a]])),
         }),
      );
   const repo = server.store as ResourceRepository;
   await repo.setVersionManifestPath(...KEY, manifest);
   const { manifestTables } = server.environment.atStart();
   const away: Partial<Environment> = {
      manifestTables: (row) => manifestTables(row, AbortSignal.abort()),
   };
   for (const by of ["timer", "reload"]) {
      // From the row of the last bind, which names one.
      name(one!);
      await started();
      const version = await started(away);
      let changes = away;
      const { held } = heldWith(version, () => changes);
      const { loadedAt } = held.get(NAME)!;
      name(...addresses);
      await held.tryNow(NAME);
      expect({ by, bound: boundOf(version) }).toEqual({ by, bound: [one!] });

      changes = {};
      if (by === "reload") await held.tryNow(NAME);
      else {
         const stop = held.bindEvery(10);
         await until(() => boundOf(version).length > 1);
         stop();
      }
      expect({ by, bound: boundOf(version) }).toEqual({ by, bound: addresses });
      expect(held.get(NAME)!.loadedAt).toEqual(loadedAt);
   }
}, 60_000);

it("binds again soon after a bind over an edited connection failed, though it waited long before", async () => {
   const [gone] = addresses;
   const { away, back } = await tableMoves();
   await away(gone!);
   const version = await started();
   let changes: Partial<Environment> = {};
   const { held, binds } = heldWith(version, () => changes);
   const longBefore = held.bindEvery(1);
   await until(() => binds.length >= 5);
   longBefore();

   await back(gone!);
   let failures = 0;
   changes = {
      versions: () => {
         failures++;
         return Promise.reject(new Error("no store"));
      },
   };
   // A round never ends here: only the short waits do.
   const stop = held.bindEvery(3_600_000, 5);
   try {
      held.connectionsChanged("e1", new Set(["warehouse"]));
      await until(() => failures > 3);
      changes = {};
      await until(() => boundOf(version).includes(gone!));
   } finally {
      stop();
   }
   expect(boundOf(version)).toEqual(addresses);
}, 60_000);

/** `away` renames the table of an address, and `back` gives it its name again. */
async function tableMoves() {
   const entries = await entriesOfRun();
   const partsOf = (address: string) =>
      entries[address]!.physicalTableName.replaceAll('"', "").split(".");
   const quoted = (parts: string[]) => parts.map((p) => `"${p}"`).join(".");
   const move = (parts: string[], to: string) =>
      server.warehouse.runSQL(`ALTER TABLE ${quoted(parts)} RENAME TO "${to}"`);
   return {
      away: (address: string) => move(partsOf(address), `${address}_away`),
      back: (address: string) => {
         const parts = partsOf(address);
         const name = parts.pop()!;
         return move([...parts, `${address}_away`], name);
      },
   };
}

it("reads again only the table that it could not read, less often while it stays away", async () => {
   const [gone, other] = addresses;
   const { away, back } = await tableMoves();
   await away(gone!);
   const version = await started();
   const { held, binds } = heldWith(version, () => ({}));
   const without = addresses.filter((address) => address !== gone);
   expect(boundOf(version)).toEqual(without);

   // One that is bound stays, whatever becomes of its table: it is not read.
   await away(other!);
   const stop = held.bindEvery(20);
   await Bun.sleep(700);
   stop();
   expect(boundOf(version)).toEqual(without);
   // After 1, 3, 7, 15 and 31 rounds, not after each.
   expect(binds.length).toBeGreaterThanOrEqual(2);
   expect(binds.length).toBeLessThanOrEqual(6);

   await back(gone!);
   await held.tryNow(NAME);
   expect(boundOf(version)).toEqual(addresses);
   await back(other!);
}, 60_000);

it("reads a table again that a query could not read, though the last bind read it", async () => {
   const [gone, other] = addresses;
   const { away, back } = await tableMoves();
   await away(gone!);
   const version = await started();
   expect(version.lacks).toBeDefined();
   const { held } = heldWith(version, () => ({}));
   await away(other!);
   held.served(held.versionOf("e1", "pkg", "1.0.0")!).incompatibleFound!([
      other!,
   ]);
   const without = addresses.filter((each) => each !== gone && each !== other);
   await until(() => boundOf(version).length === without.length);
   expect(boundOf(version)).toEqual(without);
   await back(other!);
   await back(gone!);
}, 60_000);

it("binds once more for all the edits of connections that are made while it binds", async () => {
   const version = await started();
   const reading = Promise.withResolvers<void>();
   const goOn = Promise.withResolvers<void>();
   const { manifestTables } = server.environment.atStart();
   let changes: Partial<Environment> = {
      manifestTables: async (...of) => {
         reading.resolve();
         await goOn.promise;
         return manifestTables(...of);
      },
   };
   const { held, binds } = heldWith(version, () => changes);
   held.connectionsChanged("e1", new Set(["other"]));
   await reading.promise;
   // From the second edit on, `warehouse` leads to where nothing was built.
   changes = {
      manifestTables: async () => ({ from: "runs", tables: {}, extracts: {} }),
   };
   for (const name of ["other", "warehouse", "other", "another"]) {
      held.connectionsChanged("e1", new Set([name]));
   }
   expect(boundOf(version)).toEqual([]);
   goOn.resolve();
   await until(() => binds.length === 2);
   await held.rebind(NAME, { onlyIfMoved: true });
   await Bun.sleep(100);
   // The edits' two, and the one just asked for, which waits for them.
   expect(binds).toHaveLength(3);
   expect(boundOf(version)).toEqual([]);
}, 60_000);

it("plans and binds each version by its own scope, whichever is latest", async () => {
   const two = await contractServer();
   try {
      const scopeOf = { "1.0.0": "version", "2.0.0": "package" } as const;
      for (const [version, scope] of Object.entries(scopeOf)) {
         await two.publish({ "orders.malloy": ORDERS }, { version, scope });
      }
      // `build` is of 1.0.0, which is not latest at first.
      const { status } = await two.build();
      expect(status).toBe("MANIFEST_FILE_READY");
      for (const latest of ["2.0.0", "1.0.0"]) {
         await two.environment.getVersionService()!.setLatest("pkg", latest);
         const { started } = await startVersions({
            environments: [two.environment.atStart()],
            inStore: undefined,
            directory,
            maker: new VersionMaker(pool),
            workers: 1,
            bind: bindAtStart,
            hold: NO_CHECKS.hold,
            progress: () => {},
         });
         const seen = started.map((version) => {
            if (version.state !== "loaded") throw new Error(version.state);
            const { compiled, binding } = version.record.current;
            const planned = compiled!.version.storedTables!;
            if ("failed" in planned) throw new Error(planned.failed);
            return [
               planned.plan.versionScoped,
               Object.keys(binding.tables).length,
            ];
         });
         expect({ latest, seen: seen.sort() }).toEqual({
            latest,
            // Only the tables of 1.0.0, the one with the scope "version", are built.
            seen: [
               [false, 0],
               [true, 3],
            ],
         });
      }
   } finally {
      await two.close();
   }
}, 60_000);

const ASKS_COLLATION = "SELECT current_setting('default_collation') AS c";

it("learns at the bind how the connection compares strings, or at a later one", async () => {
   const said = (version: Version) => {
      const { questions, answers } = version.record.current.binding.strings!;
      return questions.map(({ key, connection }) => {
         const answer = answers.get(key);
         return [
            connection,
            answer?.of === "connection" && !answer.unread && answer.said,
         ];
      });
   };
   const all = [
      [
         "warehouse",
         {
            dialect: "duckdb",
            noDefaultCollation: true,
            noCollateDefinitions: true,
            realTables: new Map([["orders", expect.arrayContaining(["id"])]]),
         },
      ],
   ];
   const version = await started();
   expect(version.lacks).toBeUndefined();
   expect(said(version)).toEqual(all);

   const read = server.warehouse.runSQL;
   let refused = 0;
   server.warehouse.runSQL = function (sql, options) {
      if (sql !== ASKS_COLLATION) {
         return read.call(this, sql, options);
      }
      refused++;
      return Promise.reject(new Error("It cannot be read now."));
   };
   let later: Version;
   try {
      later = await started();
   } finally {
      server.warehouse.runSQL = read;
   }
   expect(refused).toBeGreaterThan(0);
   // The tables are bound all the same.
   expect(boundOf(later)).toEqual(addresses);
   expect(said(later)).toEqual([["warehouse", false]]);
   const { held } = heldWith(later, () => ({}));
   const bound = await held.tryNow(NAME);
   expect(bound).toMatchObject({ state: "loaded", lacks: undefined });
   expect(said(later)).toEqual(all);
}, 60_000);

it("goes on from what a bind read only for a while, for the same tables and the same login", async () => {
   const [gone] = addresses;
   const { away, back } = await tableMoves();
   await away(gone!);
   const read = server.warehouse.runSQL;
   let asked = 0;
   server.warehouse.runSQL = function (sql, options) {
      if (sql === ASKS_COLLATION) asked++;
      return read.call(this, sql, options);
   };
   try {
      const version = await started();
      expect(version.lacks).toBeDefined();
      let login = "one";
      const { held } = heldWith(version, () => ({ loginOf: () => login }));
      const askedAgain = async () => {
         asked = 0;
         await held.tryNow(NAME);
         return asked > 0;
      };
      expect(await askedAgain()).toBe(true);
      expect(await askedAgain()).toBe(false);
      login = "two";
      expect(await askedAgain()).toBe(true);
      expect(await askedAgain()).toBe(false);
      const { lacks } = held.get(NAME) as Version;
      lacks!.since -= 11 * 60_000;
      expect(await askedAgain()).toBe(true);
      expect(await askedAgain()).toBe(false);
   } finally {
      server.warehouse.runSQL = read;
      await back(gone!);
   }
}, 60_000);

it("waits once for a connection that does not say how it compares strings, with all that ask it", async () => {
   const away = new Away(1_000);
   const signals: AbortSignal[] = [];
   const hang = (signal: AbortSignal) => {
      signals.push(signal);
      return new Promise<string>((resolve) =>
         signal.addEventListener("abort", () => resolve("ended")),
      );
   };
   const name = JSON.stringify(["e1", "warehouse"]);
   const first = away.strings(name, hang);
   await Bun.sleep(10);
   expect(await Promise.all([first, away.strings(name, hang)])).toEqual([
      "ended",
      "ended",
   ]);
   // One wait: the second has no time of its own.
   expect(signals[1]).toBe(signals[0]!);
   const asked = mock(async () => "said");
   expect(await away.strings(name, asked)).toBeUndefined();
   expect(asked).not.toHaveBeenCalled();
   // One after the other they have no more time than at once.
   const third = `["e1","third"]`;
   for (const _ of [1, 2]) await away.strings(third, () => Bun.sleep(300));
   const began = performance.now();
   expect(await away.strings(third, hang)).toBe("ended");
   expect(performance.now() - began).toBeLessThan(800);
   // Its tables are read all the same, and so is another connection.
   expect(away.has(name)).toBe(false);
   expect(await away.strings(`["e1","other"]`, asked)).toBe("said");
});

it("binds no more versions again at once than a start does", async () => {
   const many = 50;
   let [reading, mostRead, binding, mostBound, done] = [0, 0, 0, 0, 0];
   const { row, record } = await started();
   const rows = Array.from({ length: many }, (_, i) => ({
      ...row,
      versionId: `1.0.${i}`,
   }));
   const held = new HeldVersions({
      models: modelsIn(directory),
      inStore: async () => undefined,
      checks: () => NO_CHECKS,
      pool,
      directory,
      maker: new VersionMaker(pool),
      bind: async () => {
         mostBound = Math.max(mostBound, ++binding);
         await Bun.sleep(2);
         binding--;
         done++;
         return { saves: [] };
      },
      environment: () => ({
         ...server.environment.atStart(),
         versions: async () => rows,
         manifestTables: async () => {
            mostRead = Math.max(mostRead, ++reading);
            await Bun.sleep(2);
            reading--;
            return undefined;
         },
      }),
   });
   for (const each of rows) {
      held.hold({
         environmentName: "e1",
         row: each,
         state: "loaded",
         record,
         unread: [],
         isNamed: false,
         saves: [],
         missing: [],
         lacks: {
            manifest: true,
            connections: new Map(),
            columns: new Map(),
            strings: { questions: [], answers: new Map() },
            models: true,
            tables: null,
            since: Date.now(),
            read: 0,
         },
      });
   }
   const stop = held.bindEvery(5);
   await until(() => done >= many);
   await Bun.sleep(30);
   stop();
   expect({ done, mostRead, mostBound }).toEqual({
      done: many,
      mostRead: 32,
      mostBound: 8,
   });
}, 60_000);

it("binds nothing of an environment that is gone, nor once it is stopped", async () => {
   const version = await started({
      manifestTables: () => Promise.reject(new Error("no answer")),
   });
   expect(version.lacks).toBeDefined();
   let there = true;
   let binds = 0;
   const held = new HeldVersions({
      models: modelsIn(directory),
      inStore: async () => undefined,
      checks: () => NO_CHECKS,
      pool,
      directory,
      maker: new VersionMaker(pool),
      bind: async (...given) => {
         binds++;
         return bindAtStart(...given);
      },
      environment: () => (there ? server.environment.atStart() : undefined),
   });
   held.hold(version);
   held.bindEvery(5)();
   await Bun.sleep(50);
   expect(binds).toBe(0);

   there = false;
   const stop = held.bindEvery(5);
   await until(() => held.get(NAME) === undefined);
   stop();
   expect(binds).toBe(0);
});

it("keeps what a later bind has landed, in the record and in the row", async () => {
   const version = await started({ manifestTables: async () => null });
   const { record, row } = version;
   const [one, two] = addresses;
   const entries = await entriesOfRun();
   const environment = server.environment.atStart();
   const kept: string[] = [];
   const bindTo = (address: string, atKeep: () => Promise<void>) => {
      const { physicalTableName: tableName } = entries[address]!;
      return bindAtStart(
         {
            environment: {
               ...environment,
               keepBound: async () => {
                  await atKeep();
                  kept.push(address);
                  return true;
               },
            },
            row,
            away: new Away(),
            write: async () => ({ isWhole: true, reports: new Map() }),
            manifest: {
               from: "manifest",
               location: row.manifestPath!,
               digest: address,
               tables: { [address]: { tableName } },
               extracts: {},
            },
         },
         record,
      );
   };
   let later: ReturnType<typeof bindTo> | undefined;
   // The later one begins while the older one writes its row.
   await bindTo(one!, async () => {
      later = bindTo(two!, async () => {});
      await Bun.sleep(100);
   });
   await later;
   expect(kept).toEqual([one!, two!]);
   expect(record.current.binding.manifestDigest).toBe(two!);

   // The later one ends before the older one, which then writes nothing.
   kept.length = 0;
   const slow = environment.digestShared;
   const older = bindAtStart(
      {
         environment: {
            ...environment,
            digestShared: async () => {
               await bindTo(two!, async () => {});
               return slow();
            },
            keepBound: async () => {
               kept.push(one!);
               return true;
            },
         },
         row,
         away: new Away(),
         write: async () => ({ isWhole: true, reports: new Map() }),
         manifest: null,
      },
      record,
   );
   expect(await older).toBeUndefined();
   expect(kept).toEqual([two!]);
   expect(record.current.binding.manifestDigest).toBe(two!);
}, 60_000);

it("keeps what a host binds while a round has read an older manifest", async () => {
   const repo = server.store as ResourceRepository;
   const manifest = path.join(directory, "manifest.json");
   await repo.setVersionManifestPath(...KEY, manifest);
   const all = await entriesOfRun();
   const write = (some: string[]) =>
      fs.writeFileSync(
         manifest,
         JSON.stringify({
            entries: Object.fromEntries(some.map((a) => [a, all[a]])),
         }),
      );
   write([addresses[0]!]);
   const real = server.environment.atStart();
   const version = await started({ manifestTables: async () => "away" });
   const { held } = heldWith(version, () => ({
      manifestTables: async (row, signal) => {
         const older = await real.manifestTables(row, signal);
         write(addresses);
         await bindAtStart(
            {
               environment: real,
               row,
               manifest: await real.manifestTables(row, signal),
               away: new Away(),
               write: async () => ({ isWhole: true, reports: new Map() }),
            },
            version.record,
         );
         return older;
      },
   }));
   await held.tryNow(NAME);
   expect(boundOf(version)).toEqual(addresses);
}, 60_000);

it("gives at a later try what a start gives then", async () => {
   const repo = server.store as ResourceRepository;
   const [one] = addresses;
   const manifest = path.join(directory, "manifest.json");
   const { manifestTables } = server.environment.atStart();
   const away: Partial<Environment> = {
      manifestTables: (row) => manifestTables(row, AbortSignal.abort()),
   };
   const write = async () =>
      fs.writeFileSync(
         manifest,
         JSON.stringify({ entries: { [one!]: (await entriesOfRun())[one!] } }),
      );
   const cases: [
      string,
      () => Promise<unknown>,
      Partial<Environment>,
      number,
   ][] = [
      ["its location does not answer", async () => {}, away, 1],
      ["it is empty", async () => fs.rmSync(manifest), {}, 0],
      [
         "its host names another, which is away",
         () => repo.setVersionManifestPath(...KEY, `${manifest}.new`),
         away,
         0,
      ],
   ];
   for (const [what, happens, changes, tables] of cases) {
      await repo.setVersionManifestPath(...KEY, manifest);
      await write();
      await started();
      const version = await started(away);
      expect(boundOf(version)).toEqual([one!]);
      const { held } = heldWith(version, () => changes);
      await happens();
      await held.tryNow(NAME);
      const found: unknown = [version, await started(changes)].map((each) => {
         const { tables, bound } = each.record.current.binding;
         return [
            Object.keys(tables).length,
            bound!.status.manifestBindingStatus,
         ];
      });
      const expected = [tables, tables > 0 ? "bound" : "bind_failed"];
      expect({ what, found }).toEqual({ what, found: [expected, expected] });
   }
   await repo.setVersionManifestPath(...KEY, manifest);
   await write();
}, 60_000);

it("binds the others of a round when one environment or connection does not answer", async () => {
   const repo = server.store as ResourceRepository;
   const manifest = path.join(directory, "manifest.json");
   fs.writeFileSync(
      manifest,
      JSON.stringify({ entries: await entriesOfRun() }),
   );
   const real = server.environment.atStart().malloyConfig();
   let opens = 0;
   let why = new Error("no warehouse");
   const noWarehouse = {
      ...real,
      connections: {
         lookupConnection: async () => {
            opens++;
            throw why;
         },
      },
   } as unknown as typeof real;
   await repo.setVersionManifestPath(...KEY, manifest);
   const connectionAway: Partial<Environment> = {
      malloyConfig: () => noWarehouse,
   };
   const version = await started(connectionAway);
   expect(boundOf(version)).toEqual([]);
   expect(version.lacks).toBeDefined();

   const broken = await started({ manifestTables: async () => null });
   const held = new HeldVersions({
      models: modelsIn(directory),
      inStore: async () => undefined,
      checks: () => NO_CHECKS,
      pool,
      directory,
      maker: new VersionMaker(pool),
      bind: bindAtStart,
      environment: (name) => ({
         ...server.environment.atStart(),
         ...(name === "e2" && {
            versions: () => Promise.reject(new Error("no store")),
         }),
      }),
   });
   held.hold({ ...broken, environmentName: "e2" });
   held.hold(version);
   const stop = held.bindEvery(10);
   await until(() => boundOf(version).length > 0);
   stop();
   expect(boundOf(version)).toEqual(addresses);
   expect(held.get(NAME)!.state).toBe("loaded");
   expect(held.get({ ...NAME, environmentName: "e2" })).toBeDefined();

   // A connection that did not answer is not asked again in the same round.
   const { row, record } = version;
   const tables = Object.fromEntries(
      Object.entries(await entriesOfRun()).map(([address, e]) => [
         address,
         { tableName: e.physicalTableName },
      ]),
   );
   const bindThree = async () => {
      opens = 0;
      const away = new Away();
      for (let i = 0; i < 3; i++) {
         await bindAtStart(
            {
               environment: {
                  ...server.environment.atStart(),
                  ...connectionAway,
               },
               row,
               manifest: {
                  from: "manifest",
                  location: manifest,
                  digest: null,
                  tables,
                  extracts: {},
               },
               away,
               write: async () => ({ isWhole: true, reports: new Map() }),
            },
            record,
         );
      }
      return away.size;
   };
   expect(await bindThree()).toBe(1);
   expect(opens).toBeGreaterThan(0);
   const asked = opens;
   expect(asked).toBeLessThanOrEqual(2);

   // This server had no session free: the next version asks for one again.
   why = new ConnectionPoolExhaustedError("no session");
   expect(await bindThree()).toBe(0);
   expect(opens).toBeGreaterThanOrEqual(3);
}, 60_000);

it("counts each bind that no request waits for as work of the server, until it ends", async () => {
   const { manifestTables } = server.environment.atStart();
   for (const by of ["timer", "edit", "query"]) {
      const version = await started({ manifestTables: async () => "away" });
      const reading = Promise.withResolvers<void>();
      const goOn = Promise.withResolvers<void>();
      const { held } = heldWith(version, () => ({
         manifestTables: async (...of) => {
            reading.resolve();
            await goOn.promise;
            return manifestTables(...of);
         },
      }));
      const before = backgroundWorkInFlight();
      const stop = by === "timer" ? held.bindEvery(5) : () => {};
      if (by === "edit") held.connectionsChanged("e1", new Set(["other"]));
      if (by === "query") {
         const shown = held.versionOf("e1", "pkg", "1.0.0")!;
         held.served(shown).incompatibleFound!([addresses[0]!]);
      }
      await reading.promise;
      expect({ by, isCounted: backgroundWorkInFlight() > before }).toEqual({
         by,
         isCounted: true,
      });
      stop();
      goOn.resolve();
      await until(() => backgroundWorkInFlight() === before);
   }
}, 60_000);
