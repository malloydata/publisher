// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The binding check's fresh reads are its own (docs/inputs.md, §4): a load
// of a version with a stored contract, after its warehouse changed, never
// moves a stored table's address, which main moves only on a reload or a
// publish. The reads go through one environment connection, shared by every
// load, as a server's are.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   afterAll,
   afterEach,
   beforeAll,
   beforeEach,
   describe,
   expect,
   it,
} from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { FixedConnectionMap, MalloyConfig } from "@malloydata/malloy";
import {
   usePackageLoadPool,
   writePackageFiles,
} from "../../test_helpers/temp_package";
import { packageFromFolder } from "../package/load_package";
import type { Package } from "../package/package";
import { InputChecker } from "./checker";
import type { PackageLoadInputs, VersionContract } from "./contract";
import { describeOutputTypes } from "../extracts/describe_extract";
import { InputObservations } from "./observations";
import type { Reading } from "./read_inputs";

usePackageLoadPool();

const MODEL = `##! experimental.persistence
#(materialize)
source: summary is lake.table('t') -> {
  group_by: k
  aggregate: n is count()
}
`;

let dir: string;
let lake: DuckDBConnection;
const loaded: Package[] = [];

async function load(
   inputs?: PackageLoadInputs,
   packageDir: string = dir,
): Promise<Package> {
   const pkg = await packageFromFolder({
      environmentName: "env",
      packageName: "shop",
      packagePath: packageDir,
      connections: environmentConfig(),
      versionId: "1.0.0",
      ...(inputs ? { inputs } : {}),
   });
   loaded.push(pkg);
   return pkg;
}

/** The environment's connections: `lake`, one object every load shares. */
function environmentConfig(): MalloyConfig {
   const config = new MalloyConfig({ connections: {} });
   const connections = new FixedConnectionMap(
      new Map([["lake", lake]]),
      "lake",
   );
   config.wrapConnections(() => connections);
   return config;
}

/** The build plan's stored sources: what an address is derived from. */
function addresses(pkg: Package): string {
   const sources = pkg.getBuildPlan()?.sources ?? {};
   // A concrete stored source, or the comparison would hold vacuously.
   expect(Object.values(sources).map((s) => s.name)).toEqual(["summary"]);
   return JSON.stringify(sources);
}

beforeAll(async () => {
   dir = fs.mkdtempSync(path.join(os.tmpdir(), "check-moves-no-address-"));
   writePackageFiles(
      dir,
      { "m.malloy": MODEL },
      { manifest: { name: "shop" } },
   );
   lake = new DuckDBConnection("lake", path.join(dir, "lake.duckdb"));
   await lake.runSQL("CREATE TABLE t AS SELECT 1::INTEGER AS k");
   await lake.runSQL("CREATE TABLE u AS SELECT 1::INTEGER AS k");
});

afterAll(async () => {
   for (const p of loaded) await p.releaseConnections();
   await lake.close();
   fs.rmSync(dir, { recursive: true, force: true });
});

describe("the binding check's reads", () => {
   it("never move a stored table's address on a later load", async () => {
      const first = await load();
      const contract = first.getInputContract()!;
      await lake.runSQL("ALTER TABLE t ALTER k TYPE BIGINT");
      // A load with the stored contract runs the check (a fresh read)...
      const second = await load({ contract });
      expect(
         second.getInputFindings().map((f) => [f.code, f.detail?.tableColumns]),
      ).toEqual([["load-type-field-widened", ["k"]]]);
      expect(addresses(second)).toEqual(addresses(first));
      // ...and the next one still plans from the reading it had.
      const third = await load({ contract });
      expect(addresses(third)).toEqual(addresses(first));
   });

   it("a capture that no plan reads leaves the table's last reading unset", async () => {
      // A version with no stored source captures its contract, reading u's
      // native types for this job only...
      const plain = path.join(dir, "plain");
      writePackageFiles(
         plain,
         { "m.malloy": "source: s is lake.table('u')\n" },
         { manifest: { name: "shop" } },
      );
      const captured = await load(undefined, plain);
      expect(captured.getInputContract()?.inputs[0]?.columns).toMatchObject([
         { name: "k", nativeType: "INTEGER" },
      ]);
      await lake.runSQL("ALTER TABLE u ALTER k TYPE BIGINT");
      // ...so a later plan over u reads its catalog, not that capture.
      const stored = path.join(dir, "stored");
      writePackageFiles(
         stored,
         {
            "m.malloy": `##! experimental.persistence
#(materialize)
source: s2 is lake.table('u') -> { group_by: k }
`,
         },
         { manifest: { name: "shop" } },
      );
      const planned = await load(undefined, stored);
      const source = Object.values(planned.getBuildPlan()?.sources ?? {})[0];
      expect(source?.upstreamSchemas).toMatchObject([
         { table: "u", columns: [{ name: "k", nativeType: "BIGINT" }] },
      ]);
   });
});

describe("the checker", () => {
   const place = { value: "one", lasting: true };
   let own: DuckDBConnection;
   let before: DuckDBConnection;
   const opened: DuckDBConnection[] = [];
   let shop: string;
   let checker: InputChecker;

   beforeEach(async () => {
      before = lake;
      shop = fs.mkdtempSync(path.join(dir, "checked-"));
      writePackageFiles(
         shop,
         { "m.malloy": MODEL },
         { manifest: { name: "shop" } },
      );
      own = lake = new DuckDBConnection("lake", `${shop}.duckdb`);
      opened.push(own);
      await own.runSQL("CREATE TABLE t AS SELECT 1::INTEGER AS k");
      checker = new InputChecker({
         observations: await InputObservations.open({
            listInputObservations: async () => [],
            putInputObservations: async () => {},
         }),
         facts: () => ({
            identity: place,
            dialect: "duckdb",
            editedAt: new Date(0),
            measured: true,
            needsCompute: false,
            describesSql: true,
         }),
         open: async () => own,
         describe: describeOutputTypes,
         broken: () => [],
         columns: () => [],
         intervalMs: () => 900_000,
         clock: { now: () => new Date(), after: () => () => {} },
      });
   });
   afterEach(() => void (lake = before));
   afterAll(async () => {
      for (const one of opened) await one.close();
   });

   /** Versions that an older release published: one with a contract, one with none. */
   const VERSIONS: [string, (c: VersionContract) => PackageLoadInputs][] = [
      [
         "a contract of 0.30.0",
         (contract) => ({
            contract: { ...contract, capturedBy: { publisher: "0.30.0" } },
            check: "later",
         }),
      ],
      [
         "no contract",
         () => ({ capture: false, contractAbsent: "no_location" }),
      ],
   ];
   const READINGS: Reading[] = [
      { columns: [{ name: "k", nativeType: "VARCHAR" }] },
      { columns: [{ name: "k", type: "string" }] },
   ];

   for (const [has, inputsOf] of VERSIONS) {
      it(`changes how the input of a version with ${has} stands, and neither its plan nor its addresses`, async () => {
         const contract = (await load(undefined, shop)).getInputContract()!;
         const inputs = inputsOf(contract);
         const planned = addresses(await load(inputs, shop));
         const [held] = contract.inputs;
         const input = {
            name: {
               connectionName: "lake",
               kind: "table" as const,
               asked: held.handle,
            },
            contract: held,
            capturedBy: inputs.contract?.capturedBy,
         };
         const state = async () =>
            (await checker.beforeQuery("e", [input], new Date(0), new Set()))[0]
               .verdict.state;
         expect(await state()).toBe("bound");

         await own.runSQL("ALTER TABLE t ALTER k TYPE VARCHAR");
         await checker.check("e", [input], new Date());
         expect(await state()).toBe("broken");
         expect(addresses(await load(inputs, shop))).toBe(planned);

         for (const reading of READINGS) {
            await checker.recordReadings("e", [
               {
                  input: input.name,
                  reading,
                  startedAt: new Date(),
                  identity: place,
               },
            ]);
            expect(await state()).toBe("broken");
            expect(addresses(await load(inputs, shop))).toBe(planned);
         }
      });
   }
});
