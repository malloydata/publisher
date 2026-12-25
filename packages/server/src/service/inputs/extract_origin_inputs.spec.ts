// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Every table an extract's query reads is an input of the version, with every
// column the query needs (docs/inputs.md, §2: "the columns builds read from
// their origin"). The load compiles an extract's readers against its target,
// not its origin, so nothing else in the version need read the origin: a
// column missing here is one whose type can change with nothing said.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, afterEach, beforeAll, expect, it, spyOn } from "bun:test";
import { mkdirSync } from "fs";
import { join } from "path";
import type { components } from "../../api";
import {
   usePackageLoadPool,
   writeTempPackage,
} from "../../test_helpers/temp_package";
import { buildEnvironmentMalloyConfig } from "../connections/connection";
import { DUCKLAKE } from "../connections/types/ducklake";
import { recordManagedScope } from "../connections/types/ducklake_catalog";
import * as lockdown from "../duckdb/duckdb_lockdown";
import { snapshotsChangingTables } from "../materialization";
import { Package } from "../package/package";
import type { VersionContract } from "./contract";

usePackageLoadPool();

const DATA = {
   "data/orders.csv":
      "id,account_id,amount,tax,status,placed,unread\n1,7,2.5,0.5,open,2026-01-01,z\n",
   "data/accounts.csv":
      "account_id,region,tier,active,unread\n7,west,gold,true,z\n",
};
const ORDERS = `source: accounts is duckdb.table('data/accounts.csv') extend {
   primary_key: account_id
   where: active
}
source: raw_orders is duckdb.table('data/orders.csv') extend {
   join_one: accounts with account_id
   dimension: gross is amount + tax
}
`;

/** The columns each form of the query below needs. */
const NEEDED = {
   // Output, a computed output's operands, the join key, and a filter's
   // column that is in no output.
   "data/orders.csv": ["account_id", "amount", "id", "status", "tax"],
   // Output through the join, its key, its own filter, and a filter's column.
   "data/accounts.csv": ["account_id", "active", "region", "tier"],
};
const QUERY = `-> {
      where: status = 'open', accounts.tier = 'gold'
      select: id, gross, region is accounts.region
   }`;

/** One package for each way to declare the same extract. */
const FORMS: Record<
   string,
   { text: string; index?: string; needed: Record<string, string[]> }
> = {
   "a named query": {
      text: `${ORDERS}
#(extract) into="lake.orders_x"
query: orders_extract is raw_orders ${QUERY}
`,
      needed: NEEDED,
   },
   "a named query its target's source reads": {
      text: `${ORDERS}
#(extract) into="lake.orders_x"
query: orders_extract is raw_orders ${QUERY}
source: orders_x is orders_extract extend { measure: n is count() }
`,
      needed: NEEDED,
   },
   "a source written as a query": {
      text: `${ORDERS}
#(extract) into="lake.orders_x"
source: orders_x is raw_orders ${QUERY} extend { measure: n is count() }
`,
      needed: NEEDED,
   },
   "a source written as a query over a table in place": {
      text: `#(extract) into="lake.orders_x"
source: orders_x is duckdb.table('data/orders.csv') -> {
   where: status = 'open'
   select: id, gross is amount + tax
}
`,
      needed: { "data/orders.csv": ["amount", "id", "status", "tax"] },
   },
   "a source written as a query, over sources the package does not export": {
      text: `${ORDERS}
#(extract) into="lake.orders_x"
source: orders_x is raw_orders ${QUERY} extend { measure: n is count() }
`,
      index: 'import "m.malloy"\nexport { orders_x }\n',
      needed: NEEDED,
   },
   "a view": {
      text: `source: raw_orders is duckdb.table('data/orders.csv') extend {
   #(extract) into="lake.orders_x"
   view: open_orders is {
      where: status = 'open'
      select: id, gross is amount + tax
   }
}
`,
      needed: { "data/orders.csv": ["amount", "id", "status", "tax"] },
   },
   "a second stage": {
      text: `#(extract) into="lake.orders_x"
source: orders_x is duckdb.table('data/orders.csv') -> {
   where: status = 'open'
   group_by: account_id
   aggregate: gross is sum(amount + tax)
} -> { select: gross }
`,
      needed: {
         "data/orders.csv": ["account_id", "amount", "status", "tax"],
      },
   },
   "every column of the table": {
      text: `#(extract) into="lake.orders_x"
source: orders_x is duckdb.table('data/orders.csv') -> { select: * }
`,
      needed: {
         "data/orders.csv": [
            "account_id",
            "amount",
            "id",
            "placed",
            "status",
            "tax",
            "unread",
         ],
      },
   },
};

const lakeConnection = {
   name: "lake",
   type: "ducklake",
   managed: true,
   ducklakeConnection: {
      catalog: {
         postgresConnection: { host: "h", databaseName: "d", userName: "u" },
      },
      storage: { bucketUrl: "unused/" },
   },
} as components["schemas"]["Connection"];

const catalog = writeTempPackage({ "unused.malloy": "" }, { name: "catalog" });
const catalogFile = join(catalog.dir, "catalog.ducklake");
const data = join(catalog.dir, "lake-data");
(
   lakeConnection.ducklakeConnection!.storage as { bucketUrl: string }
).bucketUrl = `${data}/`;
const destinationConnection = {
   ...lakeConnection,
   ducklakeConnection: {
      ...lakeConnection.ducklakeConnection,
      destinationSchema: "extracts",
   },
} as components["schemas"]["Connection"];

const cleanups: (() => unknown)[] = [];
let attachSpy: { mockRestore(): void };

async function attach(
   session: DuckDBConnection,
   alias: string,
   mode: { readOnly: boolean } = { readOnly: false },
) {
   await session.runSQL("INSTALL ducklake");
   await session.runSQL("LOAD ducklake");
   const readOnly = mode.readOnly ? ", READ_ONLY" : "";
   await session.runSQL(
      `ATTACH 'ducklake:${catalogFile}' AS "${alias}" (DATA_PATH '${data}/'${readOnly})`,
   );
   lockdown.allowForLockdown(session, data);
   recordManagedScope(session, alias, [`${data}/main/`]);
   return true;
}

/** `text` loaded as a version. */
async function load(
   text: string,
   {
      index,
      data,
      inputs,
   }: {
      index?: string;
      data?: Record<string, string>;
      inputs?: NonNullable<Parameters<typeof Package.create>[5]>["inputs"];
   } = {},
): Promise<Package> {
   const temp = writeTempPackage(
      {
         ...DATA,
         ...data,
         "m.malloy": text,
         ...(index !== undefined ? { "index.malloy": index } : {}),
      },
      { name: "shop" },
   );
   cleanups.push(() => temp.cleanup());
   const destinations = [destinationConnection];
   const env = buildEnvironmentMalloyConfig([lakeConnection], temp.dir, false, {
      destinations,
   });
   cleanups.unshift(() => env.releaseConnections());
   const destinationEnv = buildEnvironmentMalloyConfig(
      destinations,
      join(temp.dir, "destinations"),
      false,
      { origin: "storage-destination", environmentName: "env" },
   );
   cleanups.unshift(() => destinationEnv.releaseConnections());
   const pkg = await Package.create(
      "env",
      "shop",
      temp.dir,
      env.malloyConfig,
      false,
      {
         versionId: "1.0.0",
         ...(inputs ? { inputs } : {}),
         extracts: {
            environmentName: "env",
            destinations: () => destinations,
            connections: () => [lakeConnection],
            destinationConfig: () => destinationEnv.malloyConfig,
            snapshotsChangingTables,
         },
      },
   );
   cleanups.unshift(() => pkg.releaseConnections());
   return pkg;
}

/** The contract the first load of `text` as a version captures. */
async function contractOf(
   text: string,
   index?: string,
): Promise<VersionContract> {
   const pkg = await load(text, index === undefined ? {} : { index });
   const contract = pkg.getInputContract();
   expect(contract).toBeDefined();
   return contract!;
}

/** The columns the contract holds of each origin table. */
const originColumns = (contract: VersionContract) =>
   Object.fromEntries(
      contract.inputs
         .filter((i) => i.connectionName === "duckdb")
         // Malloy quotes a file's path in the table path it compiles.
         .map((i) => [
            i.handle.replace(/^'(.*)'$/, "$1"),
            i.columns.map((c) => c.name).sort(),
         ]),
   );

beforeAll(async () => {
   mkdirSync(data, { recursive: true });
   attachSpy = spyOn(DUCKLAKE.destination!, "attach").mockImplementation(
      (session, alias, _connection, mode) =>
         attach(session as DuckDBConnection, alias, mode),
   );
   const seed = new DuckDBConnection("seed", join(catalog.dir, "seed.duckdb"));
   try {
      await attach(seed, "lake");
      await seed.runSQL("CREATE SCHEMA IF NOT EXISTS lake.extracts");
      await seed.runSQL("DETACH lake");
   } finally {
      await seed.close();
   }
});

afterEach(async () => {
   for (const cleanup of cleanups.splice(0)) await cleanup();
});

afterAll(() => {
   attachSpy.mockRestore();
   catalog.cleanup();
});

for (const [form, { text, index, needed }] of Object.entries(FORMS)) {
   it(`holds what an extract declared as ${form} reads of its origin`, async () => {
      const held = originColumns(await contractOf(text, index));
      for (const [table, columns] of Object.entries(needed)) {
         // More may be held (a source read whole), never less.
         expect({ table, columns: held[table] }).toEqual({
            table,
            columns: expect.arrayContaining(columns),
         });
      }
   });
}

it("holds the whole output of an `.sql()` origin", async () => {
   const contract = await contractOf(`#(extract) into="lake.orders_x"
source: orders_x is duckdb.sql("""SELECT id, amount, status FROM 'data/orders.csv'""") -> {
   where: status = 'open'
   select: id
}
`);
   const sql = contract.inputs.find((i) => i.kind === "sql");
   expect(sql?.columns.map((c) => c.name)).toEqual(["id", "amount", "status"]);
});

/** An extract over a table no source of the package reads. */
const IN_PLACE =
   FORMS["a source written as a query over a table in place"].text;

it("refuses a table only an extract's query reads, once a column it filters on changes type", async () => {
   const contract = await contractOf(IN_PLACE);
   const pkg = await load(IN_PLACE, {
      inputs: { contract },
      data: {
         "data/orders.csv":
            "id,account_id,amount,tax,status,placed,unread\n1,7,2.5,0.5,3,2026-01-01,z\n",
      },
   });
   expect(
      pkg.getInputFindings().map((f) => ({
         code: f.code,
         source: f.location?.sourceName,
         names: JSON.stringify(f).includes("status"),
      })),
   ).toEqual([
      {
         code: "load-type-field-mismatch",
         source: "orders_x",
         names: true,
      },
   ]);
});

it("loads against a contract that lacks an extract's tables, and says nothing of them", async () => {
   const contract = await contractOf(IN_PLACE);
   const older = {
      ...contract,
      inputs: contract.inputs.filter((i) => i.connectionName !== "duckdb"),
   };
   expect(older.inputs.length).toBeLessThan(contract.inputs.length);
   const fromContract: boolean[] = [];
   const pkg = await load(IN_PLACE, {
      inputs: { contract: older, onCompiled: (is) => fromContract.push(is) },
   });
   expect(fromContract).toEqual([true]);
   expect(pkg.getInputContract()).toEqual(older);
   expect(pkg.getInputFindings()).toEqual([]);
});
