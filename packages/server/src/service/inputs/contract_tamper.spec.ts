// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A stored contract is checked before anything it carries is used
// (docs/inputs.md, §2 and §8): its decoder refuses a contract whose parts do
// not agree, and the load answers only the read the compile asks for, so a
// path, SQL, connection, kind or expression the contract alone names never
// reaches SQL or a connection.
import { MalloyConfig } from "@malloydata/malloy";
import * as fs from "fs";
import * as path from "path";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { packageFromFolder } from "../../test_helpers/package_from_folder";
import type { Package } from "../package/package";
import {
   usePackageLoadPool,
   writeTempPackage,
} from "../../test_helpers/temp_package";
import { setInputCheckModeForTests } from "./binding_check";
import {
   ContractUnreadableError,
   decodeContract,
   skippedInputsText,
   type InputContract,
   type PackageLoadInputs,
   type VersionContract,
} from "./contract";
import { ContractLocationUnreadableError } from "../../errors";
import { readContractLocation } from "./contract_location";
import { ContractSchemas } from "./contract_schemas";

usePackageLoadPool();

const temp = writeTempPackage(
   {
      "data/orders.csv": "id,region\n1,x\n",
      "orders.malloy": `source: orders is duckdb.table('data/orders.csv')
source: via_sql is duckdb.sql("""SELECT 1 AS id""")
`,
   },
   { name: "shop" },
);
const loaded: Package[] = [];
let contract: VersionContract;

async function load(inputs?: PackageLoadInputs): Promise<Package> {
   const pkg = await packageFromFolder({
      environmentName: "env",
      packageName: "shop",
      packagePath: temp.dir,
      connections: new MalloyConfig({ connections: {} }),
      versionId: "1.0.0",
      contract: inputs?.contract,
      ...(inputs?.check === "later" && { isUnchecked: true }),
   });
   loaded.push(pkg);
   return pkg;
}

beforeAll(async () => {
   contract = (await load()).getInputContract()!;
});

afterAll(async () => {
   for (const p of loaded) await p.releaseConnections();
   temp.cleanup();
});

/** `contract` with the input of `kind` changed by `change`. */
function tampered(
   kind: "table" | "sql",
   change: (input: InputContract & { schema: Record<string, unknown> }) => void,
): VersionContract {
   const copy = structuredClone(contract);
   change(
      copy.inputs.find((i) => i.kind === kind)! as InputContract & {
         schema: Record<string, unknown>;
      },
   );
   return copy;
}

describe("a stored contract's decoder", () => {
   it("reads the contract a load captured", () => {
      expect(decodeContract(structuredClone(contract))).toEqual(contract);
   });

   const cases: [string, VersionContract | (() => VersionContract)][] = [
      [
         "an .sql() schema whose SQL is not its input's",
         () => tampered("sql", (i) => (i.schema.selectStr = "SELECT 666")),
      ],
      [
         "an .sql() input whose SQL is not its schema's",
         () => tampered("sql", (i) => (i.selectStr = "SELECT 666")),
      ],
      [
         "a schema on another connection",
         () => tampered("table", (i) => (i.schema.connection = "other")),
      ],
      [
         "a schema of another kind",
         () => tampered("table", (i) => (i.schema.type = "sql_select")),
      ],
      [
         "a table schema for another path",
         () => tampered("table", (i) => (i.schema.tablePath = "other_table")),
      ],
      [
         "a raw handle",
         () =>
            tampered("table", (i) => {
               i.handle = "orders\nDROP TABLE x";
               i.schema.tablePath = i.handle;
            }),
      ],
      [
         "a field carrying an expression",
         () =>
            tampered("table", (i) =>
               (i.schema.fields as Record<string, unknown>[]).push({
                  name: "x",
                  type: "number",
                  e: { node: "genericSQLExpr", kids: { args: [] }, src: ["1"] },
               }),
            ),
      ],
   ];
   for (const [label, make] of cases) {
      it(`refuses ${label}`, () => {
         const value = typeof make === "function" ? make() : make;
         expect(() => decodeContract(value)).toThrow(ContractUnreadableError);
      });
   }
});

// A contract that decodes in part or not at all is answered, never refused
// (docs/inputs.md, §2): what the load's warning says of it is the server's
// own words, never the file's.
describe("an unusable contract's warning", () => {
   const MARKER = "MARKER_7f3a_from_the_file";
   const cases: [string, () => unknown][] = [
      [
         "formatVersion",
         () => ({ ...structuredClone(contract), formatVersion: MARKER }),
      ],
      [
         "an input's kind",
         () =>
            tampered("table", (i) => {
               (i as unknown as Record<string, unknown>).kind = MARKER;
            }),
      ],
      [
         "an input's origin",
         () =>
            tampered("table", (i) => {
               (i as unknown as Record<string, unknown>).origin = MARKER;
            }),
      ],
      [
         "an unknown schema key",
         () =>
            tampered("table", (i) => {
               i.schema[MARKER] = 1;
            }),
      ],
      [
         "an unknown field key",
         () =>
            tampered("table", (i) => {
               (i.schema.fields as Record<string, unknown>[])[0][MARKER] = 1;
            }),
      ],
   ];
   for (const [label, make] of cases) {
      it(`does not quote ${label} back from the file`, async () => {
         const file = path.join(
            temp.dir,
            `bad-${label.replace(/\W+/g, "_")}.json`,
         );
         fs.writeFileSync(file, JSON.stringify({ schema: make() }));
         // Refused (no formatVersion), or read with the input left out:
         // each case's own outcome first, then what it says.
         const read = await readContractLocation(file).catch(
            (e: unknown) => e as Error,
         );
         let said: string;
         if (label === "formatVersion") {
            expect(read).toBeInstanceOf(ContractLocationUnreadableError);
            said = (read as Error).message;
         } else {
            expect(read).not.toBeInstanceOf(Error);
            const decoded = read as Exclude<typeof read, Error>;
            if (decoded.contract === undefined) {
               throw new Error(`read as no contract: ${decoded.undecodable}`);
            }
            // Only the tampered input is left out; the rest are kept.
            expect(decoded.skipped).toHaveLength(1);
            expect(decoded.contract.inputs).toHaveLength(
               contract.inputs.length - 1,
            );
            said = skippedInputsText(decoded.skipped);
         }
         expect(said.length).toBeGreaterThan(0);
         expect(said).not.toContain(MARKER);
      });
   }
});

describe("a load answering from a stored contract", () => {
   it("answers an .sql() read only for the SQL the compile asks for", () => {
      const schemas = new ContractSchemas(
         tampered("sql", (i) => (i.schema.selectStr = "SELECT 666")),
      );
      const sql = contract.inputs.find((i) => i.kind === "sql")!;
      expect(
         schemas.answerSql("duckdb", "duckdb", sql.selectStr!),
      ).toHaveProperty("refused");
   });

   it("answers a table read only on its own connection and dialect", () => {
      const table = contract.inputs.find((i) => i.kind === "table")!;
      const wrongConnection = new ContractSchemas(
         tampered("table", (i) => (i.schema.connection = "other")),
      );
      expect(
         wrongConnection.answerTable("duckdb", "duckdb", table.handle),
      ).toHaveProperty("refused");
      expect(
         new ContractSchemas(contract).answerTable(
            "duckdb",
            "postgres",
            table.handle,
         ),
      ).toHaveProperty("refused");
   });

   it("never answers a field that carries an expression", () => {
      const table = contract.inputs.find((i) => i.kind === "table")!;
      const schemas = new ContractSchemas(
         tampered("table", (i) =>
            (i.schema.fields as Record<string, unknown>[]).push({
               name: "x",
               type: "number",
               e: { node: "numberLiteral", literal: "1" },
            }),
         ),
      );
      expect(
         schemas.answerTable("duckdb", "duckdb", table.handle),
      ).toHaveProperty("refused");
   });

   it("refuses a load whose contract names another connection for a table", async () => {
      setInputCheckModeForTests("enforce");
      try {
         await expect(
            load({
               contract: tampered(
                  "table",
                  (i) => (i.schema.connection = "other"),
               ),
            }),
         ).rejects.toThrow(ContractUnreadableError);
      } finally {
         setInputCheckModeForTests(undefined);
      }
   });

   it("never runs SQL the contract alone names: the compile asks for its own", async () => {
      const pkg = await load({
         contract: tampered("sql", (i) => {
            i.selectStr = "SELECT 666 AS id";
            i.schema.selectStr = i.selectStr;
         }),
      });
      const def = pkg.getModel("orders.malloy")!.getModelDef()!;
      expect(
         (def.contents.via_sql as unknown as { selectStr: string }).selectStr,
      ).toBe("SELECT 1 AS id");
   });
});

// An extract's reader compiles to its own copy's address. The extract
// binder, not the contract, says which address that is.
describe("an extract's reader, answered from a stored contract", () => {
   const ADDRESS = {
      orders: "dest.extracts.orders__x0123456789abcdef",
      customers: "dest.extracts.customers__xfedcba9876543210",
   };
   const on = {
      name: "wh",
      extractAddresses: new Map(Object.entries(ADDRESS)),
   };
   /** A contract holding a table at each `handle`, as read for `asked`. */
   const holding = (...tables: { asked: string; handle: string }[]) =>
      new ContractSchemas({
         ...contract,
         inputs: tables.map(({ asked, handle }) => ({
            connectionName: "wh",
            kind: "table",
            handle,
            schema: {
               type: "table",
               name: `wh:${asked}`,
               tablePath: handle,
               connection: "wh",
               dialect: "duckdb",
               fields: [],
            },
         })),
      } as unknown as VersionContract);

   it("is answered at its own extract's address, however it spells the target", () => {
      for (const asked of ["orders", "main.orders", "wh.Orders"]) {
         expect(
            holding({ asked, handle: ADDRESS.orders }).heldTable(on, asked),
         ).toEqual({ handle: ADDRESS.orders, extractTarget: true });
      }
   });

   it("is never answered at another extract's address", () => {
      const schemas = holding({ asked: "orders", handle: ADDRESS.customers });
      expect(schemas.heldTable(on, "orders")).toBeUndefined();
   });

   it("is answered at its own address when the contract also holds another's for it", () => {
      const schemas = holding(
         { asked: "orders", handle: ADDRESS.customers },
         { asked: "orders", handle: ADDRESS.orders },
      );
      expect(schemas.heldTable(on, "orders")).toMatchObject({
         handle: ADDRESS.orders,
      });
   });

   it("is never answered with the ordinary table of the target's name", () => {
      const schemas = holding({ asked: "orders", handle: "orders" });
      expect(schemas.heldTable(on, "orders")).toBeUndefined();
   });

   it("leaves a table that is no extract's target to its own path", () => {
      const schemas = holding(
         { asked: "lines", handle: "lines" },
         { asked: "refunds", handle: ADDRESS.customers },
      );
      expect(schemas.heldTable(on, "lines")).toEqual({ handle: "lines" });
      expect(schemas.heldTable(on, "refunds")).toBeUndefined();
   });
});

describe("a stored schema carrying anything but columns", () => {
   const injection = {
      node: "genericSQLExpr",
      kids: { args: [] },
      src: ["1=1) OR (1=1"],
   };
   const cases: [string, (s: Record<string, unknown>) => void][] = [
      [
         "a filterList",
         (s) =>
            (s.filterList = [
               { node: "filterCondition", code: "x", e: injection },
            ]),
      ],
      [
         "an expression inside an array of records' members",
         (s) =>
            (s.fields as unknown[]).push({
               name: "recs",
               type: "array",
               join: "many",
               elementTypeDef: { type: "record_element" },
               fields: [{ name: "a", type: "number", e: injection }],
            }),
      ],
      [
         "a joined field",
         (s) =>
            (s.fields as unknown[]).push({
               name: "j",
               type: "sql_select",
               join: "one",
               selectStr: "SELECT 1",
               connection: "duckdb",
               dialect: "duckdb",
               fields: [],
               onExpression: injection,
            }),
      ],
      ["an unknown top-level key", (s) => (s.queryTimezone = "UTC")],
   ];
   for (const [label, change] of cases) {
      const bad = () => tampered("table", (i) => change(i.schema));
      it(`is refused by the decoder: ${label}`, () => {
         expect(() => decodeContract(bad())).toThrow(ContractUnreadableError);
      });

      it(`is never answered, under observe or enforce: ${label}`, async () => {
         const table = contract.inputs.find((i) => i.kind === "table")!;
         expect(
            new ContractSchemas(bad()).answerTable(
               "duckdb",
               "duckdb",
               table.handle,
            ),
         ).toHaveProperty("refused");
         // Refused whether or not drift refuses (D44).
         for (const mode of ["observe", "enforce"] as const) {
            setInputCheckModeForTests(mode);
            try {
               await expect(load({ contract: bad() })).rejects.toThrow(
                  ContractUnreadableError,
               );
            } finally {
               setInputCheckModeForTests(undefined);
            }
         }
      });
   }
});
