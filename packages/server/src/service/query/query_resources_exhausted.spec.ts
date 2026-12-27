import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   internalErrorToHttpError,
   QueryResourcesExhaustedError,
} from "../../errors";
import {
   localLockedDuckDBOptions,
   sandboxedDuckDBOptions,
   supportsSandboxedPolicy,
} from "../duckdb/duckdb_lockdown";
import { mapRunError } from "./query_execution";
// Installs every DuckDB patch, in the server's order, the spill marking last.
import "../connections/connection";

const CTX = {
   packageName: "p",
   modelPath: "m.malloy",
   failurePrefix: "Query execution failed",
   passThrough: [],
   logFailure: () => {},
};

function mapped(err: unknown): unknown {
   try {
      mapRunError(err, CTX);
   } catch (thrown) {
      return thrown;
   }
   throw new Error("mapRunError returned");
}

async function failureOf(work: () => Promise<unknown>): Promise<unknown> {
   try {
      await work();
   } catch (err) {
      return err;
   }
   throw new Error("expected the statement to fail");
}

/** Groups more than a 60MB limit holds, so DuckDB must spill. */
const SPILLING_SQL =
   "SELECT s, count(*) AS n FROM (SELECT md5(i::VARCHAR) AS s FROM range(3000000) r(i)) GROUP BY s ORDER BY n DESC, s LIMIT 1";

/** One list over more than a 60MB limit holds: a list aggregate cannot spill. */
const UNSPILLABLE_SQL =
   "SELECT length(list(md5(i::VARCHAR))) AS n FROM range(3000000) r(i)";

let dir: string;
const connections: DuckDBConnection[] = [];

function connection(
   options: Record<string, unknown> & { name: string },
): DuckDBConnection {
   const c = new DuckDBConnection({
      databasePath: ":memory:",
      ...options,
   } as ConstructorParameters<typeof DuckDBConnection>[0] & object);
   connections.push(c);
   return c;
}

beforeAll(() => {
   dir = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "query-resources-")),
   );
});

afterAll(async () => {
   for (const c of connections) await c.close().catch(() => {});
   fs.rmSync(dir, { recursive: true, force: true });
});

describe("a query the database engine could not fit in memory", () => {
   // A package sandbox encrypts its temp files and cannot load the crypto
   // module that writes them, so DuckDB refuses the spill.
   const sandbox = () =>
      connection({
         name: "duckdb",
         ...sandboxedDuckDBOptions(dir),
         memoryLimit: "60MB",
         threads: 1,
      });

   // Only Malloy's `sandboxed` policy (POSIX) encrypts temp files; on Windows the sandbox is confined by options, so the spill succeeds.
   it.skipIf(!supportsSandboxedPolicy()).each([
      ["runSQL", (c: DuckDBConnection) => c.runSQL(SPILLING_SQL)],
      [
         "runSQLStream",
         async (c: DuckDBConnection) => {
            for await (const _ of c.runSQLStream(SPILLING_SQL)) {
               // drain
            }
         },
      ],
   ])(
      "is a 503 QUERY_RESOURCES_EXHAUSTED when a sandbox could not spill (%s)",
      async (_label, run) => {
         const raw = await failureOf(() => run(sandbox()));
         expect((raw as Error).message).toContain("read-only crypto module");
         const err = mapped(raw);
         expect(err).toBeInstanceOf(QueryResourcesExhaustedError);
         expect((err as QueryResourcesExhaustedError).exhaustion).toBe(
            "spill_refused",
         );
         const answer = internalErrorToHttpError(err as Error, { log: false });
         expect(answer.status).toBe(503);
         expect(answer.json.reason).toBe("QUERY_RESOURCES_EXHAUSTED");
         expect(answer.json.cause).toBe("spill_refused");
         expect(answer.json.message).toContain("could not spill to disk");
         expect(answer.json.message).not.toContain("force_mbedtls_unsafe");
      },
      60_000,
   );

   it("leaves the same refusal from an encrypted write, on a connection that does not encrypt its temp files, as the 400", async () => {
      // An environment connection whose setupSQL attaches an encrypted
      // database: DuckDB's words are the spill's, but nothing ran out of memory.
      // It runs confined, extensions frozen, so httpfs cannot load.
      const c = connection({
         name: "env",
         ...localLockedDuckDBOptions(dir),
         setupSQL: `ATTACH '${path.join(dir, "enc.db")}' AS enc (ENCRYPTION_KEY 'k')`,
      });
      const raw = await failureOf(() => c.runSQL("SELECT 1"));
      expect((raw as Error).message).toContain("read-only crypto module");
      const answer = internalErrorToHttpError(mapped(raw) as Error, {
         log: false,
      });
      expect(answer.status).toBe(400);
   });

   it.each([
      ["runSQL", (c: DuckDBConnection) => c.runSQL(UNSPILLABLE_SQL)],
      [
         "runSQLStream",
         async (c: DuckDBConnection) => {
            for await (const _ of c.runSQLStream(UNSPILLABLE_SQL)) {
               // drain
            }
         },
      ],
   ])(
      "is a 503 QUERY_RESOURCES_EXHAUSTED with cause memory on DuckDB's own out-of-memory error (%s)",
      async (_label, run) => {
         // An environment connection, confined but free to spill to its own
         // temp directory: the query still needs more memory than the limit.
         const c = connection({
            name: "env",
            ...localLockedDuckDBOptions(dir),
            memoryLimit: "60MB",
            threads: 1,
         });
         const raw = await failureOf(() => run(c));
         expect((raw as Error).message).toStartWith("Out of Memory Error:");
         const err = mapped(raw);
         expect(err).toBeInstanceOf(QueryResourcesExhaustedError);
         expect((err as QueryResourcesExhaustedError).exhaustion).toBe(
            "memory",
         );
         const answer = internalErrorToHttpError(err as Error, { log: false });
         expect(answer.status).toBe(503);
         expect(answer.json.reason).toBe("QUERY_RESOURCES_EXHAUSTED");
         expect(answer.json.cause).toBe("memory");
         expect(answer.json.message).toContain("PUBLISHER_DUCKDB_MEMORY_LIMIT");
      },
      60_000,
   );

   it("leaves an error that only quotes the out-of-memory words as the 400", async () => {
      const raw = await failureOf(() =>
         connection({ name: "quote" }).runSQL(
            "SELECT CAST(v AS INTEGER) FROM (VALUES ('Out of Memory Error: x')) t(v)",
         ),
      );
      expect((raw as Error).message).toStartWith("Conversion Error:");
      const answer = internalErrorToHttpError(mapped(raw) as Error, {
         log: false,
      });
      expect(answer.status).toBe(400);
   });

   it("leaves any other failure as the generic 400", () => {
      const answer = internalErrorToHttpError(
         mapped(new Error("Binder Error: column x not found")) as Error,
         { log: false },
      );
      expect(answer.status).toBe(400);
   });
});
