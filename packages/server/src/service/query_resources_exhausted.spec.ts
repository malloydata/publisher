import { describe, expect, it } from "bun:test";
import {
   internalErrorToHttpError,
   QueryResourcesExhaustedError,
} from "../errors";
import { mapRunError } from "./query_execution";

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

// DuckDB's text when a package sandbox had to spill: Malloy's `sandboxed`
// policy forces temp_file_encryption, and the sandbox cannot load the crypto
// module that writes the encrypted temp file.
const SPILL_REFUSED =
   "Invalid Configuration Error:  DuckDB currently has a read-only crypto module loaded. " +
   "Please ensure httpfs is loaded using `LOAD httpfs`, or for DuckDB database files consider " +
   "READONLY mode. To write an encrypted database or parquet file that is NOT securely " +
   "encrypted, one can use SET force_mbedtls_unsafe = 'true'.";

describe("a query the database engine could not fit in memory", () => {
   it("is a 503 QUERY_RESOURCES_EXHAUSTED when a sandbox could not spill, not the caller's 400", () => {
      const err = mapped(new Error(SPILL_REFUSED));
      expect(err).toBeInstanceOf(QueryResourcesExhaustedError);
      expect((err as QueryResourcesExhaustedError).spillRefused).toBe(true);
      const answer = internalErrorToHttpError(err as Error, { log: false });
      expect(answer.status).toBe(503);
      expect(answer.json.reason).toBe("QUERY_RESOURCES_EXHAUSTED");
      expect(answer.json.message).toContain("could not spill to disk");
      expect(answer.json.message).not.toContain("force_mbedtls_unsafe");
   });

   it("is a 503 on DuckDB's own out-of-memory error", () => {
      const err = mapped(
         new Error(
            "Out of Memory Error: failed to allocate data of size 64.0 MiB (1.9 GiB/2.0 GiB used)",
         ),
      );
      expect(err).toBeInstanceOf(QueryResourcesExhaustedError);
      expect((err as QueryResourcesExhaustedError).spillRefused).toBe(false);
      const answer = internalErrorToHttpError(err as Error, { log: false });
      expect(answer.status).toBe(503);
      expect(answer.json.reason).toBe("QUERY_RESOURCES_EXHAUSTED");
   });

   it("leaves any other failure as the generic 400", () => {
      const answer = internalErrorToHttpError(
         mapped(new Error("Binder Error: column x not found")) as Error,
         { log: false },
      );
      expect(answer.status).toBe(400);
   });
});
