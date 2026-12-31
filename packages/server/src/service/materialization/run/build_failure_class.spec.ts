// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { MalloyError } from "@malloydata/malloy";
import { markDuckDBSpillRefusal } from "../../duckdb/duckdb_spill";
import { describe, expect, it } from "bun:test";
import * as os from "os";
import * as path from "path";
import { pathToFileURL } from "url";
import {
   BadRequestError,
   ChainedShapeNotCarriedError,
   ChainedUpstreamMissingError,
   ConnectionAuthError,
   ConnectionFailedError,
   ConnectionPoolExhaustedError,
   ContainerNotFoundError,
   MaterializationEligibilityError,
   UnsupportedCatalogFormatError,
} from "../../../errors";
import {
   classifyBuildError,
   classifySourceFailure,
   failedUpstreamsOf,
   type FailedUpstream,
   BuildRunFailedError,
   brokerRefusalFields,
   classifyRunFailure,
   combineRetryable,
   strictMissReason,
} from "./build_failure_class";

function strictMiss(sourceID: string): Error {
   return Object.assign(
      new Error(`Persisted source '${sourceID}' not found in manifest`),
      { code: "runtime-manifest-strict-miss" },
   );
}

describe("classifyBuildError", () => {
   it.each([
      ["a SQL syntax error", 'Parser Error: syntax error at or near "FORM"'],
      ["a Malloy compile defect", "Model failed to compile: bad field"],
      ["a missing grant", "Permission denied while writing to dataset x"],
   ])("reads %s as deterministic", (_label, message) => {
      expect(classifyBuildError(new Error(message))).toBe(false);
   });

   it.each([
      ["a refused connection", "connect ECONNREFUSED 10.0.0.1:5432"],
      ["a reset socket", "socket hang up"],
      ["a timeout", "Query timed out after 600s"],
      ["a deadline", "Deadline exceeded while reading results"],
      [
         "a rate limit",
         "Exceeded rate limits: too many table update operations",
      ],
      ["a cancellation", "Build cancelled"],
      // A worker's builds share its memory, so one that ran out beside
      // others can fit alone; the consumer's retry cap bounds the rest.
      [
         "the chained build's DuckDB memory bound",
         "Failed to materialize chained source 'pairs' into storage destination 'lake': Out of Memory Error: could not allocate block of size 256.0 KiB (732.4 MiB/732.4 MiB used)",
      ],
      [
         "a check short of the SQL parser's memory",
         "Failed to materialize 's': The server could not check a SQL statement: its SQL parser had no memory left for it. Retry shortly; if it keeps failing, the statement is too large to check.",
      ],
      [
         "a partitioned write that cannot pin a block",
         "Out of Memory Error: failed to pin block of size 256.0 KiB",
      ],
   ])("reads %s as transient", (_label, message) => {
      expect(classifyBuildError(new Error(message))).toBe(true);
   });

   it("reads a type the catalog's format does not hold as deterministic", () => {
      expect(
         classifyBuildError(new UnsupportedCatalogFormatError("format 1.0")),
      ).toBe(false);
   });

   it("reads DuckDB's read-only crypto refusal as transient only when its connection marked it a spill", () => {
      const refusal = () =>
         new Error(
            "Invalid Configuration Error:  DuckDB currently has a read-only crypto module loaded. " +
               "Please ensure httpfs is loaded using `LOAD httpfs`, or for DuckDB database files consider READONLY mode.",
         );
      // Unmarked, it may be an encrypted write a setupSQL makes, which fails every attempt.
      expect(classifyBuildError(refusal())).toBeUndefined();
      const spill = refusal();
      markDuckDBSpillRefusal(spill);
      expect(classifyBuildError(spill)).toBe(true);
   });

   it("prefers a deterministic signature over a transient word the message echoes", () => {
      // A compile error quoting SQL that mentions a `timeout` column.
      expect(
         classifyBuildError(
            new Error('Parser Error: syntax error at or near "timed out"'),
         ),
      ).toBe(false);
   });

   it("reads the drivers' own connection and credential fields, through the cause chain", () => {
      // A Postgres SQLSTATE: class 28 is a rejected credential, class 08 a
      // connection that never reached the database.
      const wrapped = (code: string) =>
         new Error("build failed", {
            cause: Object.assign(new Error("driver"), { code }),
         });
      expect(classifyBuildError(wrapped("28P01"))).toBe(false);
      expect(classifyBuildError(wrapped("08006"))).toBe(true);
      expect(classifyBuildError(wrapped("ECONNRESET"))).toBe(true);
   });

   it("does not read an identifier that contains a transient word as transient", () => {
      expect(
         classifyBuildError(
            new Error(
               "Conversion Error: Could not convert string 'abc' to INT32 in timeout_ms",
            ),
         ),
      ).toBeUndefined();
   });

   it.each([
      [
         "a DuckDB binder error",
         'Binder Error: Referenced column "x" not found in FROM clause!',
      ],
      [
         "a BigQuery name-resolution error",
         "Unrecognized name: order_tot at [3:5]",
      ],
      [
         "a detached catalog",
         'Catalog Error: Table with name "lake.main.t" does not exist because schema "lake.main" does not exist.',
      ],
   ])(
      "leaves %s unclassified: a reclaimed upstream reads the same as a defect",
      (_label, message) => {
         expect(classifyBuildError(new Error(message))).toBeUndefined();
      },
   );

   it("reads the server's own error types before any message", () => {
      expect(
         classifyBuildError(
            new MaterializationEligibilityError({ message: "has a given" }),
         ),
      ).toBe(false);
      expect(classifyBuildError(new ChainedShapeNotCarriedError("x"))).toBe(
         false,
      );
      expect(classifyBuildError(new BadRequestError("no destination"))).toBe(
         false,
      );
      expect(classifyBuildError(new MalloyError("bad", []))).toBe(false);
      // A table's container its warehouse does not hold (F-03): the build's
      // own check, before any statement, is deterministic, unlike the
      // warehouse's "Not found: Dataset" it replaces.
      expect(
         classifyBuildError(
            new ContainerNotFoundError(
               `Source 'by_station' cannot be built: its name= places its table in dataset "no_such_dataset"`,
            ),
         ),
      ).toBe(false);
      expect(classifyBuildError(new ConnectionAuthError("bad creds"))).toBe(
         false,
      );
      // The database was unreachable or every session busy: the query never ran.
      expect(classifyBuildError(new ConnectionFailedError("down"))).toBe(true);
      expect(classifyBuildError(new ConnectionPoolExhaustedError("busy"))).toBe(
         true,
      );
   });

   it("reads a system error code, on the error or its cause", () => {
      const direct = Object.assign(new Error("read failed"), {
         code: "ECONNRESET",
      });
      expect(classifyBuildError(direct)).toBe(true);
      const wrapped = new Error("query failed", {
         cause: Object.assign(new Error("x"), { code: "ETIMEDOUT" }),
      });
      expect(classifyBuildError(wrapped)).toBe(true);
      const aborted = Object.assign(new Error("stopped"), {
         name: "AbortError",
      });
      expect(classifyBuildError(aborted)).toBe(true);
      // An abort is retried even when its cause carries a code that would
      // otherwise read as a statement wrong in itself.
      const abortedOverSyntax = Object.assign(
         new Error("stopped", {
            cause: Object.assign(new Error("syntax"), { code: "42601" }),
         }),
         { name: "AbortError" },
      );
      expect(classifyBuildError(abortedOverSyntax)).toBe(true);
   });

   describe("a warehouse's own code for a statement wrong in itself", () => {
      // As each driver raises it, behind Publisher's own wrapper.
      const wrapped = (message: string, fields: Record<string, unknown>) =>
         new Error("build failed", {
            cause: Object.assign(new Error(message), fields),
         });
      const pg = (code: string, message = "driver error") =>
         wrapped(message, { code });
      const snowflake = (sqlState: string, message = "driver error") =>
         wrapped(message, { code: "100038", sqlState });
      const bigquery = (reason: string, message = "driver error") =>
         wrapped(message, { code: 400, errors: [{ reason, message }] });

      it("Postgres: a data exception (class 22) is deterministic", () => {
         expect(
            classifyBuildError(
               pg("22P02", 'invalid input syntax for type integer: "x"'),
            ),
         ).toBe(false);
         expect(classifyBuildError(pg("22012"))).toBe(false);
         expect(classifyBuildError(pg("22003"))).toBe(false);
      });

      it("Postgres: a syntax error or access rule violation (class 42) is deterministic", () => {
         expect(classifyBuildError(pg("42601"))).toBe(false);
         expect(classifyBuildError(pg("42883"))).toBe(false);
         expect(classifyBuildError(pg("42804"))).toBe(false);
      });

      it("Postgres: a data exception carried as text alone (a DuckDB passthrough) is deterministic", () => {
         expect(
            classifyBuildError(
               new Error(
                  'Failed to execute query: ERROR:  invalid input syntax for type integer: "x"',
               ),
            ),
         ).toBe(false);
         expect(classifyBuildError(new Error("ERROR:  division by zero"))).toBe(
            false,
         );
      });

      it("Snowflake: a data exception or compilation error SQLSTATE is deterministic", () => {
         expect(classifyBuildError(snowflake("22018"))).toBe(false);
         expect(classifyBuildError(snowflake("42000"))).toBe(false);
         expect(classifyBuildError(snowflake("42601"))).toBe(false);
      });

      it("F-59: Snowflake: an error carried as text alone (the DuckDB passthrough) is decided by the SQLSTATE in it", () => {
         const passthrough = (text: string) =>
            new Error("build failed", {
               cause: new Error(`Invalid Input Error: Snowflake: ${text}`),
            });
         expect(
            classifyBuildError(
               passthrough(
                  "100038 (22018): Numeric value 'TZM' is not recognized",
               ),
            ),
         ).toBe(false);
         expect(
            classifyBuildError(
               passthrough(
                  "001003 (42000): SQL compilation error: syntax error",
               ),
            ),
         ).toBe(false);
         // A missing table stays unclassified; a transient state is never settled.
         expect(
            classifyBuildError(
               passthrough(
                  "002003 (42S02): SQL compilation error: Object 'T' does not exist or not authorized.",
               ),
            ),
         ).toBeUndefined();
         expect(
            classifyBuildError(
               passthrough(
                  "000625 (57014): Statement reached its statement or warehouse timeout",
               ),
            ),
         ).not.toBe(false);
      });

      it("BigQuery: an invalidQuery or invalid job error is deterministic", () => {
         expect(
            classifyBuildError(bigquery("invalidQuery", "Bad int64 value: x")),
         ).toBe(false);
         expect(
            classifyBuildError(
               bigquery("invalid", "Could not cast literal to type DATE"),
            ),
         ).toBe(false);
      });

      it("leaves a missing table or column unclassified, and a Snowflake missing privilege, as before", () => {
         expect(classifyBuildError(pg("42P01"))).toBeUndefined();
         expect(classifyBuildError(pg("42703"))).toBeUndefined();
         expect(classifyBuildError(snowflake("42S02"))).toBeUndefined();
         expect(classifyBuildError(snowflake("42S22"))).toBeUndefined();
         expect(classifyBuildError(snowflake("42501"))).toBeUndefined();
         expect(
            classifyBuildError(
               bigquery("invalidQuery", "Unrecognized name: amount at [1:8]"),
            ),
         ).toBeUndefined();
         expect(
            classifyBuildError(
               bigquery("notFound", "Not found: Table p:d.t was not found"),
            ),
         ).toBeUndefined();
      });

      it("BigQuery: a dataset that is not in the job's location is not to be retried", () => {
         expect(
            classifyBuildError(
               bigquery(
                  "notFound",
                  "Not found: Dataset p:d was not found in location US",
               ),
            ),
         ).toBe(false);
         // As the build reports it, with no reason of the driver's left.
         expect(
            classifyBuildError(
               new Error("Not found: Dataset p:d was not found in location US"),
            ),
         ).toBe(false);
      });

      it("reads a Postgres missing privilege (42501) as deterministic, by its code alone", () => {
         expect(classifyBuildError(pg("42501"))).toBe(false);
         expect(
            classifyBuildError(
               pg("42501", "permission denied for table orders"),
            ),
         ).toBe(false);
      });

      it("lets a SQLSTATE decide over a message that echoes deterministic words", () => {
         // A transient code whose message quotes SQL that mentions them.
         for (const message of [
            "could not serialize access: SELECT 'syntax error'",
            "deadlock detected near 'access denied'",
            "permission denied? no: lock timeout",
         ]) {
            for (const code of ["40001", "55P03"]) {
               // The code on the error itself, or on a cause of it.
               const own = Object.assign(new Error(message), { code });
               const caused = new Error(message, {
                  cause: Object.assign(new Error("driver"), { code }),
               });
               expect(classifyBuildError(own)).not.toBe(false);
               expect(classifyBuildError(caused)).not.toBe(false);
            }
         }
         // With no SQLSTATE, the words still decide.
         expect(classifyBuildError(new Error("syntax error at end"))).toBe(
            false,
         );
         expect(classifyBuildError(new Error("access denied"))).toBe(false);
      });

      it("never reads a transient code as deterministic", () => {
         // Serialization failure and deadlock: retried by design.
         expect(classifyBuildError(pg("40001"))).not.toBe(false);
         expect(classifyBuildError(pg("40P01"))).not.toBe(false);
         // A lock not available, too many connections, a statement cancelled
         // or timed out, a shutdown, a lost connection.
         for (const code of ["55P03", "53300", "57014", "57P01", "08006"]) {
            expect(classifyBuildError(pg(code))).not.toBe(false);
         }
         // Its own words still read as transient.
         expect(
            classifyBuildError(
               Object.assign(
                  new Error("canceling statement due to statement timeout"),
                  { code: "57014" },
               ),
            ),
         ).toBe(true);
         expect(classifyBuildError(snowflake("40001"))).not.toBe(false);
         for (const reason of [
            "backendError",
            "internalError",
            "rateLimitExceeded",
            "quotaExceeded",
            "jobInternalError",
         ]) {
            expect(classifyBuildError(bigquery(reason))).not.toBe(false);
         }
      });
   });

   it("leaves an unrecognized or ambiguous error unclassified", () => {
      expect(classifyBuildError(new Error("something odd"))).toBeUndefined();
      // A missing table may be a referenced upstream reclaimed mid-build.
      expect(
         classifyBuildError(
            new Error("Catalog Error: Table with name t__g3 does not exist!"),
         ),
      ).toBeUndefined();
      expect(classifyBuildError("not an error")).toBeUndefined();
   });

   it("leaves a missing upstream unclassified on its own: another destination, or fixed instructions, will not supply it", () => {
      expect(
         classifyBuildError(new ChainedUpstreamMissingError(["up"], "missing")),
      ).toBeUndefined();
      expect(
         classifyBuildError(strictMiss("up@file:///m.malloy")),
      ).toBeUndefined();
   });
});

describe("classifySourceFailure", () => {
   const deterministic: FailedUpstream = {
      name: "orders",
      reason: "Unrecognized name: order_tot",
      retryable: false,
   };
   const transient: FailedUpstream = {
      name: "users",
      reason: "socket hang up",
      retryable: true,
   };
   const unknown: FailedUpstream = {
      name: "items",
      reason: "something odd",
      retryable: undefined,
   };
   const missing = new ChainedUpstreamMissingError(
      ["orders"],
      "persisted upstream 'orders' is not in this build's manifest",
   );

   it("inherits a deterministic upstream failure and names it", () => {
      const result = classifySourceFailure(missing, [deterministic]);
      expect(result.retryable).toBe(false);
      expect(result.upstreamDetail).toBe(
         "upstream 'orders' failed in this run: Unrecognized name: order_tot",
      );
   });

   it("stays transient when any failed upstream is transient", () => {
      expect(
         classifySourceFailure(missing, [deterministic, transient]).retryable,
      ).toBe(true);
   });

   it("is unclassified when no upstream is transient and one is unclassified", () => {
      expect(
         classifySourceFailure(missing, [deterministic, unknown]).retryable,
      ).toBeUndefined();
   });

   it("inherits through Malloy's strict miss on a database build", () => {
      expect(
         classifySourceFailure(strictMiss("orders"), [deterministic]).retryable,
      ).toBe(false);
   });

   it("classifies the source's own error when it is not a missing upstream", () => {
      // A non-strict build recomputed the failed upstream and then timed out.
      const own = classifySourceFailure(new Error("Query timed out"), [
         deterministic,
      ]);
      expect(own.retryable).toBe(true);
      expect(own.upstreamDetail).toBeUndefined();
   });

   it("leaves a missing upstream that did not fail in this run unclassified", () => {
      expect(classifySourceFailure(missing, []).retryable).toBeUndefined();
   });
});

describe("failedUpstreamsOf", () => {
   const failed = new Map<string, FailedUpstream>([
      ["a", { name: "a", reason: "x", retryable: false }],
      ["b", { name: "b", reason: "y", retryable: true }],
      ["c", { name: "c", reason: "z", retryable: false }],
   ]);

   it("finds the failed upstreams the plan says a source reads", () => {
      const ups = failedUpstreamsOf(
         "d",
         new Error("x"),
         new Map([["d", ["a", "zz"]]]),
         failed,
      );
      expect(ups.map((u) => u.name)).toEqual(["a"]);
   });

   it("uses only the upstreams the error names, when it names any", () => {
      // d reads a and b; the refusal is about b, so a's failure is not why.
      expect(
         failedUpstreamsOf(
            "d",
            new ChainedUpstreamMissingError(["b"], "missing"),
            new Map([["d", ["a", "b"]]]),
            failed,
         ).map((u) => u.name),
      ).toEqual(["b"]);
      // A strict miss names its upstream by sourceID.
      expect(
         failedUpstreamsOf(
            "d",
            strictMiss("c"),
            new Map([["d", ["a"]]]),
            failed,
         ).map((u) => u.name),
      ).toEqual(["c"]);
   });

   it("matches a chained refusal's bare name only among the source's own upstreams", () => {
      // `b` here may be another model's source of the same name.
      expect(
         failedUpstreamsOf(
            "d",
            new ChainedUpstreamMissingError(["b"], "missing"),
            new Map([["d", ["a"]]]),
            failed,
         ),
      ).toEqual([]);
   });
});

describe("the run-level answer", () => {
   it("combines sources: deterministic only when all are, transient when any is", () => {
      expect(combineRetryable([false, false])).toBe(false);
      expect(combineRetryable([false, true])).toBe(true);
      expect(combineRetryable([false, undefined])).toBeUndefined();
      expect(combineRetryable([])).toBeUndefined();
   });

   it("reports a broker refusal with no account of the wait by its code and retry delay", () => {
      expect(
         brokerRefusalFields(
            new ConnectionPoolExhaustedError(
               "Connection 'pg' has no free database session for its metadata lane",
            ),
         ),
      ).toEqual({
         code: "connection_pool_exhausted",
         retryAfterSeconds: 5,
         retryable: true,
      });
   });

   it("reads a run's wrapped session-broker refusal as retryable", () => {
      const refusal = ConnectionPoolExhaustedError.forSessions({
         connection: "pg",
         class: "build",
         cap: 5,
         inUse: 5,
         waiting: 1,
         waitedMs: 10_000,
         cause: "cap",
      });
      const wrapped = new Error("the run's catalog read failed", {
         cause: refusal,
      });
      expect(classifyRunFailure(wrapped)).toBe(true);
   });

   it("reads a run that built nothing from the answer it carries, and anything else as one error", () => {
      expect(classifyRunFailure(new BuildRunFailedError("a; b", false))).toBe(
         false,
      );
      expect(classifyRunFailure(new BuildRunFailedError("a", undefined))).toBe(
         undefined,
      );
      expect(classifyRunFailure(new Error("socket hang up"))).toBe(true);
   });
});

describe("strictMissReason", () => {
   const bad: FailedUpstream = {
      name: "bad",
      reason: "Invalid Input Error: boom",
      retryable: false,
   };

   it("names the upstream, its file and its build error when it failed in this run", () => {
      const reason = strictMissReason(
         "bad_down",
         strictMiss("bad@fail.malloy"),
         [bad],
      );
      expect(reason).toBe(
         "Failed to materialize source 'bad_down': its persisted upstream " +
            "'bad' (fail.malloy) failed to build in this run: " +
            "Invalid Input Error: boom",
      );
   });

   it("says the upstream has no table when nothing in this run failed", () => {
      const reason = strictMissReason(
         "bad_down",
         strictMiss("bad@models/fail.malloy"),
         [],
      );
      expect(reason).toContain(
         "its persisted upstream 'bad' (models/fail.malloy) has no table this build can read",
      );
      expect(reason).not.toContain("manifest");
   });

   it("never quotes a server path from a URL source id", () => {
      const reason = strictMissReason(
         "down",
         strictMiss("up@file:///srv/data/pkg/m.malloy"),
         [],
      );
      expect(reason).toContain("'up' (m.malloy)");
      expect(reason).not.toContain("/srv/");
   });

   it("keeps Malloy's per-value hint for a source split by givens", () => {
      const err = Object.assign(
         new Error(
            "Persisted source 'bad@sub/fail.malloy' not found in manifest (buildId: b1); " +
               "strict manifest mode forbids fallback to live compilation. " +
               "This source reads givens, and no table was built for the given values this query supplies.",
         ),
         { code: "runtime-manifest-strict-miss" },
      );
      const reason = strictMissReason("bad_down", err, []);
      expect(reason).toBe(
         "Failed to materialize source 'bad_down': its persisted upstream " +
            "'bad' (sub/fail.malloy) has no table this build can read. " +
            "This source reads givens, and no table was built for the given values this query supplies.",
      );
      expect(reason).not.toContain("not built yet");
   });

   it("keeps the build manifest's load error, from the redacted message", () => {
      const err = Object.assign(
         new Error(
            "Persisted source 'bad@sub/fail.malloy' not found in manifest (buildId: b1); " +
               "strict manifest mode forbids fallback to live compilation.\n  " +
               "manifest read failed: password=hunter2",
         ),
         { code: "runtime-manifest-strict-miss" },
      );
      const redacted = err.message.replace("hunter2", "***");
      const reason = strictMissReason("bad_down", err, [bad], {
         message: redacted,
      });
      expect(reason).toBe(
         "Failed to materialize source 'bad_down': its persisted upstream " +
            "'bad' (sub/fail.malloy) failed to build in this run: " +
            "Invalid Input Error: boom. The build manifest failed to load: " +
            "manifest read failed: password=***",
      );
   });

   it("names a file URL's upstream by its path in the package, directories kept", () => {
      const root = path.join(os.tmpdir(), "pkg-root");
      const url = pathToFileURL(path.join(root, "sub", "fail.malloy")).href;
      const reason = strictMissReason(
         "bad_down",
         strictMiss(`bad@${url}`),
         [],
         {
            packagePath: root,
         },
      );
      expect(reason).toContain("'bad' (sub/fail.malloy)");
      expect(reason).not.toContain(root);
   });

   it("names an upstream in a generated file by its author's model, directories kept", () => {
      for (const file of [
         "sub/m.malloy.materialize.malloy",
         "sub/m.malloy.2.materialize-level.malloy",
         "sub/m.malloy.1.materialize-build.malloy",
         "sub/m.malloy.preaggregate.malloy",
         "sub/m.malloy.persist-view.malloy",
         // A level copy of a build copy beside another generated file.
         "sub/m.malloy.down.malloy.1.materialize-level.malloy",
      ]) {
         const reason = strictMissReason(
            "down",
            strictMiss(`up__mat@${file}`),
            [],
         );
         expect({ file, reason }).toEqual({
            file,
            reason: expect.stringContaining("'up__mat' (sub/m.malloy)"),
         });
      }
   });

   it("names a dotted author file whole from its direct companion", () => {
      const reason = strictMissReason(
         "down",
         strictMiss("up__mat@sub/sales.malloy.daily.malloy.materialize.malloy"),
         [],
      );
      expect(reason).toContain("'up__mat' (sub/sales.malloy.daily.malloy)");
   });

   it("leaves any other error to its own message", () => {
      expect(
         strictMissReason("down", new Error("boom"), [bad]),
      ).toBeUndefined();
   });
});
