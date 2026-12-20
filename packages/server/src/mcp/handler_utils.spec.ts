// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it, spyOn } from "bun:test";
import { MalloyError } from "@malloydata/malloy";
import {
   BACK_PRESSURE_SUGGESTIONS,
   classifyToolError,
   getModelForQuery,
} from "./handler_utils";
import {
   getEnvironmentNotFoundError,
   getInternalError,
   getMalloyErrorDetails,
   getNotFoundError,
   type ErrorDetails,
} from "./error_messages";
import { logger } from "../logger";
import { linesMentioning } from "../test_helpers/log_lines";
import {
   AccessDeniedError,
   BadRequestError,
   ConnectionAuthError,
   ConnectionFailedError,
   EnvironmentNotFoundError,
   InvalidArgumentError,
   ModelCompilationError,
   ModelNotFoundError,
   NotQueryableError,
   OffSurfaceError,
   PackageManifestError,
   PackageVersionError,
   PackageNotFoundError,
   PayloadTooLargeError,
   ResponseUnserializableError,
   AdmissionRefusedError,
   ConnectionPoolExhaustedError,
   DuckDBInstanceReplacingError,
   DuckLakeCatalogUnavailableError,
   DuckDBInstanceUnrecoverableError,
   UnconfiguredConnectionError,
} from "../errors";
import { fakeOf } from "../test_helpers/store_fakes";
import type { PackageLookup } from "../service/server_root/environment_ports";

/**
 * classifyToolError decides what an agent is told to do about a failure, so
 * every branch is pinned by the advice it produces, not just by "an error came
 * back". Asserting only that an error exists is what let every class funnel
 * through the Malloy helper unnoticed.
 *
 * The routing is by error CLASS on purpose. getMalloyErrorDetails refines on
 * message patterns the shipped engine does not emit, so "did it refine?" would
 * send real compile errors to the internal branch.
 */
describe("classifyToolError", () => {
   const advice = (e: unknown) =>
      JSON.stringify(classifyToolError("op", "env/pkg", e).suggestions);

   it("homes a missing package as not-found, not as Malloy", () => {
      const details = classifyToolError(
         "op",
         "env/pkg",
         new PackageNotFoundError("Package 'nope' not found"),
      );
      expect(details.message).toContain("Resource not found");
      expect(JSON.stringify(details.suggestions)).not.toContain("Malloy file");
   });

   it("tells the agent an unreachable database is not its query to fix", () => {
      const details = classifyToolError(
         "executeQuery",
         "env/pkg",
         new ConnectionFailedError("connect ECONNREFUSED 10.0.0.5:5432"),
      );
      expect(details).toEqual({
         message:
            "The database connection for env/pkg is down: the database could not be reached, so the query never ran.",
         reason: "CONNECTION_FAILED",
         retry: "same_target",
         scope: "all",
         suggestions: [
            "The query and the model are fine. Do not rewrite them.",
            "Retry once. If it fails again, report that the database connection is down rather than changing the query.",
         ],
      });
      // The driver's text names an internal host; it is logged, not returned.
      expect(JSON.stringify(details)).not.toContain("10.0.0.5");
   });

   it("tells the agent rejected credentials are the connection's to fix, not a retry", () => {
      const details = classifyToolError(
         "executeQuery",
         "env/pkg",
         new ConnectionAuthError(
            'password authentication failed for user "analytics"',
         ),
      );
      expect(details).toEqual({
         message:
            "The database rejected the connection's credentials for env/pkg. The query never ran.",
         reason: "CONNECTION_AUTH_FAILED",
         retry: "none",
         scope: "all",
         suggestions: [
            "The query and the model are fine. Do not rewrite them, and do not retry: it fails the same way until the credentials are fixed.",
            "Report that the connection's user, password, key or token needs updating.",
         ],
      });
      expect(JSON.stringify(details)).not.toContain("analytics");
   });

   it("tells the agent a model naming a missing connection is not a retry", () => {
      const details = classifyToolError(
         "executeQuery",
         "env/pkg",
         new UnconfiguredConnectionError("bq_demo"),
      );
      expect(details).toEqual({
         message:
            'No connection named "bq_demo" found in config. The model for env/pkg uses a connection this environment does not have, so the query never ran.',
         reason: "CONNECTION_NOT_FOUND",
         retry: "none",
         scope: "all",
         suggestions: [
            "The query is fine. Do not rewrite it, and do not retry: it fails the same way until the connection exists.",
            "Report that the environment is missing this connection; it was likely deleted or renamed.",
         ],
      });
   });

   it("keeps the environment's connection names out of the agent's query error", () => {
      const details = classifyToolError(
         "executeQuery",
         "env/pkg",
         new UnconfiguredConnectionError("bq_demo", {
            known: ["warehouse", "finance_pg"],
         }),
      );
      expect(details.message).toStartWith(
         'No connection named "bq_demo" found in config. The model',
      );
      expect(details.message).not.toContain("finance_pg");
   });

   it("names an unknown environment and the environments that exist", () => {
      // The generic "Resource not found: analytics/bq_demo" did not say which
      // half was wrong, and the store's own error, which knew, was dropped.
      const details = classifyToolError(
         "searchDatabaseSchema",
         "analytics/bq_demo",
         new EnvironmentNotFoundError(
            'Environment "analytics" could not be resolved to a path.',
            { environmentName: "analytics", availableEnvironments: ["a", "b"] },
         ),
      );
      expect(details.message).toBe(
         "Environment 'analytics' not found. Available environments: a, b. Use a name from list_packages.",
      );
   });

   it("says so when no environment is loaded at all", () => {
      const details = classifyToolError(
         "op",
         "env/pkg",
         new EnvironmentNotFoundError("x", {
            environmentName: "analytics",
            availableEnvironments: [],
         }),
      );
      expect(details.message).toBe(
         "Environment 'analytics' not found. This server has no environments loaded. Use a name from list_packages.",
      );
   });

   it("keeps the generic not-found for an environment error with no lookup", () => {
      // The other throw sites carry a storage path or bucket in the message,
      // which the generic text exists not to echo.
      const details = classifyToolError(
         "op",
         "env/pkg",
         new EnvironmentNotFoundError("Environment path /srv/x not found"),
      );
      expect(details.message).toBe("Resource not found: env/pkg");
   });

   it("homes back-pressure as retryable, not as Malloy", () => {
      const details = classifyToolError(
         "op",
         "env/pkg",
         new AdmissionRefusedError("Memory limit reached"),
      );
      expect(details.message).toContain("Memory limit reached");
      expect(JSON.stringify(details.suggestions)).toContain("Retry");
      expect(JSON.stringify(details.suggestions)).not.toContain("Malloy file");
   });

   it("homes an exhausted connection pool as retryable, not as Malloy", () => {
      const details = classifyToolError(
         "op",
         "env/pkg",
         new ConnectionPoolExhaustedError(
            "Connection 'pg' has no free database session: this server opens at most 5 at a time for it, and none came free within 30 s. Retry once fewer queries are running on this connection.",
         ),
      );
      expect(details.message).toContain("has no free database session");
      expect(JSON.stringify(details.suggestions)).toContain("Retry");
      expect(JSON.stringify(details.suggestions)).toContain(
         "PUBLISHER_SESSIONS_QUERY_POOL_SIZE",
      );
      expect(JSON.stringify(details.suggestions)).not.toContain("Malloy file");
   });

   it("homes each DuckDB instance refusal as fixed advice with its reason, never as an internal error", () => {
      const draining = classifyToolError(
         "op",
         "env/pkg",
         new DuckDBInstanceReplacingError(),
      );
      expect(draining.reason).toBe("CONNECTION_REPLACING");
      expect(draining.message).toContain("temporarily unavailable");
      expect(JSON.stringify(draining.suggestions)).toContain("Retry in a few");

      const unrecoverable = classifyToolError(
         "op",
         "env/pkg",
         new DuckDBInstanceUnrecoverableError(),
      );
      expect(unrecoverable.reason).toBe("CONNECTION_UNRECOVERABLE");
      expect(unrecoverable.message).toContain("server restart");
      expect(JSON.stringify(unrecoverable.suggestions)).toContain(
         "retry it in a loop",
      );
      const lost = classifyToolError(
         "op",
         "env/pkg",
         new DuckLakeCatalogUnavailableError("lake"),
      );
      expect(lost.reason).toBe("CONNECTION_REPLACING");
      expect(lost.message).toContain("is not attached on its DuckDB instance");
      expect(JSON.stringify(lost.suggestions)).toContain("Retry in a few");
      for (const details of [draining, unrecoverable, lost]) {
         expect(details.message).not.toContain("unexpected internal error");
         expect(JSON.stringify(details.suggestions)).not.toContain(
            "Malloy file",
         );
      }
   });

   it("keeps Malloy advice for a raw engine error", () => {
      // The regression guard for executeQuery. A bad query throws MalloyError,
      // NOT ModelCompilationError: the engine's error reaches the tool's catch
      // unwrapped. Route it by the internal branch and a syntax error tells the
      // agent an "unexpected internal error occurred", which is worse than the
      // bug this classifier was written to fix.
      const details = classifyToolError(
         "executeQuery",
         "env/pkg/m.malloy",
         new MalloyError("unexpected '@'", []),
      );
      expect(details.message).not.toContain("unexpected internal error");
      expect(advice(new MalloyError("unexpected '@'", []))).toContain("Malloy");
   });

   it("keeps Malloy advice for a wrapped compile error", () => {
      // What a failed reload throws. #890's promise is that a failed reload
      // returns the compile errors, so this must not read as an internal fault.
      const details = classifyToolError(
         "reloadPackage",
         "env/pkg",
         new ModelCompilationError({
            message: "Error(s) compiling model: unexpected '@'",
         }),
      );
      expect(details.message).not.toContain("unexpected internal error");
   });

   it("keeps Malloy advice for an authorize denial and a malformed request", () => {
      // Both assert the advice they expect, not merely that some error came
      // back. The previous version asserted the message lacked "unexpected
      // internal error", which is true of every branch except one, so it passed
      // whichever branch these landed in and did not notice when BadRequestError
      // was moved off the Malloy branch entirely.
      // An authorize denial reaches the Malloy helper and is REFINED there: the
      // message pattern replaces the generic suggestion list outright, so the
      // marker is the authorize advice, not "Malloy file".
      expect(advice(AccessDeniedError.forSource("orders"))).toContain(
         "restricted by a gate (#(authorize) or #(access_filter))",
      );
      expect(advice(new BadRequestError("Invalid query request."))).toContain(
         "Malloy file",
      );
   });

   it("keeps Malloy advice for a compile failure wrapped as BadRequestError", () => {
      // model.ts throws a plain BadRequestError for compile errors that are not
      // ModelCompilationError ("Model compilation failed: ..."). That is a real
      // Malloy problem and wants the syntax guidance and doc links, which is
      // why the narrower InvalidArgumentError exists rather than reclassifying
      // BadRequestError wholesale.
      expect(
         advice(
            new BadRequestError("Model compilation failed: unexpected '@'"),
         ),
      ).toContain("Malloy file");
   });

   it("homes a malformed argument as the caller's to fix, not as Malloy", () => {
      const details = classifyToolError(
         "searchDatabaseSchema",
         "env/conn",
         new InvalidArgumentError(
            'DuckDB schema name must be qualified as "catalog.schema", got "main".',
         ),
      );
      // The message is already specific, so it is passed through rather than
      // wrapped in "Error during <op> for resource <id>".
      expect(details.message).toBe(
         'DuckDB schema name must be qualified as "catalog.schema", got "main".',
      );
      const suggestions = JSON.stringify(details.suggestions);
      expect(suggestions).not.toContain("Malloy file");
      expect(suggestions).not.toContain("source:");
      expect(suggestions).toContain("This is not transient");
   });

   it("routes InvalidArgumentError ahead of the BadRequestError it extends", () => {
      // Subclass, so branch ORDER is what keeps these apart. Swap the two
      // branches and this is the only test that fails.
      expect(new InvalidArgumentError("x")).toBeInstanceOf(BadRequestError);
      expect(advice(new InvalidArgumentError("x"))).not.toContain(
         "Malloy file",
      );
      expect(advice(new BadRequestError("x"))).toContain("Malloy file");
   });

   it("does not offer a cap raise for a response that cannot be serialized", () => {
      // The shared oversize branch tells the agent to raise the cap named in
      // the message. For this subclass that is advice to change a setting and
      // hit the identical failure, which is the same confidently-wrong answer
      // the 413 itself was added to remove.
      const details = classifyToolError(
         "executeQuery",
         "env/pkg",
         new ResponseUnserializableError(
            "Query response could not be serialized: the 25356-row result is too large to turn into JSON (byte cap: 50000000). Project fewer columns, add a LIMIT, or filter wide values.",
         ),
      );
      expect(details.message).toContain("could not be serialized");
      const suggestions = JSON.stringify(details.suggestions);
      expect(suggestions).toContain("will not help");
      expect(suggestions).toContain("not transient");
      expect(suggestions).not.toContain("raise the configured cap");
   });

   it("still offers the cap raise for an ordinary oversize response", () => {
      // The parent class keeps its advice: there the cap really is the limit
      // that fired, so raising it is a real remedy.
      expect(
         advice(
            new PayloadTooLargeError(
               "Query response exceeded 50000000 bytes (was 306326576). Project fewer columns, add a LIMIT, or raise PUBLISHER_MAX_RESPONSE_BYTES.",
            ),
         ),
      ).toContain("raise the configured cap");
   });

   it("homes an unusable publisher.json as the author's to fix, not as internal", () => {
      // What reload_package throws for a bad manifest. The internal branch said
      // "unexpected internal error" and "try again later", which tells an agent
      // to retry a typo.
      const message =
         'Invalid "explores" in publisher.json: expected an array of model paths, got "index.malloy".';
      const details = classifyToolError(
         "reloadPackage",
         "env/pkg",
         new PackageManifestError(message),
      );
      expect(details.message).toBe(message);
      const suggestions = JSON.stringify(details.suggestions);
      expect(suggestions).toContain("publisher.json");
      expect(suggestions).toContain("not transient");
      expect(suggestions).not.toContain("Malloy file");
      expect(suggestions).not.toContain("again later");
   });

   it("reports anything else as internal rather than blaming the Malloy", () => {
      // A bug in our own code, a filesystem failure, or a worker crash. Telling
      // the agent to check its syntax sends it to edit a model that is fine.
      for (const error of [
         new TypeError("cannot read properties of undefined"),
         Object.assign(new Error("EACCES: permission denied"), {
            code: "EACCES",
         }),
      ]) {
         const details = classifyToolError("op", "env/pkg", error);
         expect(details.message).toContain("unexpected internal error");
         expect(JSON.stringify(details.suggestions)).not.toContain(
            "Malloy file",
         );
      }
   });
});

/**
 * getModelForQuery's setup failures, pinned to the exact details each class
 * produced: the ones it homes (not-found, version, compile, denial,
 * back-pressure) and the ones it reports as an internal setup fault even
 * though classifyToolError would home them.
 */
describe("getModelForQuery setup failures", () => {
   const ENV = "env";
   const PKG = "pkg";
   const MODEL = "m.malloy";
   const modelId = `${ENV}/${PKG}/${MODEL}`;
   const LOAD = "executeQuery (load model)";

   async function failWith(error: unknown) {
      const store = fakeOf<PackageLookup>({
         getEnvironment: async () => {
            throw error;
         },
      });
      const result = await getModelForQuery(store, ENV, PKG, MODEL);
      if (!("error" in result)) throw new Error("expected a failure");
      expect(result.cause).toBe(error);
      return result.error;
   }

   const lookup = { environmentName: ENV, availableEnvironments: ["other"] };
   const homed: Array<[string, unknown, ErrorDetails]> = [
      [
         "an environment lookup",
         new EnvironmentNotFoundError("no env", lookup),
         {
            ...getEnvironmentNotFoundError(lookup),
            reason: "ENVIRONMENT_NOT_FOUND",
            retry: "other_replica",
            scope: "copy",
         },
      ],
      [
         "a bare environment miss",
         new EnvironmentNotFoundError("no env"),
         {
            ...getNotFoundError(`environment '${ENV}'`),
            reason: "ENVIRONMENT_NOT_FOUND",
            retry: "other_replica",
            scope: "copy",
         },
      ],
      [
         "a package miss",
         new PackageNotFoundError("no pkg"),
         {
            ...getNotFoundError(`package '${PKG}' in environment '${ENV}'`),
            reason: "PACKAGE_NOT_FOUND",
            retry: "other_replica",
            scope: "copy",
         },
      ],
      [
         "a model miss",
         new ModelNotFoundError("no model"),
         {
            ...getNotFoundError(
               `model '${MODEL}' in package '${PKG}' for environment '${ENV}'`,
            ),
            retry: "none",
            scope: "all",
         },
      ],
      [
         "a compile failure",
         new ModelCompilationError({ message: "bad model" }),
         {
            ...getMalloyErrorDetails(
               LOAD,
               modelId,
               new ModelCompilationError({ message: "bad model" }),
            ),
            retry: "none",
            scope: "all",
         },
      ],
      [
         "an authorize denial",
         new AccessDeniedError("denied"),
         {
            ...getMalloyErrorDetails(
               LOAD,
               modelId,
               new AccessDeniedError("denied"),
            ),
            reason: "ACCESS_DENIED",
            retry: "none",
            scope: "all",
         },
      ],
      [
         "back-pressure",
         new AdmissionRefusedError("busy"),
         {
            message: "busy",
            reason: "ADMISSION_REFUSED",
            retry: "same_target",
            scope: "copy",
            suggestions: [...BACK_PRESSURE_SUGGESTIONS],
         },
      ],
   ];

   it.each(homed)("homes %s", async (_label, error, expected) => {
      expect(await failWith(error)).toEqual(expected);
   });

   it("homes a package version refusal with its own message", async () => {
      const error = new PackageVersionError("VERSION_NOT_FOUND", "no latest");
      const details = await failWith(error);
      expect(details.message).toBe("no latest");
      expect(details).toEqual(
         classifyToolError(
            LOAD,
            `package '${PKG}' in environment '${ENV}'`,
            error,
         ),
      );
   });

   it.each([
      ["an off-surface model", new OffSurfaceError("off surface"), "curation"],
      [
         "an unusable manifest",
         new PackageManifestError("bad manifest"),
         "publisher.json is invalid",
      ],
   ])(
      "answers %s with its own guidance, not as an internal fault",
      async (_label, error, guidance) => {
         const details = await failWith(error);
         expect(details.message).toBe(error.message);
         expect(details.suggestions.join(" ")).toContain(guidance);
      },
   );

   it.each([
      ["a connection failure", new ConnectionFailedError("host down")],
      ["a malformed argument", new InvalidArgumentError("bad arg")],
      ["a query-boundary denial", new NotQueryableError("not queryable")],
      ["anything else", new TypeError("undefined is not a function")],
   ])("reports %s as an internal setup fault", async (_label, error) => {
      expect(await failWith(error)).toEqual(
         getInternalError("executeQuery (Setup)", error),
      );
   });

   it("logs a caller's error at warn and an internal fault at error", async () => {
      const warn = spyOn(logger, "warn");
      const error = spyOn(logger, "error");
      try {
         await failWith(new PackageNotFoundError("setup-level-pkg-miss"));
         await failWith(new TypeError("setup-level-bug"));
         expect(linesMentioning(warn, "setup-level-pkg-miss")).toHaveLength(1);
         expect(linesMentioning(error, "setup-level-pkg-miss")).toHaveLength(0);
         expect(linesMentioning(error, "setup-level-bug")).toHaveLength(1);
         expect(linesMentioning(warn, "setup-level-bug")).toHaveLength(0);
      } finally {
         warn.mockRestore();
         error.mockRestore();
      }
   });
});
