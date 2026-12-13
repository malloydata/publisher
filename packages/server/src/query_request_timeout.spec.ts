// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   BadRequestError,
   internalErrorToHttpError,
   QueryTimeoutError,
} from "./errors";
import { requestTimeoutMs } from "./query_request_timeout";
import { runWithQueryTimeout } from "./query_timeout";
import { currentSessionScope } from "./service/sessions/scope";
import { laneSettingsSQL } from "./service/sessions/postgres_sessions";
import { settings } from "./settings";
import { installSettings } from "./test_helpers/settings_env";

describe("a query request's own timeoutMs", () => {
   it("is absent unless asked for", () => {
      expect(requestTimeoutMs(undefined)).toBeUndefined();
   });

   it("is refused over query.maxTimeoutMs, which defaults to query.timeoutMs, naming the cap", () => {
      const { restore } = installSettings({
         env: { PUBLISHER_QUERY_TIMEOUT_MS: "60000" },
      });
      try {
         expect(requestTimeoutMs(60_000)).toBe(60_000);
         const err = (() => {
            try {
               requestTimeoutMs(60_001);
            } catch (e) {
               return e as Error;
            }
         })();
         expect(err).toBeInstanceOf(BadRequestError);
         expect(err?.message).toContain("60000 ms (query.maxTimeoutMs");
      } finally {
         restore();
      }
   });

   it("may be raised to query.maxTimeoutMs, and 0 there sets no cap", () => {
      const raised = installSettings({
         env: { PUBLISHER_QUERY_MAX_TIMEOUT_MS: "1200000" },
      });
      try {
         expect(requestTimeoutMs(1_200_000)).toBe(1_200_000);
      } finally {
         raised.restore();
      }
      const uncapped = installSettings({
         env: { PUBLISHER_QUERY_MAX_TIMEOUT_MS: "0" },
      });
      try {
         expect(requestTimeoutMs(99_000_000)).toBe(99_000_000);
      } finally {
         uncapped.restore();
      }
   });

   it("is refused past the longest timer the runtime keeps, with no cap set", () => {
      const uncapped = installSettings({
         env: { PUBLISHER_QUERY_MAX_TIMEOUT_MS: "0" },
      });
      try {
         expect(requestTimeoutMs(2_147_483_647)).toBe(2_147_483_647);
         expect(() => requestTimeoutMs(2_147_483_648)).toThrow(
            "at most 2147483647",
         );
      } finally {
         uncapped.restore();
      }
      const over = installSettings({
         env: { PUBLISHER_QUERY_MAX_TIMEOUT_MS: "2147483648" },
      });
      try {
         expect(() => settings.get("query.maxTimeoutMs")).toThrow();
      } finally {
         over.restore();
      }
   });

   it("is refused past the longest timer, though query.timeoutMs (the cap's default) is longer", () => {
      const { restore } = installSettings({
         env: { PUBLISHER_QUERY_TIMEOUT_MS: "2147483648" },
      });
      try {
         expect(() => requestTimeoutMs(2_147_483_648)).toThrow(
            "at most 2147483647",
         );
      } finally {
         restore();
      }
   });

   it("is refused when not a whole number of milliseconds", () => {
      for (const bad of [0, -5, 1.5, "100", null]) {
         expect(() => requestTimeoutMs(bad)).toThrow(BadRequestError);
      }
   });

   it("gives the query's statements 30 s less, on the query lane", async () => {
      const seen = await runWithQueryTimeout(
         async () => currentSessionScope()?.statementTimeoutMs,
         1_200_000,
         undefined,
         undefined,
         1_170_000,
      );
      expect(seen).toBe(1_170_000);
      expect(laneSettingsSQL("query", "q", undefined, 1_170_000)).toContain(
         "SET statement_timeout = 1170000",
      );
      // A connection's own lower timeout still wins.
      expect(laneSettingsSQL("query", "q", 5_000, 1_170_000)).toContain(
         "SET statement_timeout = 5000",
      );
   });
});

describe("a query the database cancelled for its statement timeout", () => {
   const timedOut = Object.assign(
      new Error("canceling statement due to statement timeout"),
      { code: "57014" },
   );

   it("answers as a timeout (504), with or without the wall-clock timer", async () => {
      for (const wall of [60_000, 0]) {
         const err = await runWithQueryTimeout(async () => {
            throw new Error("Malloy query failed", { cause: timedOut });
         }, wall).catch((e) => e);
         expect(err).toBeInstanceOf(QueryTimeoutError);
         expect(internalErrorToHttpError(err, { log: false }).status).toBe(504);
      }
   });

   it("leaves a cancel the caller asked for, and other errors, as they were", async () => {
      const cancelled = Object.assign(
         new Error("canceling statement due to user request"),
         { code: "57014" },
      );
      const err = await runWithQueryTimeout(async () => {
         throw cancelled;
      }, 60_000).catch((e) => e);
      expect(err).toBe(cancelled);
   });

   it("leaves an error that only quotes the phrase as it was", async () => {
      const quoted = Object.assign(
         new Error(
            'column "canceling statement due to statement timeout" does not exist',
         ),
         { code: "42703" },
      );
      const err = await runWithQueryTimeout(async () => {
         throw new Error(
            "canceling statement due to statement timeout, quoted",
            { cause: quoted },
         );
      }, 60_000).catch((e) => e);
      expect(err).not.toBeInstanceOf(QueryTimeoutError);
   });
});
