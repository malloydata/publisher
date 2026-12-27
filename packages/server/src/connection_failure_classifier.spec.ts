// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One connection-failure classifier (0.29.0 row 28): driver_errors.ts
 * `isConnectionFailure`, with `unresolvedHost` saying whether a host name
 * that does not resolve (`ENOTFOUND`) counts. The query and build paths leave
 * it out, as a wrong host a retry will not fix; the store's readiness counts
 * it, and `ECONNABORTED`, as an outage it waits out.
 */

import { describe, expect, it, spyOn } from "bun:test";
import { databaseAccessFailure } from "./errors";
import { classifyDriverError, isConnectionFailure } from "./driver_errors";
import { logger } from "./logger";
import { classifyBuildError } from "./service/materialization/run/build_failure_class";
import {
   CatalogReachability,
   isConnectionFailure as isStoreConnectionFailure,
} from "./storage/postgres/catalog_health";

function coded(message: string, code: string): Error {
   return Object.assign(new Error(message), { code });
}

const wrongHost = coded("getaddrinfo ENOTFOUND db.internal", "ENOTFOUND");
const aborted = coded("read ECONNABORTED", "ECONNABORTED");

describe("the query and build paths", () => {
   it("do not count a host that does not resolve as a connection failure", () => {
      for (const error of [
         wrongHost,
         new Error("Error: getaddrinfo ENOTFOUND db.internal"),
         new Error("wrapped", { cause: wrongHost }),
      ]) {
         expect(isConnectionFailure(error)).toBe(false);
         expect(isConnectionFailure(error, { unresolvedHost: false })).toBe(
            false,
         );
         expect(classifyDriverError(error)).not.toBe("unreachable");
         expect(databaseAccessFailure(error)).toBeUndefined();
         expect(classifyBuildError(error)).not.toBe(true);
      }
   });

   it("count an aborted connection, as before", () => {
      expect(isConnectionFailure(aborted)).toBe(true);
      expect(classifyDriverError(aborted)).toBe("unreachable");
      expect(classifyBuildError(aborted)).toBe(true);
   });
});

describe("the store's readiness", () => {
   it("counts ENOTFOUND and ECONNABORTED as connection failures", () => {
      for (const error of [wrongHost, aborted]) {
         expect(isConnectionFailure(error, { unresolvedHost: true })).toBe(
            true,
         );
         expect(isStoreConnectionFailure(error)).toBe(true);
      }
      expect(
         isConnectionFailure(
            new Error("Error: getaddrinfo ENOTFOUND db.internal"),
            { unresolvedHost: true },
         ),
      ).toBe(true);
   });

   it("goes not ready on ECONNABORTED and ENOTFOUND", () => {
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         for (const error of [aborted, wrongHost]) {
            const state = new CatalogReachability();
            state.failed(error);
            expect([String(error), state.reachable]).toEqual([
               String(error),
               false,
            ]);
         }
      } finally {
         warn.mockRestore();
      }
   });
});
