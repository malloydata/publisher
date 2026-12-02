// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   mock,
   spyOn,
} from "bun:test";
import {
   markUnrecoverable,
   resetLivenessForTests,
   unrecoverableScope,
} from "./liveness";
import { logger } from "./logger";

let errors: Array<Record<string, unknown>>;

beforeEach(() => {
   errors = [];
   spyOn(logger, "error").mockImplementation(((
      _message: string,
      meta: Record<string, unknown>,
   ) => {
      errors.push(meta);
      return logger;
   }) as never);
});

afterEach(() => {
   resetLivenessForTests();
   mock.restore();
});

describe("liveness fault", () => {
   it("is clear until the store is marked, then process-scoped", () => {
      expect(unrecoverableScope()).toBeUndefined();
      markUnrecoverable("store");
      expect(unrecoverableScope()).toBe("process");
   });

   it("logs once, with the code, the source and its scope and nothing else", () => {
      markUnrecoverable("store");
      markUnrecoverable("store");
      expect(errors).toEqual([
         {
            code: "duckdb_instance_unrecoverable",
            source: "store",
            scope: "process",
         },
      ]);
   });

   it("is cleared by the test reset, after which it logs again", () => {
      markUnrecoverable("store");
      resetLivenessForTests();
      expect(unrecoverableScope()).toBeUndefined();
      markUnrecoverable("store");
      expect(errors).toHaveLength(2);
   });
});
