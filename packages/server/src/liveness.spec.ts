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
   isStoreUnrecoverable,
   markStoreUnrecoverable,
   resetLivenessForTests,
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

describe("store liveness fault", () => {
   it("is clear until the store is marked", () => {
      expect(isStoreUnrecoverable()).toBe(false);
      markStoreUnrecoverable();
      expect(isStoreUnrecoverable()).toBe(true);
   });

   it("logs once, with the code, the source and its scope and nothing else", () => {
      markStoreUnrecoverable();
      markStoreUnrecoverable();
      expect(errors).toEqual([
         {
            code: "duckdb_instance_unrecoverable",
            source: "store",
            scope: "process",
         },
      ]);
   });

   it("is cleared by the test reset, after which it logs again", () => {
      markStoreUnrecoverable();
      resetLivenessForTests();
      expect(isStoreUnrecoverable()).toBe(false);
      markStoreUnrecoverable();
      expect(errors).toHaveLength(2);
   });
});
