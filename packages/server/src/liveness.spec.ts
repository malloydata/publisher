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
   type UnrecoverableSource,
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
   mock.restore();
});

describe("liveness fault", () => {
   it("is clear until a source marks it, and the store's process scope outranks a connection's", () => {
      expect(unrecoverableScope()).toBeUndefined();
      markUnrecoverable("file_instance");
      expect(unrecoverableScope()).toBe("connection");
      markUnrecoverable("store");
      expect(unrecoverableScope()).toBe("process");
   });

   it.each<[UnrecoverableSource, "process" | "connection"]>([
      ["store", "process"],
      ["file_instance", "connection"],
      ["drain_overdue", "connection"],
      ["abandoned_cap", "connection"],
   ])("scopes %s to the %s", (source, scope) => {
      markUnrecoverable(source);
      expect(unrecoverableScope()).toBe(scope);
   });

   it("logs each source once, with the code, the source and its scope and nothing else", () => {
      markUnrecoverable("abandoned_cap");
      markUnrecoverable("abandoned_cap");
      markUnrecoverable("store");
      expect(errors).toEqual([
         {
            code: "duckdb_instance_unrecoverable",
            source: "abandoned_cap",
            scope: "connection",
         },
         {
            code: "duckdb_instance_unrecoverable",
            source: "store",
            scope: "process",
         },
      ]);
   });

   it("names the instance that tipped a source, and logs a source once whichever instance follows", () => {
      markUnrecoverable("drain_overdue", 7);
      markUnrecoverable("drain_overdue", 8);
      markUnrecoverable("file_instance", 9);
      expect(errors).toEqual([
         {
            code: "duckdb_instance_unrecoverable",
            source: "drain_overdue",
            scope: "connection",
            instance: 7,
         },
         {
            code: "duckdb_instance_unrecoverable",
            source: "file_instance",
            scope: "connection",
            instance: 9,
         },
      ]);
   });

   it("is cleared by the test reset, after which a source logs again", () => {
      markUnrecoverable("store");
      resetLivenessForTests();
      expect(unrecoverableScope()).toBeUndefined();
      markUnrecoverable("store");
      expect(errors).toHaveLength(2);
   });
});
