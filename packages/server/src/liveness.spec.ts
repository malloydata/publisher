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
   livenessFault,
   markUnrecoverable,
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
   mock.restore();
});

describe("liveness fault", () => {
   it("is clear until a source marks an unrecoverable instance", () => {
      expect(livenessFault()).toBe(false);
      markUnrecoverable("store");
      expect(livenessFault()).toBe(true);
   });

   it("logs each source once, with the code and the source and nothing else", () => {
      markUnrecoverable("abandoned_cap");
      markUnrecoverable("abandoned_cap");
      markUnrecoverable("file_instance");
      expect(errors).toEqual([
         { code: "duckdb_instance_unrecoverable", source: "abandoned_cap" },
         { code: "duckdb_instance_unrecoverable", source: "file_instance" },
      ]);
   });

   it("is cleared by the test reset, after which a source logs again", () => {
      markUnrecoverable("store");
      resetLivenessForTests();
      expect(livenessFault()).toBe(false);
      markUnrecoverable("store");
      expect(errors).toHaveLength(2);
   });
});
