// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * R3: the single-active MATERIALIZATION_CONFLICT names the active run in
 * fields of its own (`activeMaterializationId`, `activeVersion`), in the HTTP
 * body and in an MCP error's `details`, so a host adopts or stops it without
 * parsing the message.
 */

import { describe, expect, it } from "bun:test";
import {
   internalErrorToHttpError,
   MaterializationConflictError,
} from "../../../errors";
import { classifyToolError } from "../../../mcp/handler_utils";
import { RunLifecycle } from "./run_lifecycle";

const lifecycle = new RunLifecycle(() => {
   throw new Error("no store read here");
});

describe("the single-active MATERIALIZATION_CONFLICT", () => {
   it("names a version's active run and its version in the HTTP body", () => {
      const answer = internalErrorToHttpError(
         lifecycle.activeConflict("pkg", "run-1", "1.2.0"),
         { log: false },
      );
      expect(answer.status).toBe(409);
      expect(answer.json).toMatchObject({
         reason: "MATERIALIZATION_CONFLICT",
         activeMaterializationId: "run-1",
         activeVersion: "1.2.0",
      });
      // The message still names it, as before.
      expect(answer.json.message).toContain("run-1");
   });

   it("names an unversioned package's active run, with no version", () => {
      const answer = internalErrorToHttpError(
         lifecycle.activeConflict("pkg", "run-2", null),
         { log: false },
      );
      expect(answer.json.activeMaterializationId).toBe("run-2");
      expect("activeVersion" in answer.json).toBe(false);
   });

   it("carries the same fields as an MCP error's details", () => {
      const error = classifyToolError(
         "createMaterialization",
         "env/pkg",
         lifecycle.activeConflict("pkg", "run-1", "1.2.0"),
      );
      expect(error.details).toEqual({
         activeMaterializationId: "run-1",
         activeVersion: "1.2.0",
      });
   });

   it("adds nothing when the active run is unknown, or for the other conflicts", () => {
      for (const error of [
         lifecycle.activeConflict("pkg", undefined, undefined),
         new MaterializationConflictError("Table t is being written by …"),
      ]) {
         const answer = internalErrorToHttpError(error, { log: false });
         expect(answer.json.reason).toBe("MATERIALIZATION_CONFLICT");
         expect("activeMaterializationId" in answer.json).toBe(false);
         expect("activeVersion" in answer.json).toBe(false);
      }
   });
});
