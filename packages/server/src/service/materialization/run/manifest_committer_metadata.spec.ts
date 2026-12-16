// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a committed run's record keeps of the metadata it was created with.
 * The move to MANIFEST_FILE_READY replaces the record's metadata with the
 * run's outcome, so anything recorded at creation that a reader expects on
 * the completed run has to be carried over: the deprecated host inputs the
 * run read (`metadata.deprecations`), as the superseded-table marks are.
 */

import { describe, expect, it } from "bun:test";
import { ManifestCommitter } from "./manifest_committer";

type Record_ = {
   id: string;
   environmentId: string;
   packageName: string;
   status: string;
   metadata: Record<string, unknown> | null;
};

function committerOver(record: Record_) {
   const repository = {
      getMaterializationById: async () => structuredClone(record),
   };
   const lifecycle = {
      transition: async (
         _id: string,
         status: string,
         patch: { metadata?: Record<string, unknown> },
      ) => {
         record.status = status;
         if (patch.metadata !== undefined) record.metadata = patch.metadata;
         return record;
      },
   };
   return new ManifestCommitter({
      repository: () => repository as never,
      host: {} as never,
      lifecycle: lifecycle as never,
   });
}

const deprecation = {
   code: "deprecated-build-instruction-destination",
   sourceEntityId: "orders",
   message: "Deprecated in 0.26.0",
};

describe("a committed run's metadata", () => {
   it("keeps the deprecations the run was created with", async () => {
      const record: Record_ = {
         id: "run-1",
         environmentId: "env-1",
         packageName: "pkg",
         status: "RUNNING",
         metadata: { mode: "orchestrated", deprecations: [deprecation] },
      };
      await committerOver(record).commit(
         "run-1",
         {},
         {},
         { mode: "orchestrated", sourcesBuilt: 1 },
      );
      expect(record.status).toBe("MANIFEST_FILE_READY");
      expect(record.metadata).toMatchObject({
         mode: "orchestrated",
         sourcesBuilt: 1,
         deprecations: [deprecation],
      });
   });

   it("has none when the run was created with none", async () => {
      const record: Record_ = {
         id: "run-2",
         environmentId: "env-1",
         packageName: "pkg",
         status: "RUNNING",
         metadata: { mode: "auto" },
      };
      await committerOver(record).commit("run-2", {}, {}, { mode: "auto" });
      expect(record.status).toBe("MANIFEST_FILE_READY");
      expect(record.metadata).not.toHaveProperty("deprecations");
   });
});
