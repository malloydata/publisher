// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `otherFileBases`: one model file whose companion's build targets cannot
 * be walked is left out alone; every other file's bases stay available to
 * the downstreams that read them.
 */

import { describe, expect, it } from "bun:test";
import { newCrossFileCompanions, otherFileBases } from "./materialize_compile";

function companion(
   modelFile: string,
   getBuildTargets: () => Promise<unknown>,
): never {
   return {
      text: "",
      modelFile,
      modelDef: { contents: {} },
      generated: {
         plans: [],
         files: new Map(),
         model: {},
         runtime: { getBuildTargets },
      },
   } as never;
}

describe("otherFileBases", () => {
   it("keeps a file's bases when another file's build targets throw", async () => {
      const companions = newCrossFileCompanions();
      companions.set(
         "/pkg/bad.malloy",
         Promise.resolve(
            companion("/pkg/bad.malloy", async () => {
               throw new Error("walk failed");
            }),
         ),
      );
      companions.set(
         "/pkg/good.malloy",
         Promise.resolve(
            companion("/pkg/good.malloy", async () => ({
               connections: [],
               unbuildable: [],
            })),
         ),
      );
      const out = await otherFileBases(
         {
            packagePath: "/pkg",
            modelPath: "m.malloy",
            getRuntime: (() => {
               throw new Error("not compiled here");
            }) as never,
            crossFileCompanions: companions,
         },
         ["/pkg/bad.malloy", "/pkg/good.malloy"],
      );
      expect([...out.keys()]).toEqual(["/pkg/good.malloy"]);
   });
});
