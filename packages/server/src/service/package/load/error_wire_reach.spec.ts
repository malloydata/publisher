// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The load worker's error wire keeps a plain `BadRequestError` a 400
 * (`SerializedError.isBadRequest`). Before it did, one thrown in the worker
 * crossed as a generic error, so a new plain `BadRequestError` the worker
 * can reach changes that path's status. This pins the plain
 * `BadRequestError` throw sites in the worker's module graph: a new one
 * must be added here on purpose.
 */

import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";

const SERVER = path.resolve(import.meta.dir, "../../../..");
const WORKER = path.join(
   SERVER,
   "src/service/package/load/package_load_worker.ts",
);

/** Every `file: <function or line text>` throwing a plain BadRequestError. */
const EXPECTED = [
   // The empty-gate load refusal.
   'src/service/governance/authorize.ts: if (lines.length > 0) throw new BadRequestError(lines.join("\\n"));',
   // Caller-text guards and a given's filter parse: in the graph, never
   // called by the worker (the guards run on the main thread; the given
   // binder returns its error rather than throwing).
   "src/service/governance/authorize.ts: throw new BadRequestError(",
   "src/service/governance/authorize.ts: throw new BadRequestError(",
   "src/service/governance/given.ts: throw new BadRequestError(",
   // Settings-file, request-path and connection-shape checks: in the graph,
   // not called by it.
   "src/config.ts: throw new BadRequestError(",
   ...Array(12).fill("src/path_safety.ts"),
   ...Array(13).fill("src/service/connections/gcs_s3_utils.ts"),
   // The wire's own reconstruction.
   "src/service/package/load/error_wire.ts: const badRequest = new BadRequestError(serialized.message);",
];

describe("the load worker's plain BadRequestError throw sites", () => {
   it("are the known set", async () => {
      const built = await Bun.build({
         entrypoints: [WORKER],
         target: "bun",
         packages: "external",
         metafile: true,
      });
      expect(built.success).toBe(true);
      const files = Object.keys(built.metafile!.inputs)
         // The metafile and path.relative use the platform's separator; the
         // known set is written with "/".
         .map((f) =>
            path.relative(SERVER, path.resolve(f)).split(path.sep).join("/"),
         )
         .filter((f) => f.startsWith("src/") && !f.endsWith(".spec.ts"));
      const sites: string[] = [];
      for (const file of files) {
         for (const line of fs
            .readFileSync(path.join(SERVER, file), "utf8")
            .split(/\r?\n/)) {
            if (!line.includes("new BadRequestError(")) continue;
            const text = line.trim();
            sites.push(
               file === "src/path_safety.ts" ||
                  file === "src/service/connections/gcs_s3_utils.ts"
                  ? file
                  : `${file}: ${text}`,
            );
         }
      }
      expect(sites.sort()).toEqual([...EXPECTED].sort());
   });
});
