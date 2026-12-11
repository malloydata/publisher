// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { Storage } from "@google-cloud/storage";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { GcsPackageSource } from "./gcs_source";

describe("GcsPackageSource cancellation", () => {
   it("stops waiting on the GCS client, which takes no signal, when the load is cancelled", async () => {
      // A listing that never answers: only the load's signal ends the fetch.
      const storage = () =>
         ({
            bucket: () => ({ getFiles: () => new Promise(() => {}) }),
         }) as unknown as Storage;
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "gcs-src-"));
      const controller = new AbortController();
      const why = new Error("the load's deadline passed");
      try {
         const fetching = new GcsPackageSource(storage).fetch(
            "gs://bucket/pkg",
            path.join(dir, "pkg"),
            {
               environmentName: "env",
               packageName: "pkg",
               signal: controller.signal,
            },
         );
         controller.abort(why);
         await expect(fetching).rejects.toBe(why);
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   it("starts no download once the load is cancelled, though files of the prefix are still to come", async () => {
      const controller = new AbortController();
      let downloads = 0;
      const file = (name: string) => ({
         name,
         download: async () => {
            downloads += 1;
            // The load is cancelled while the first download runs.
            controller.abort(new Error("the load's deadline passed"));
            return [Buffer.from("x")];
         },
      });
      const storage = () =>
         ({
            bucket: () => ({
               getFiles: async () => [
                  [
                     file("pkg/a.malloy"),
                     file("pkg/b.malloy"),
                     file("pkg/c.malloy"),
                  ],
               ],
            }),
         }) as unknown as Storage;
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "gcs-src-"));
      try {
         await expect(
            new GcsPackageSource(storage).fetch(
               "gs://bucket/pkg",
               path.join(dir, "pkg"),
               {
                  environmentName: "env",
                  packageName: "pkg",
                  signal: controller.signal,
               },
            ),
         ).rejects.toThrow("the load's deadline passed");
         expect(downloads).toBe(1);
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });
});
