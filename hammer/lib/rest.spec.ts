// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it } from "bun:test";
import { Rest } from "./rest";

type Run = { id: string; status: string; manifest?: { entries: object } };

let server: ReturnType<typeof Bun.serve> | undefined;
afterEach(() => {
   server?.stop(true);
   server = undefined;
});

/**
 * A publisher answering the run list and single-run reads for package `p`.
 * `listsManifests` is how a server before the paged run list answered: each
 * list row with its manifest. Newer servers list rows without one.
 */
function serve(runs: Run[], listsManifests: boolean): Rest {
   const base = "/api/v0/environments/env/packages/p/materializations";
   server = Bun.serve({
      port: 0,
      fetch(req) {
         const { pathname } = new URL(req.url);
         if (pathname === base)
            return Response.json(
               runs.map(({ manifest, ...row }) =>
                  listsManifests ? { ...row, manifest } : row,
               ),
            );
         const run = runs.find((r) => pathname === `${base}/${r.id}`);
         return run
            ? Response.json(run)
            : Response.json({ message: "not found" }, { status: 404 });
      },
   });
   return new Rest(`http://localhost:${server.port}`, "env");
}

describe("latestManifestEntries", () => {
   // Newest first, as the store lists them.
   const runs: Run[] = [
      { id: "r3", status: "FAILED" },
      {
         id: "r2",
         status: "MANIFEST_FILE_READY",
         manifest: { entries: { a: 2 } },
      },
      {
         id: "r1",
         status: "MANIFEST_FILE_READY",
         manifest: { entries: { a: 1 } },
      },
   ];

   it("reads the newest ready run's manifest by id when list rows carry none", async () => {
      const rest = serve(runs, false);
      expect(await rest.latestManifestEntries("p")).toEqual({ a: 2 });
   });

   it("reads the same from a server whose list rows still carry manifests", async () => {
      const rest = serve(runs, true);
      expect(await rest.latestManifestEntries("p")).toEqual({ a: 2 });
   });

   it("throws, never returns an empty capture, when no ready run has a manifest", async () => {
      const rest = serve([{ id: "r1", status: "FAILED" }], false);
      await expect(rest.latestManifestEntries("p")).rejects.toThrow(
         "no successful materialization has a manifest",
      );
   });
});
