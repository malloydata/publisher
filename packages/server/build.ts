// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { build } from "bun";
import fs from "fs";
import path from "path";
import {
   bundledPackages,
   consolePackages,
   cycloneDx,
   unexpectedRuntimeLoads,
} from "./bundle_contents";
import { EXTERNALS } from "./externals";

fs.rmSync("./dist", { recursive: true, force: true });
fs.mkdirSync("./dist");

const result = await build({
   // package_load_worker.ts is bundled as a SEPARATE entrypoint so it
   // can be loaded by `new Worker(...)` at runtime. It must NOT be
   // inlined into server.mjs (workers can't share module state with
   // the parent process — they get their own JS realm).
   entrypoints: [
      "./src/boot/server.ts",
      "./src/boot/instrumentation.ts",
      "./src/service/package/load/package_load_worker.ts",
      "./src/service/ingest/dlt_relay.ts",
   ],
   outdir: "./dist",
   target: "node",
   format: "esm",
   external: [...EXTERNALS],
   metafile: true,
});

// `dist/app` is what the server actually serves the SPA from at runtime (see
// ROOT in server.ts) — nothing reads ../app/dist directly. So this copy is
// load-bearing for the shipped image, not a convenience.
//
// The SPA is built by a separate step, which `build:server-only` does not run.
// That does NOT mean its callers don't need the UI: the Dockerfile builds the
// app in its own cache layer and then relies on this copy to place it. Absent a
// bundle we therefore fail loudly by default, so an app build that stops
// happening breaks the build instead of quietly publishing a UI-less server.
//
// SKIP_APP_BUNDLE only declares that absence is acceptable — the harness builds
// on checkouts with no SPA and drives the REST API. Note the flag does not
// suppress the copy: `dist` is wiped above, so skipping whenever it was merely
// requested would strip an already-built SPA out of an existing bundle and leave
// the next `bun run start` serving a UI that 404s for no visible reason.
if (process.env.SKIP_APP_BUNDLE === "1" && !fs.existsSync("../app/dist")) {
   console.log(
      "SKIP_APP_BUNDLE=1 and ../app/dist is absent: building the server without the app bundle",
   );
} else {
   fs.cpSync("../app/dist", "./dist/app", { recursive: true });
}

// Copy hand-authored vanilla-JS runtime served at /sdk/publisher.js.
fs.cpSync("./src/runtime", "./dist/runtime", { recursive: true });

// Ship a default publisher.config.json inside the bundle so that
// `npx @malloy-publisher/server` works with zero args (uses
// DuckDB-only samples). config.ts looks for this file next to
// server.mjs.
//
// IMPORTANT: keep `packages/server/src/default-publisher.config.json`
// in sync with `packages/server/publisher.config.json`. The two files
// have intentionally identical content — the committed one drives the
// dev workflow (`bun run start`, integration tests), the bundled one
// is the fallback for npx users with no config of their own. A drift
// here surfaces as "npx users see different samples than dev users."
fs.copyFileSync(
   "./src/default-publisher.config.json",
   "./dist/default-publisher.config.json",
);

// The packages the built-in `logs` environment serves, beside the bundle,
// where service/logs/builtin_environment.ts looks for them. Each must match
// the logs store this build writes, so it ships with the build.
fs.cpSync("./src/logs-package", "./dist/logs-package", { recursive: true });

// The admin API's spec, shipped beside the bundle (and not under dist/app, which
// the main API serves as static files), so a client of the admin API can check
// its copy against the release it pins.
fs.copyFileSync("../../admin-api-doc.yaml", "./dist/admin-api-doc.yaml");

// Rename ESM outputs to .mjs so both Node and Bun can execute them
const emitted = (candidates: string[]): string => {
   const found = candidates.find((c) => fs.existsSync(c));
   if (!found)
      throw new Error(`build output not found: ${candidates.join(" | ")}`);
   return found;
};
fs.renameSync(
   emitted(["./dist/server.js", "./dist/boot/server.js"]),
   "./dist/server.mjs",
);
fs.renameSync(
   emitted(["./dist/instrumentation.js", "./dist/boot/instrumentation.js"]),
   "./dist/instrumentation.mjs",
);
// Bun emits package_load_worker into its source-relative subdir;
// flatten so package_load_pool.ts's `resolveWorkerScript()` finds it
// as a sibling of server.mjs. The path layout match is intentional —
// keep these two in sync or the worker pool throws at boot (the
// in-process fallback was removed; missing worker = no service).
if (fs.existsSync("./dist/package_load/package_load_worker.js")) {
   fs.renameSync(
      "./dist/package_load/package_load_worker.js",
      "./dist/package_load_worker.mjs",
   );
   try {
      fs.rmdirSync("./dist/package_load");
   } catch {
      /* directory may be non-empty if Bun produced sourcemaps; leave it */
   }
} else if (
   fs.existsSync("./dist/service/package/load/package_load_worker.js")
) {
   fs.renameSync(
      "./dist/service/package/load/package_load_worker.js",
      "./dist/package_load_worker.mjs",
   );
   for (const d of ["package/load", "package", ""]) {
      try {
         fs.rmdirSync(`./dist/service/${d}`.replace(/\/$/, ""));
      } catch {
         /* non-empty: leave it */
      }
   }
} else if (fs.existsSync("./dist/package_load_worker.js")) {
   fs.renameSync(
      "./dist/package_load_worker.js",
      "./dist/package_load_worker.mjs",
   );
}

// A path contract: a host's build runner sets sync.command to bun /publisher/packages/server/dist/dlt_relay.mjs, so move it only with them.
fs.renameSync("./dist/service/ingest/dlt_relay.js", "./dist/dlt_relay.mjs");
for (const dir of ["./dist/service/ingest", "./dist/service"]) {
   try {
      fs.rmdirSync(dir);
   } catch {
      /* the directory may hold sourcemaps; leave it */
   }
}

// Add shebang to server.mjs for npx/bunx compatibility
const serverJsPath = "./dist/server.mjs";
const serverJsContent = fs.readFileSync(serverJsPath, "utf8");
const shebangContent = "#!/usr/bin/env node\n" + serverJsContent;
fs.writeFileSync(serverJsPath, shebangContent);

// Make the file executable
fs.chmodSync(serverJsPath, "755");

// The conformance harness's unguarded test seam must never ship. The import
// ratchet (src/import_direction.spec.ts) and the name scan
// (src/service/connections/connection_type.spec.ts) catch an import of it; this catches
// any reach the scans cannot see, computed access included, because a bundle
// that keeps the export keeps its name. It runs last, once the outputs carry
// their final .mjs names.
//
// The same scan holds the image to its contract: it installs only EXTERNALS, so
// a bundle that loads any other package at run time would fail in production.
for (const file of fs.readdirSync("./dist")) {
   if (!file.endsWith(".mjs")) continue;
   const code = fs.readFileSync(`./dist/${file}`, "utf8");
   if (code.includes("recordConnectionsAsForConformanceHarness")) {
      throw new Error(
         `dist/${file} contains recordConnectionsAsForConformanceHarness, a test seam only the conformance harness may reach`,
      );
   }
   const { loads, named, baked } = unexpectedRuntimeLoads(code, EXTERNALS);
   const problems = [
      named.length > 0
         ? `dist/${file} loads ${named.join(", ")} at run time, but ${named.length === 1 ? "it is" : "they are"} not external: bundle it, or add it to externals.ts (the image installs only externals)`
         : "",
      ...baked.map(
         ({ name, path, literal }) =>
            `dist/${file} holds the absolute path "${literal}", which reads ${name}. The package is bundled, so the image does not install it: if the path is never read at run time, add "${path}" to PATH_LOADS_NOT_SHIPPED in bundle_contents.ts with the reason`,
      ),
   ].filter(Boolean);
   if (problems.length > 0) throw new Error(problems.join("\n"));
   // The canary trips if Bun's __require helper stops being a createRequire binding: render is reached only through it.
   if (
      file === "server.mjs" &&
      !["@malloydata/malloy", "@malloydata/render"].every((name) =>
         loads.includes(name),
      )
   ) {
      throw new Error(
         "the runtime-load scan missed loads server.mjs is known to make (malloy, render); Bun's output format may have changed",
      );
   }
}

// Scanners read only node_modules, so this file is how they see the code compiled into
// server.mjs (exact, from the metafile) and the Console (its dependency closure, a superset
// that includes code the Console build tree-shakes). A build without dist/app has no Console.
const sbomParts: [string, { name: string; version: string }[], string[]][] = [
   [
      "server bundle",
      bundledPackages(
         Object.keys(result.metafile?.inputs ?? {}),
         process.cwd(),
      ),
      ["express"],
   ],
];
if (fs.existsSync("./dist/app")) {
   sbomParts.push([
      "Console",
      consolePackages({
         appDir: path.resolve("../app"),
         sdkDir: path.resolve("../sdk"),
      }),
      ["react", "shiki"],
   ]);
}
for (const [part, packages, canaries] of sbomParts) {
   for (const name of canaries) {
      if (!packages.some((pkg) => pkg.name === name)) {
         throw new Error(
            `the SBOM is missing ${name}, which ships in the ${part}; Bun's metafile or the Console's dependencies may have changed`,
         );
      }
   }
}
fs.writeFileSync(
   "./dist/bundled-packages.cdx.json",
   JSON.stringify(cycloneDx(sbomParts.flatMap(([, packages]) => packages))),
);
