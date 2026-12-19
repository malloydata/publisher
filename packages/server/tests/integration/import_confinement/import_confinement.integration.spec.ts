// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

/**
 * A package's model reads its own package's files and nothing else. An
 * `import` that leaves the package root (its version root, for a versioned
 * package), by `../`, by an absolute path or through a symlink, is refused
 * with one fixed message that names no path and reads the same whether or not
 * the target exists, so it is neither a read of another package's model nor a
 * probe of the server's disk. Checked over HTTP on every read path a model
 * compile takes: the load, a reload, `/compile` at each scope, and MCP's
 * `compile_model`.
 *
 * A published version holds no link: publishing makes its tree plain
 * (`normalizePackageTree`), copying a link that resolves inside the package
 * and removing one that leads out, dangles or loops. So an author's link out
 * never reaches a published version at all; what such a version answers is
 * what the package answers without that file, alike whatever the link led
 * to. The refusal of a live link is still checked where links remain: a link
 * planted in a served version's directory (`/compile` at file and package
 * scope, MCP `compile_model`), and a package installed in place, unversioned,
 * as an earlier release left it (its load and its reload).
 */

import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs";
import http from "http";
import os from "os";
import path from "path";
import { RestE2EEnv, startRestE2E } from "../../harness/rest_e2e";
import {
   parseEnvironmentName,
   parsePackageName,
} from "../../../src/service/identity";
import { writePackageFiles } from "../../../src/test_helpers/temp_package";
import {
   linkTextKeptVerbatim,
   slashed,
} from "../../../src/test_helpers/link_text";
import { IMPORT_OUTSIDE_PACKAGE_MESSAGE } from "../../../src/utils";
import { pollFor, TERMINAL_STATUSES } from "../materialization/polling";

const ENV_NAME = "import-confinement-env";

let env: (RestE2EEnv & { stop(): Promise<void> }) | undefined;
let baseUrl = "";
let root = "";
let mcpServer: http.Server | undefined;
let mcpClient: Client | undefined;

const SECRET = `source: secret is duckdb.sql("SELECT 7 AS answer")\n`;
const BASE = `source: numbers is duckdb.sql("SELECT 1 AS answer")\n`;
/** The version a package here declares, so a publish serves it from `<env>/<pkg>/1.0.0`. */
const VERSION = "1.0.0";

/** A package folder under the suite's temp root, with `files`. */
function writePackage(
   folder: string,
   files: Record<string, string>,
   manifest: Record<string, unknown> = { name: folder, version: VERSION },
): string {
   const dir = path.join(root, folder);
   fs.rmSync(dir, { recursive: true, force: true });
   writePackageFiles(dir, files, { manifest });
   return dir;
}

const api = (sub: string) =>
   `${baseUrl}/api/v0/environments/${ENV_NAME}/packages${sub}`;

/** Publish `location` as `name`: the status, and the body as text. */
async function publishing(
   name: string,
   location: string,
): Promise<{ status: number; text: string }> {
   const res = await fetch(api(""), {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ name, location }),
   });
   return { status: res.status, text: await res.text() };
}

async function publish(name: string, location: string): Promise<number> {
   return (await publishing(name, location)).status;
}

/** A publish refused because a model's import left the package. */
function expectRefusedImport(refused: { status: number; text: string }) {
   expect(refused.status).toBe(424);
   expect(refused.text).toContain(IMPORT_OUTSIDE_PACKAGE_MESSAGE);
   expect(refused.text).not.toContain("SELECT 7");
}

/** The package's served directory, as the server holds it. */
async function packagePath(name: string): Promise<string> {
   const { bootMainServer } = await import("../../harness/main_server");
   const { environmentStore } = await bootMainServer();
   const environment = await environmentStore.getEnvironment(
      parseEnvironmentName(ENV_NAME),
   );
   return (
      await environment.getPackage(parsePackageName(name))
   ).getPackagePath();
}

/** The environment's directory, as the server holds it. */
async function envPathOf(): Promise<string> {
   const { bootMainServer } = await import("../../harness/main_server");
   const { environmentStore } = await bootMainServer();
   return (
      await environmentStore.getEnvironment(parseEnvironmentName(ENV_NAME))
   ).getEnvironmentPath();
}

type Warning = { code?: string; subject?: string; message?: string };

/**
 * The warnings a 200 publish of `name` answered with (`publishText`), then
 * those its package resource reads back, as one string with `name` masked:
 * what a publisher learns about the files the publish removed. Each part
 * holds only its `code`, `subject` and `message`, sorted.
 */
async function warningsOf(name: string, publishText: string): Promise<string> {
   const pick = (list: Warning[] | undefined) =>
      (list ?? [])
         .map((w) => JSON.stringify([w.code, w.subject, w.message]))
         .sort();
   const published = JSON.parse(publishText) as { warnings?: Warning[] };
   const resource = (await (await fetch(api(`/${name}`))).json()) as {
      warnings?: Warning[];
   };
   return JSON.stringify({
      publish: pick(published.warnings),
      package: pick(resource.warnings),
   }).replaceAll(name, "<pkg>");
}

/** `warnings` reports `file` removed at publish, as every removed link is. */
function expectDropped(warnings: string, file: string) {
   expect(warnings).toContain("package-link-dropped");
   expect(warnings).toContain(
      `${file} was removed when this version was published: it is a link that leads to no file or directory in the package.`,
   );
}

/**
 * Install `location` as `name` in place, with no versions, as an earlier
 * release with versioning off left a package: a publish today makes a
 * version, so the environment installs it directly. A reload fetches it from
 * `location` again.
 */
async function installUnversioned(
   name: string,
   location: string,
): Promise<void> {
   const { bootMainServer } = await import("../../harness/main_server");
   const { environmentStore } = await bootMainServer();
   const environment = await environmentStore.getEnvironment(
      parseEnvironmentName(ENV_NAME),
   );
   await environment.installPackage(
      name,
      (staging) => fs.promises.cp(location, staging, { recursive: true }),
      { update: { location } },
   );
}

async function answerOf(pkg: string, model: string, query: string) {
   const res = await fetch(api(`/${pkg}/models/${model}/query`), {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query, compactJson: true }),
   });
   const body = (await res.json()) as { result?: string };
   expect(res.status).toBe(200);
   return (JSON.parse(body.result!) as { answer: number }[])[0].answer;
}

async function compile(
   pkg: string,
   model: string,
   body: Record<string, unknown>,
): Promise<string> {
   const res = await fetch(api(`/${pkg}/models/${model}/compile`), {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(body),
   });
   return `${res.status} ${await res.text()}`;
}

/**
 * Plant `links` (package-relative path, link text, type) in `pkg`'s served
 * directory, as if put there after the publish, run `/compile` of `model`
 * with `body`, and take them out again. The answer, with `pkg` masked.
 */
async function plantedCompile(
   pkg: string,
   links: [string, string, "file" | "dir"][],
   model: string,
   body: Record<string, unknown>,
): Promise<string> {
   const served = await packagePath(pkg);
   const made: string[] = [];
   try {
      for (const [at, text, type] of links) {
         const link = path.join(served, at);
         fs.mkdirSync(path.dirname(link), { recursive: true });
         fs.symlinkSync(text, link, type);
         made.push(link);
      }
      return (await compile(pkg, model, body)).replaceAll(pkg, "<pkg>");
   } finally {
      for (const link of made.reverse()) fs.rmSync(link);
   }
}

/** `text` with every spelling of `paths` taken out, to compare two refusals. */
function withoutPaths(text: string, ...paths: string[]): string {
   let out = text;
   for (const p of paths) {
      for (const spelling of [p, encodeURI(p), JSON.stringify(p).slice(1, -1)])
         out = out.replaceAll(spelling, "<path>");
   }
   return out;
}

beforeAll(async () => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "import-confinement-")),
   );
   env = await startRestE2E();
   baseUrl = env.baseUrl;
   const created = await fetch(`${baseUrl}/api/v0/environments`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ name: ENV_NAME, packages: [], connections: [] }),
   });
   expect(created.status).toBeLessThan(300);

   const { bootMainServer } = await import("../../harness/main_server");
   const { mcp } = await bootMainServer();
   if (!mcp) throw new Error("the MCP app is not mounted");
   mcpServer = await new Promise<http.Server>((resolve) => {
      const srv = http
         .createServer(mcp)
         .listen(0, "127.0.0.1", () => resolve(srv));
   });
   const { port } = mcpServer.address() as { port: number };
   mcpClient = new Client({ name: "import-confinement", version: "1.0.0" });
   await mcpClient.connect(
      new StreamableHTTPClientTransport(
         new URL(`http://127.0.0.1:${port}/mcp`),
      ),
   );
}, 180_000);

afterAll(async () => {
   await mcpClient?.close().catch(() => undefined);
   mcpServer?.closeAllConnections?.();
   await new Promise<void>((r) =>
      mcpServer ? mcpServer.close(() => r()) : r(),
   );
   await fetch(`${baseUrl}/api/v0/environments/${ENV_NAME}`, {
      method: "DELETE",
   }).catch(() => undefined);
   await env?.stop();
   fs.rmSync(root, { recursive: true, force: true });
});

describe("a sibling package", () => {
   beforeAll(async () => {
      expect(
         await publish(
            "sibling",
            writePackage("sibling", { "x.malloy": SECRET }),
         ),
      ).toBe(200);
      expect(
         await publish(
            "escaper",
            writePackage("escaper", {
               "ok.malloy": BASE,
               "models/a.malloy": BASE,
               "models/sub/b.malloy": `import "../a.malloy"\nsource: b is numbers\n`,
            }),
         ),
      ).toBe(200);
   }, 120_000);

   it("refuses a ../ into the sibling package at load", async () => {
      expectRefusedImport(
         await publishing(
            "escaper2",
            writePackage("escaper2", {
               "index.malloy": `import "../sibling/x.malloy"\nsource: s is secret\n`,
            }),
         ),
      );
   });

   it("still serves the sibling package itself", async () => {
      expect(
         await answerOf(
            "sibling",
            "x.malloy",
            "run: secret -> { select: answer }",
         ),
      ).toBe(7);
   });

   it("still serves a ../ between the package's own subdirectories", async () => {
      expect(
         await answerOf(
            "escaper",
            "models/sub/b.malloy",
            "run: b -> { select: answer }",
         ),
      ).toBe(1);
   });

   it("refuses the escape at /compile scope file and package, and on MCP compile_model", async () => {
      const escape = `import "../sibling/x.malloy"\nsource: s is secret\n`;
      for (const scope of ["file", "package"]) {
         const text = await compile("escaper", "ok.malloy", {
            source: escape,
            scope,
         });
         expect(text).toContain(IMPORT_OUTSIDE_PACKAGE_MESSAGE);
      }
      const result = (await mcpClient!.callTool({
         name: "compile_model",
         arguments: {
            environmentName: ENV_NAME,
            packageName: "escaper",
            modelPath: "ok.malloy",
            source: escape,
            scope: "file",
         },
      })) as { content: { text: string }[] };
      expect(JSON.stringify(result.content)).toContain(
         IMPORT_OUTSIDE_PACKAGE_MESSAGE,
      );
   });

   it("still compiles append text over a model whose import stays inside (the virtual file is served)", async () => {
      const text = await compile("escaper", "models/sub/b.malloy", {
         source: "query: q is b -> { select: answer }",
         scope: "append",
      });
      expect(text).toStartWith("200");
      expect(text).not.toContain(IMPORT_OUTSIDE_PACKAGE_MESSAGE);
   });

   it("refuses an absolute path identically whether or not the target exists", async () => {
      const there = path.join(root, "sibling", "x.malloy");
      // Spelled with as many characters, so the problem ranges agree too.
      const absent = path.join(root, "sibling", "y.malloy");
      const texts: string[] = [];
      for (const target of [there, absent]) {
         const text = await compile("escaper", "ok.malloy", {
            source: `import "${target}"\nsource: s is secret\n`,
            scope: "file",
         });
         expect(text).toContain(IMPORT_OUTSIDE_PACKAGE_MESSAGE);
         expect(text).not.toContain("ENOENT");
         // Both spellings masked, and the names (as long as each other) too:
         // a Windows answer spells the path its own way.
         texts.push(
            withoutPaths(text, there, absent).replace(/[xy]\.malloy/g, "<f>"),
         );
      }
      expect(texts[0]).toBe(texts[1]);
   });

   it("refuses a symlink inside the served package that leads out of it", async () => {
      const served = await packagePath("escaper");
      const link = path.join(served, "link");
      fs.symlinkSync(path.join(root, "sibling"), link);
      try {
         for (const scope of ["file", "package"]) {
            const text = await compile("escaper", "ok.malloy", {
               source: `import "link/x.malloy"\nsource: s is secret\n`,
               scope,
            });
            expect(text).toContain(IMPORT_OUTSIDE_PACKAGE_MESSAGE);
            expect(text).not.toContain("SELECT 7");
         }
      } finally {
         fs.rmSync(link);
      }
   });
   it("refuses the escape when a reload fetches a package an earlier release installed from a location, and keeps serving the model compiled before it", async () => {
      // A reload of such a package fetches it from its location again, so a
      // file added there since is read, and confined, on that fetch.
      const location = writePackage("legacy", { "ok.malloy": BASE });
      await installUnversioned("legacy", location);
      // An unversioned sibling installed beside it, so the escaping import
      // names a file that exists: a refusal is confinement, not ENOENT.
      await installUnversioned(
         "legacy-secret",
         writePackage("legacy-secret", { "x.malloy": SECRET }),
      );
      const target = path.join(
         path.dirname(await packagePath("legacy")),
         "legacy-secret",
         "x.malloy",
      );
      expect(fs.readFileSync(target, "utf8")).toContain("SELECT 7");
      expect(
         await answerOf(
            "legacy",
            "ok.malloy",
            "run: numbers -> { select: answer }",
         ),
      ).toBe(1);
      fs.writeFileSync(
         path.join(location, "late.malloy"),
         `import "../legacy-secret/x.malloy"\nsource: s is secret\n`,
      );
      const res = await fetch(api(`/legacy?reload=true`));
      expectRefusedImport({ status: res.status, text: await res.text() });
      expect(
         await answerOf(
            "legacy",
            "ok.malloy",
            "run: numbers -> { select: answer }",
         ),
      ).toBe(1);
   });
   it("refuses an import through a link out at load, installed in place, alike whether the target exists", async () => {
      // Unversioned, the link is kept, so the load meets it.
      const outside = path.join(root, "loadout");
      fs.mkdirSync(outside, { recursive: true });
      fs.writeFileSync(path.join(outside, "there.malloy"), SECRET);
      const texts: string[] = [];
      for (const [folder, target] of [
         ["ldlkp", "there.malloy"],
         ["ldlka", "thera.malloy"],
      ]) {
         const dir = writePackage(folder, {
            "ok.malloy": BASE,
            "m.malloy": 'import "probe.malloy"\nsource: s is secret\n',
         });
         fs.symlinkSync(
            path.join(outside, target),
            path.join(dir, "probe.malloy"),
            "file",
         );
         let message = "";
         try {
            await installUnversioned(folder, dir);
         } catch (err) {
            message = err instanceof Error ? err.message : String(err);
         }
         expect(message).toContain(IMPORT_OUTSIDE_PACKAGE_MESSAGE);
         expect(message).not.toContain("SELECT 7");
         expect(message).not.toContain(outside);
         texts.push(message.replaceAll(folder, "<pkg>"));
      }
      expect(texts[0]).toBe(texts[1]);
   });

   it("refuses an import through a link out on a reload of a package installed in place, alike whether the target exists, and keeps serving", async () => {
      const outside = path.join(root, "reloadout");
      fs.mkdirSync(outside, { recursive: true });
      fs.writeFileSync(path.join(outside, "there.malloy"), SECRET);
      const texts: string[] = [];
      for (const [folder, target] of [
         ["rllkp", "there.malloy"],
         ["rllka", "thera.malloy"],
      ]) {
         const location = writePackage(folder, { "ok.malloy": BASE });
         await installUnversioned(folder, location);
         // Added at the location since, so the reload's fetch reads it.
         fs.symlinkSync(
            path.join(outside, target),
            path.join(location, "probe.malloy"),
            "file",
         );
         fs.writeFileSync(
            path.join(location, "late.malloy"),
            'import "probe.malloy"\nsource: s is secret\n',
         );
         const res = await fetch(api(`/${folder}?reload=true`));
         const refused = { status: res.status, text: await res.text() };
         expectRefusedImport(refused);
         expect(refused.text).not.toContain(outside);
         texts.push(
            `${refused.status} ${refused.text.replaceAll(folder, "<pkg>")}`,
         );
         expect(
            await answerOf(
               folder,
               "ok.malloy",
               "run: numbers -> { select: answer }",
            ),
         ).toBe(1);
      }
      expect(texts[0]).toBe(texts[1]);
   });
});

describe("beside the version root", () => {
   it("refuses a ../ out of the version root into the package's own directory", async () => {
      const v1 = writePackage(
         "versioned",
         { "ok.malloy": BASE },
         { name: "versioned", version: "1.0.0" },
      );
      expect(await publish("versioned", v1)).toBe(200);
      // publisher_data/<env>/versioned/q/x.malloy, beside the version root.
      const versionRoot = await packagePath("versioned");
      const beside = path.join(path.dirname(versionRoot), "q");
      fs.mkdirSync(beside, { recursive: true });
      fs.writeFileSync(path.join(beside, "x.malloy"), SECRET);

      const v2 = writePackage(
         "versioned",
         {
            "ok.malloy": BASE,
            "index.malloy": `import "../q/x.malloy"\nsource: s is secret\n`,
         },
         { name: "versioned", version: "1.0.1" },
      );
      expectRefusedImport(await publishing("versioned", v2));
      // The published version still serves.
      expect(
         await answerOf(
            "versioned",
            "ok.malloy",
            "run: numbers -> { select: answer }",
         ),
      ).toBe(1);
   }, 120_000);
});

describe("an absolute link beside the version root, with no ..", () => {
   // <env>/<pkg>/1.0.0 is served; version 2.0.0 links into it (a target that
   // exists) or into <env>/<pkg>/0.9.0 (one that does not). The text has no
   // `..`, so it is the same on POSIX and Windows, and it never leaves the
   // package's own directory. Publishing removes it, since it leads out of
   // the version being published, so 2.0.0 serves as if it were never there.
   // Planted afterwards in the served 2.0.0 root, a live link is refused:
   // confinement is the version root. Alike for either target.
   let envPath = "";
   beforeAll(async () => {
      const { bootMainServer } = await import("../../harness/main_server");
      const { environmentStore } = await bootMainServer();
      envPath = (
         await environmentStore.getEnvironment(parseEnvironmentName(ENV_NAME))
      ).getEnvironmentPath();
   });

   /**
    * For each target, publish `<tag><p|a>` at 1.0.0 with secret content,
    * then at 2.0.0 with `link` a link to `<env>/<pkg>/<which>/<rest>`, and
    * whatever `make` adds. Returns the 2.0.0 publish's answer per target,
    * masked: its refusal, or for a served version the warnings it was
    * published with (the link was removed, so it is absent from the served
    * directory) and what `served` reads from it.
    */
   async function beside(
      tag: string,
      rest: string,
      link: string,
      make?: (dir: string) => void,
      served?: (folder: string, target: string) => Promise<string>,
   ): Promise<string[]> {
      const answers: string[] = [];
      for (const which of ["1.0.0", "0.9.0"]) {
         const folder = `${tag}${which === "1.0.0" ? "p" : "a"}`;
         expect(
            await publish(
               folder,
               writePackage(folder, {
                  "ok.malloy": BASE,
                  "lib/real.malloy": SECRET,
                  "secret.csv": "secretcolumn\n7\n",
                  "web/index.html": "<p>SECRETBESIDE</p>",
               }),
            ),
         ).toBe(200);
         const target = path.join(envPath, folder, which, rest);
         expect(target).not.toContain("..");
         expect(fs.existsSync(target)).toBe(which === "1.0.0");
         const dir = writePackage(
            folder,
            { "ok.malloy": BASE, "own.csv": "owncolumn\n1\n" },
            { name: folder, version: "2.0.0" },
         );
         // Typed, for Windows, where a link to nothing cannot tell.
         const type = path.extname(rest) === "" ? "dir" : "file";
         fs.symlinkSync(target, path.join(dir, link), type);
         make?.(dir);
         const res = await publishing(folder, dir);
         expect(res.text).not.toContain("SELECT 7");
         expect(res.text).not.toContain(envPath);
         let answer = `${res.status} ${res.text}`;
         // A served version is compared by its warnings and what it serves
         // (its own body carries a revision id); a refused one by its refusal.
         if (res.status === 200) {
            expect(
               fs.existsSync(path.join(await packagePath(folder), link)),
            ).toBe(false);
            const warnings = await warningsOf(folder, res.text);
            expectDropped(warnings, link);
            answer = `200 ${warnings} || ${served ? await served(folder, target) : ""}`;
         }
         answers.push(
            answer.replaceAll(folder, "<pkg>").replaceAll(which, "<which>"),
         );
      }
      expect(answers[0]).toBe(answers[1]);
      return answers;
   }

   it("drops the link at publish, so an import through it reads nothing outside", async () => {
      const answers = await beside(
         "vbi",
         "lib/real.malloy",
         "probe.malloy",
         (dir) => {
            fs.writeFileSync(
               path.join(dir, "m.malloy"),
               'import "probe.malloy"\nsource: s is secret\n',
            );
         },
      );
      // The import names a file the version does not hold.
      expect(answers[0]).toStartWith("424");
      expect(answers[0]).not.toContain(IMPORT_OUTSIDE_PACKAGE_MESSAGE);
   }, 120_000);

   it("refuses an import through the link planted in the served version, on every compile surface", async () => {
      const answers = await beside(
         "vbl",
         "lib/real.malloy",
         "probe.malloy",
         undefined,
         async (folder, target) => {
            const link = path.join(await packagePath(folder), "probe.malloy");
            fs.symlinkSync(target, link, "file");
            const source = 'import "probe.malloy"\nsource: s is secret\n';
            try {
               const texts: string[] = [];
               for (const scope of ["file", "package"]) {
                  const text = await compile(folder, "ok.malloy", {
                     source,
                     scope,
                  });
                  expect(text).toContain(IMPORT_OUTSIDE_PACKAGE_MESSAGE);
                  texts.push(text);
               }
               const result = (await mcpClient!.callTool({
                  name: "compile_model",
                  arguments: {
                     environmentName: ENV_NAME,
                     packageName: folder,
                     modelPath: "ok.malloy",
                     source,
                     scope: "file",
                  },
               })) as { content: { text: string }[] };
               const mcpText = JSON.stringify(result.content);
               expect(mcpText).toContain(IMPORT_OUTSIDE_PACKAGE_MESSAGE);
               texts.push(mcpText);
               return texts.join(" | ");
            } finally {
               fs.rmSync(link);
            }
         },
      );
      expect(answers[0]).not.toContain("SELECT 7");
   }, 120_000);

   it("drops a model file that is the link, and serves the rest", async () => {
      const answers = await beside(
         "vbm",
         "lib/real.malloy",
         "x.malloy",
         undefined,
         async (folder) => await (await fetch(api(`/${folder}/models`))).text(),
      );
      expect(answers[0]).toStartWith("200");
      expect(answers[0]).toContain("ok.malloy");
   }, 120_000);

   it("drops a data file that is the link, and lists none", async () => {
      const answers = await beside(
         "vbd",
         "secret.csv",
         "d.csv",
         undefined,
         async (folder) =>
            await (await fetch(api(`/${folder}/databases`))).text(),
      );
      expect(answers[0]).toStartWith("200");
      const listed = answers[0].split(" || ")[1];
      expect(listed).toContain("own.csv");
      expect(listed).not.toContain("d.csv");
      expect(answers[0]).not.toContain("secretcolumn");
   }, 120_000);

   it("serves and lists nothing from a public/ that is the link", async () => {
      const answers = await beside(
         "vbp",
         "web",
         "public",
         undefined,
         async (folder) => {
            const res = await fetch(
               `${baseUrl}/environments/${ENV_NAME}/packages/${folder}/index.html`,
            );
            const list = await (
               await fetch(api(`/${folder}/data-apps`))
            ).text();
            return `${res.status} ${await res.text()} | ${list}`;
         },
      );
      // Published without a public/: no page, and no data app listed.
      expect(answers[0].split(" || ")[1]).toStartWith("404 ");
      expect(answers[0]).toEndWith(" | []");
      expect(answers[0]).not.toContain("SECRETBESIDE");
   }, 120_000);
});

describe("generated companions", () => {
   it("builds and serves a #(materialize) source imported across the package's directories", async () => {
      // The generated build source and the served copy are virtual files
      // compiled beside the author's: they must still read the author's
      // files, through a ../ that stays inside.
      expect(
         await publish(
            "built",
            writePackage("built", {
               "models/orders.malloy":
                  '#(materialize) name="confined_orders"\n' +
                  `source: orders is duckdb.sql("SELECT 1 AS id, 5 AS answer") extend { primary_key: id }\n`,
               "models/sub/rollup.malloy": `import "../orders.malloy"\nsource: rollup is orders\n`,
            }),
         ),
      ).toBe(200);
      const plan = (await (await fetch(api("/built/build-plan"))).json()) as {
         sources?: Record<string, { name?: string }>;
      };
      expect(Object.values(plan.sources ?? {}).map((s) => s.name)).toEqual([
         "orders",
      ]);

      const created = (await (
         await fetch(api("/built/materializations"), {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: "{}",
         })
      ).json()) as { id: string };
      const run = await pollFor(
         async () =>
            (await (
               await fetch(api(`/built/materializations/${created.id}`))
            ).json()) as { status: string; error?: string | null },
         (m) => TERMINAL_STATUSES.includes(m.status),
         "the build did not settle",
         120_000,
      );
      expect(run.error ?? null).toBeNull();
      expect(run.status).toBe("MANIFEST_FILE_READY");

      // Served from a model one directory down, which reads it through ../.
      const res = await fetch(
         api("/built/models/models/sub/rollup.malloy/query"),
         {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({
               query: "run: orders -> { select: answer }",
               compactJson: true,
            }),
         },
      );
      const body = (await res.json()) as {
         result: string;
         path?: { servedBy?: { kind?: string } };
      };
      expect(res.status).toBe(200);
      expect((JSON.parse(body.result) as { answer: number }[])[0].answer).toBe(
         5,
      );
      expect(body.path?.servedBy?.kind).toBe("materialized");
   }, 180_000);
});

describe("a model or notebook file that is itself a link out of the package", () => {
   // Publishing removes the link, so the version serves without it, alike
   // whatever the link led to. Installed in place, unversioned, the link is
   // kept, and the load refuses it with the import refusal.
   const MARKER = "TOPSECRET-NOTEBOOK-TEXT";
   let secrets = "";
   beforeAll(() => {
      secrets = path.join(root, "secrets");
      fs.mkdirSync(secrets, { recursive: true });
      fs.writeFileSync(
         path.join(secrets, "notes.malloynb"),
         `>>>markdown\n# ${MARKER}\n>>>malloy\n${SECRET}`,
      );
      fs.writeFileSync(path.join(secrets, "model.malloy"), SECRET);
      fs.mkdirSync(path.join(secrets, "dir.malloy"), { recursive: true });
   });

   /** A package of `ok.malloy` and `link`, a symlink to `target`. */
   function linkedPackage(folder: string, link: string, target: string) {
      const dir = writePackage(folder, { "ok.malloy": BASE });
      fs.symlinkSync(target, path.join(dir, link));
      return dir;
   }

   /**
    * Publish `folder` with `link` to `target`: it is published without the
    * link, with a warning that says so. Returns those warnings and what it
    * serves, from `listing`, masked.
    */
   async function publishedWithout(
      folder: string,
      link: string,
      target: string,
      listing: string,
   ): Promise<string> {
      const res = await publishing(folder, linkedPackage(folder, link, target));
      expect(res.status).toBe(200);
      expect(res.text).not.toContain("SELECT 7");
      expect(res.text).not.toContain(MARKER);
      expect(fs.existsSync(path.join(await packagePath(folder), link))).toBe(
         false,
      );
      const warnings = await warningsOf(folder, res.text);
      expectDropped(warnings, link);
      expect(warnings).not.toContain(MARKER);
      expect(warnings).not.toContain(secrets);
      const listed = await (await fetch(api(`/${folder}/${listing}`))).text();
      expect(listed).not.toContain(MARKER);
      expect(listed).not.toContain("SELECT 7");
      expect(listed).not.toContain(link);
      return `${warnings} || ${listed.replaceAll(folder, "<pkg>")}`;
   }

   it("drops a notebook that links out, leaking none of its text", async () => {
      await publishedWithout(
         "nblink",
         "leak.malloynb",
         path.join(secrets, "notes.malloynb"),
         "reports",
      );
   });

   it("drops a dangling notebook link out exactly as one whose target exists", async () => {
      // `nopes` is spelled with as many characters as `notes`.
      const texts: string[] = [];
      for (const [folder, target] of [
         ["nbone1", "notes.malloynb"],
         ["nbone2", "nopes.malloynb"],
      ]) {
         texts.push(
            await publishedWithout(
               folder,
               "leak.malloynb",
               path.join(secrets, target),
               "reports",
            ),
         );
      }
      expect(texts[0]).toBe(texts[1]);
   });

   it("drops a .malloy model that links out, alike for a file, nothing and a directory", async () => {
      const texts: string[] = [];
      for (const [folder, target] of [
         ["mlink", "model.malloy"],
         ["mlinx", "mod3l.malloy"],
         ["mlinz", "dir.malloy"],
      ]) {
         texts.push(
            await publishedWithout(
               folder,
               "leak.malloy",
               path.join(secrets, target),
               "models",
            ),
         );
      }
      expect(texts[0]).toContain("ok.malloy");
      expect(new Set(texts).size).toBe(1);
   });

   it("refuses a .malloy model that links out with the import refusal, not a 500, when installed in place", async () => {
      // Unversioned, the link is kept, so the load meets it: refused, alike
      // for a file, nothing and a directory.
      const texts: string[] = [];
      for (const [folder, target] of [
         ["ulink", "model.malloy"],
         ["ulinx", "mod3l.malloy"],
         ["ulinz", "dir.malloy"],
      ]) {
         let message = "";
         try {
            await installUnversioned(
               folder,
               linkedPackage(folder, "leak.malloy", path.join(secrets, target)),
            );
         } catch (err) {
            message = err instanceof Error ? err.message : String(err);
         }
         expect(message).toContain(IMPORT_OUTSIDE_PACKAGE_MESSAGE);
         expect(message).not.toContain("SELECT 7");
         texts.push(message.replaceAll(folder, "<pkg>"));
      }
      expect(new Set(texts).size).toBe(1);
   });

   it("drops a directory link out under a name that is not a model, as one with a link to nothing", async () => {
      fs.mkdirSync(path.join(secrets, "adir"), { recursive: true });
      const texts: string[] = [];
      for (const [folder, target] of [
         ["dlink1", path.join(secrets, "adir")],
         ["dlink2", path.join(secrets, "nope")],
      ]) {
         texts.push(await publishedWithout(folder, "lib", target, "models"));
      }
      expect(texts[0]).toBe(texts[1]);
   });

   it("loads a package installed in place with a directory link out under a name that is not a model, as one with a link to nothing", async () => {
      // Unversioned, the link is kept: nothing reads it, so both load.
      fs.mkdirSync(path.join(secrets, "adir"), { recursive: true });
      const texts: string[] = [];
      for (const [folder, target] of [
         ["ulnk1", path.join(secrets, "adir")],
         ["ulnk2", path.join(secrets, "nope")],
      ]) {
         await installUnversioned(folder, linkedPackage(folder, "lib", target));
         expect(
            fs
               .lstatSync(path.join(await packagePath(folder), "lib"))
               .isSymbolicLink(),
         ).toBe(true);
         texts.push(
            (await (await fetch(api(`/${folder}/models`))).text()).replaceAll(
               folder,
               "<pkg>",
            ),
         );
      }
      expect(texts[0]).toContain("ok.malloy");
      expect(texts[0]).toBe(texts[1]);
   });
});

describe("publisher.json that is a link out of the package", () => {
   const MARKER = "TOPSECRET-MANIFEST";
   let outside = "";
   beforeAll(() => {
      outside = path.join(root, "manifests");
      fs.mkdirSync(path.join(outside, "dir"), { recursive: true });
      fs.writeFileSync(
         path.join(outside, "array.json"),
         JSON.stringify([MARKER, MARKER]),
      );
      fs.writeFileSync(
         path.join(outside, "objct.json"),
         JSON.stringify({ name: "x", description: MARKER }),
      );
      fs.writeFileSync(
         path.join(outside, "dened.json"),
         JSON.stringify({ name: "x", description: MARKER }),
      );
      fs.chmodSync(path.join(outside, "dened.json"), 0);
   });
   afterAll(() => {
      fs.chmodSync(path.join(outside, "dened.json"), 0o644);
   });

   /** A package whose publisher.json is a link to `target`. */
   function linkedManifest(folder: string, target: string): string {
      const dir = writePackage(folder, { "ok.malloy": BASE });
      fs.rmSync(path.join(dir, "publisher.json"));
      fs.symlinkSync(target, path.join(dir, "publisher.json"));
      return dir;
   }

   it("refuses every one identically, naming none of what it leads to", async () => {
      // Package names and targets of one length, so the answers can match.
      const cases: [string, string][] = [
         ["pjarr", path.join(outside, "array.json")],
         ["pjobj", path.join(outside, "objct.json")],
         ["pjmis", path.join(outside, "absnt.json")],
         ["pjdir", path.join(outside, "dir")],
         ["pjden", path.join(outside, "dened.json")],
      ];
      const answers: string[] = [];
      for (const [folder, target] of cases) {
         const refused = await publishing(
            folder,
            linkedManifest(folder, target),
         );
         expect(refused.status).toBeGreaterThanOrEqual(400);
         expect(refused.text).not.toContain(MARKER);
         answers.push(
            `${refused.status} ${refused.text.replaceAll(folder, "<pkg>")}`,
         );
      }
      expect(new Set(answers).size).toBe(1);
      // The server's own path to the package is not in the answer.
      expect(answers[0]).not.toContain("publisher_data");
      const status = await (await fetch(`${baseUrl}/api/v0/status`)).text();
      expect(status).not.toContain(MARKER);
   });
});

describe("a copy-installed package's relative in-package links", () => {
   it("become copies of their targets, so the version loads and serves with no link", async () => {
      const dir = writePackage("rellinks", {
         "shared/s.malloy": BASE,
         "shared/t.malloy": `source: more is duckdb.sql("SELECT 2 AS answer")\n`,
         "m.malloy":
            'import "models/s.malloy"\nimport "models/sh/t.malloy"\nsource: n2 is numbers\nsource: m2 is more\n',
      });
      fs.mkdirSync(path.join(dir, "models"));
      fs.symlinkSync(
         "../shared/s.malloy",
         path.join(dir, "models", "s.malloy"),
      );
      fs.symlinkSync("../shared", path.join(dir, "models", "sh"), "dir");
      expect(await publish("rellinks", dir)).toBe(200);
      const served = await packagePath("rellinks");
      const file = fs.lstatSync(path.join(served, "models", "s.malloy"));
      expect(file.isSymbolicLink()).toBe(false);
      expect(file.isFile()).toBe(true);
      expect(
         fs.readFileSync(path.join(served, "models", "s.malloy"), "utf8"),
      ).toBe(BASE);
      const directory = fs.lstatSync(path.join(served, "models", "sh"));
      expect(directory.isSymbolicLink()).toBe(false);
      expect(directory.isDirectory()).toBe(true);
      expect(
         fs
            .readdirSync(path.join(served, "models", "sh"))
            .map(slashed)
            .sort(),
      ).toEqual(["s.malloy", "t.malloy"]);
      expect(
         await answerOf(
            "rellinks",
            "m.malloy",
            "run: n2 -> { select: answer }",
         ),
      ).toBe(1);
      expect(
         await answerOf(
            "rellinks",
            "m.malloy",
            "run: m2 -> { select: answer }",
         ),
      ).toBe(2);
   });
});

describe("a .. after a symlinked directory, resolved as the kernel resolves it", () => {
   // pkg/x/y/sub -> <root>/dd/a/b/c, so `x/y/sub/../../../<name>` leads to
   // <root>/dd/<name>, outside the package. Only the `pres.*` names exist
   // there. Each package also holds a file of that name inside it, which a
   // resolution by spelling would land on, and publishing would copy.
   // Resolved as the kernel does, the link leads out, so publishing removes
   // it, alike whether the outside file exists or not. Planted live in a
   // served version, the same link is refused, alike too.
   let dd = "";
   beforeAll(() => {
      dd = path.join(root, "dd");
      fs.mkdirSync(path.join(dd, "a", "b", "c"), { recursive: true });
      fs.writeFileSync(path.join(dd, "pres.json"), '{"name": "x"}');
      fs.writeFileSync(path.join(dd, "pres.malloy"), SECRET);
      fs.writeFileSync(path.join(dd, "pres.mdl"), SECRET);
   });

   /**
    * The kernel's reading of `link` in `dir` finds a file only for a `pres.*`
    * name. Windows resolves a `..` by its spelling, never through the link,
    * so it is checked on POSIX only; the answers compared below hold on both.
    */
   function expectKernelReading(dir: string, link: string, name: string) {
      if (process.platform === "win32") return;
      expect(fs.existsSync(path.join(dir, link))).toBe(
         name.startsWith("pres."),
      );
   }

   function viaLink(
      folder: string,
      inside: string,
      link: string,
      name: string,
   ) {
      const dir = writePackage(folder, { "ok.malloy": BASE });
      fs.mkdirSync(path.join(dir, "x", "y"), { recursive: true });
      fs.symlinkSync(
         path.join(dd, "a", "b", "c"),
         path.join(dir, "x", "y", "sub"),
         "dir",
      );
      fs.writeFileSync(path.join(dir, name), inside);
      if (link === "publisher.json")
         fs.rmSync(path.join(dir, "publisher.json"));
      fs.symlinkSync(`x/y/sub/../../../${name}`, path.join(dir, link), "file");
      expectKernelReading(dir, link, name);
      return dir;
   }

   /** The two answers, present and absent, with the package names masked. */
   async function pair(
      make: (folder: string, name: string) => string,
      ext: string,
   ): Promise<string[]> {
      const answers: string[] = [];
      for (const [folder, name] of [
         [`dd${ext}p`, `pres.${ext}`],
         [`dd${ext}a`, `abst.${ext}`],
      ]) {
         const res = await publishing(folder, make(folder, name));
         // A served package is compared by its warnings and its model
         // listing (its own body carries a revision id); a refused one by
         // its refusal.
         const text =
            res.status === 200
               ? `${await warningsOf(folder, res.text)} || ${await (await fetch(api(`/${folder}/models`))).text()}`
               : res.text;
         expect(text).not.toContain(dd);
         expect(text).not.toContain("SELECT 7");
         answers.push(
            `${res.status} ${text.replaceAll(folder, "<pkg>").replaceAll(name, "<name>")}`,
         );
      }
      return answers;
   }

   // Windows resolves a `..` by its spelling, to the package's own file of
   // that name, so the link is published as a copy and these hold on POSIX
   // only; the live-link tests below hold on both.
   it.skipIf(process.platform === "win32")(
      "answers the same for a manifest whether the outside file exists or not",
      async () => {
         const [present, absent] = await pair(
            (folder, name) =>
               viaLink(
                  folder,
                  JSON.stringify({ name: folder }),
                  "publisher.json",
                  name,
               ),
            "json",
         );
         expect(present).toBe(absent);
         expect(present).not.toStartWith("2");
      },
   );

   it.skipIf(process.platform === "win32")(
      "answers the same for an import whether the outside file exists or not",
      async () => {
         const [present, absent] = await pair((folder, name) => {
            const dir = viaLink(folder, BASE, "l.malloy", name);
            fs.writeFileSync(
               path.join(dir, "m.malloy"),
               'import "l.malloy"\nsource: n2 is numbers\n',
            );
            return dir;
         }, "malloy");
         expect(present).toBe(absent);
         // Removed, not a copy of the file inside: the import names nothing.
         expect(present).toStartWith("424");
         expect(present).not.toContain(IMPORT_OUTSIDE_PACKAGE_MESSAGE);
      },
   );

   it.skipIf(process.platform === "win32")(
      "answers the same for a model file whether the outside file exists or not",
      async () => {
         const [present, absent] = await pair(
            (folder, name) => viaLink(folder, BASE, "x.malloy", name),
            "mdl",
         );
         expect(present).toBe(absent);
         // Published without it, and without the directory link it reads through.
         expect(present).toStartWith("200");
         expectDropped(present, "x.malloy");
         expectDropped(present, "x/y/sub");
         const listed = present.split(" || ")[1];
         expect(listed).toContain("ok.malloy");
         expect(listed).not.toContain("x.malloy");
         for (const folder of ["ddmdlp", "ddmdla"]) {
            expect(
               fs.existsSync(path.join(await packagePath(folder), "x.malloy")),
            ).toBe(false);
         }
      },
   );

   /**
    * Publish a plain package per name, then plant the two links in its
    * served version and compile `body`. The two answers, masked.
    */
   async function plantedPair(
      tag: string,
      link: string,
      body: Record<string, unknown>,
   ): Promise<string[]> {
      const answers: string[] = [];
      for (const [folder, name] of [
         [`${tag}p`, "pres.malloy"],
         [`${tag}a`, "abst.malloy"],
      ]) {
         expect(
            await publish(
               folder,
               writePackage(folder, { "ok.malloy": BASE, [name]: BASE }),
            ),
         ).toBe(200);
         const text = await plantedCompile(
            folder,
            [
               ["x/y/sub", path.join(dd, "a", "b", "c"), "dir"],
               [link, `x/y/sub/../../../${name}`, "file"],
            ],
            "ok.malloy",
            body,
         );
         expect(text).not.toContain("SELECT 7");
         expect(text).not.toContain(dd);
         answers.push(text.replaceAll(name, "<name>"));
      }
      return answers;
   }

   it("refuses an import through the link planted live, alike whether the outside file exists or not", async () => {
      const [present, absent] = await plantedPair("dlivi", "l.malloy", {
         source: 'import "l.malloy"\nsource: n2 is numbers\n',
         scope: "file",
      });
      expect(present).toBe(absent);
      expect(present).toContain(IMPORT_OUTSIDE_PACKAGE_MESSAGE);
   });

   it("refuses a model file that is the link planted live, alike whether the outside file exists or not", async () => {
      const [present, absent] = await plantedPair("dlivm", "x.malloy", {
         scope: "package",
      });
      expect(present).toBe(absent);
      expect(present).toContain(IMPORT_OUTSIDE_PACKAGE_MESSAGE);
   });
});

describe("a publish whose publisher.json is a link inside the package", () => {
   it("answers 2xx and records the location", async () => {
      const dir = writePackage("pjinside", { "ok.malloy": BASE });
      fs.mkdirSync(path.join(dir, "conf"));
      fs.renameSync(
         path.join(dir, "publisher.json"),
         path.join(dir, "conf", "manifest.json"),
      );
      fs.symlinkSync("conf/manifest.json", path.join(dir, "publisher.json"));
      const published = await publishing("pjinside", dir);
      expect(published.status).toBe(200);
      const pkg = (await (await fetch(api("/pjinside"))).json()) as {
         location?: string;
      };
      expect(pkg.location).toBe(dir);
   });
});

describe("the data probe of a package's files", () => {
   it("probes only regular files inside the package: a link out is dropped at publish", async () => {
      const outside = path.join(root, "outdata");
      fs.mkdirSync(path.join(outside, "dir.csv"), { recursive: true });
      fs.writeFileSync(path.join(outside, "secret.csv"), "SECRETCOLUMN\n1\n");
      fs.writeFileSync(
         path.join(outside, "dir.csv", "inner.csv"),
         "SECRETCOLUMN\n1\n",
      );
      const dir = writePackage("probe", {
         "ok.malloy": BASE,
         "own.csv": "owncolumn\n1\n",
      });
      fs.symlinkSync(
         path.join(outside, "secret.csv"),
         path.join(dir, "leak.csv"),
      );
      fs.symlinkSync(path.join(outside, "dir.csv"), path.join(dir, "dir.csv"));
      fs.symlinkSync(path.join(outside, "dir.csv"), path.join(dir, "data"));
      // A file of the package's own the probe cannot read: listed with its
      // error, which names no server path.
      fs.writeFileSync(path.join(dir, "bad.parquet"), "not a parquet file");
      const published = await publishing("probe", dir);
      expect(published.status).toBe(200);
      const served = await packagePath("probe");
      const warnings = await warningsOf("probe", published.text);
      for (const link of ["leak.csv", "dir.csv", "data"]) {
         expect(fs.existsSync(path.join(served, link))).toBe(false);
         expectDropped(warnings, link);
      }
      expect(warnings).not.toContain(outside);
      const res = await fetch(api("/probe/databases"));
      const text = await res.text();
      expect(res.status).toBe(200);
      expect(text).toContain("own.csv");
      expect(text).not.toContain("SECRETCOLUMN");
      expect(text).not.toContain("leak.csv");
      expect(text).not.toContain("dir.csv");
      expect(text).toContain("bad.parquet");
      // Named by its package-relative path, with the connection's reason,
      // never the SQL the probe compiled.
      expect(text).toContain("Cannot read bad.parquet: ");
      expect(text).not.toContain("duckdb.table");
      expect(text).not.toContain("publisher_data");
   });
});

describe("a path that goes out of the package and comes back", () => {
   // `../../orx/../<pkg>/1.0.0/…` passes through a sibling package that
   // exists (orx) or does not (ory), and returns into the package's own
   // version root, `<env>/<pkg>/1.0.0`; the absolute form spells the
   // environment's own path. That version root does not exist yet while the
   // version is staged, so the link leads nowhere inside the package and
   // publishing removes it, whichever sibling it passes through (and on
   // Windows, where an absolute text is resolved when the link is made, too),
   // so the two answers match. Planted live in the served version, where it
   // would lead back to the package's own file, the walk refuses it at the
   // sibling, before looking at it, so those two answers match as well.
   let envPath = "";
   beforeAll(async () => {
      expect(
         await publish("orx", writePackage("orx", { "ok.malloy": BASE })),
      ).toBe(200);
      const { bootMainServer } = await import("../../harness/main_server");
      const { environmentStore } = await bootMainServer();
      envPath = (
         await environmentStore.getEnvironment(parseEnvironmentName(ENV_NAME))
      ).getEnvironmentPath();
   });

   /**
    * The link text through `via` back to `<pkg>/<VERSION>/<rest>`, in `form`.
    * The link sits in the version root, so the relative form climbs two
    * levels to the environment.
    */
   const text = (form: string, via: string, pkg: string, rest: string) =>
      form === "rel"
         ? `../../${via}/../${pkg}/${VERSION}/${rest}`
         : `${envPath}/${via}/../${pkg}/${VERSION}/${rest}`;

   /** Publish one package per sibling, masked so the answers can be compared. */
   async function pair(
      tag: string,
      make: (dir: string, folder: string, via: string) => void,
   ): Promise<string[]> {
      const answers: string[] = [];
      for (const via of ["orx", "ory"]) {
         const folder = `${tag}${via.slice(-1)}`;
         const dir = writePackage(folder, {
            "ok.malloy": BASE,
            "lib/real.malloy": BASE,
            "conf.json": JSON.stringify({ name: folder }),
            "real.csv": "owncolumn\n1\n",
         });
         make(dir, folder, via);
         const res = await publishing(folder, dir);
         let served = "";
         if (res.status === 200) {
            const databases = await (
               await fetch(api(`/${folder}/databases`))
            ).text();
            served = `${await warningsOf(folder, res.text)} || ${databases}`;
         }
         // A served package is compared by its warnings and what its data
         // probe lists (its own body carries a revision id); a refused one
         // by its refusal.
         answers.push(
            (res.status === 200 ? `200 ${served}` : `${res.status} ${res.text}`)
               .replaceAll(folder, "<pkg>")
               // As a whole word: `ory` is also in "directory".
               .replace(new RegExp(`\\b${via}\\b`, "g"), "<via>"),
         );
      }
      return answers;
   }

   for (const form of ["rel", "abs"]) {
      it(`answers the same for an import, a model file, the manifest and the data probe (${form})`, async () => {
         const imp = await pair(`i${form}`, (dir, folder, via) => {
            fs.symlinkSync(
               text(form, via, folder, "lib/real.malloy"),
               path.join(dir, "probe.malloy"),
            );
            fs.writeFileSync(
               path.join(dir, "m.malloy"),
               'import "probe.malloy"\nsource: n2 is numbers\n',
            );
         });
         expect(imp[0]).toBe(imp[1]);
         // The link is removed, so the import names nothing.
         expect(imp[0]).toStartWith("424");
         expect(imp[0]).not.toContain(IMPORT_OUTSIDE_PACKAGE_MESSAGE);

         const model = await pair(`m${form}`, (dir, folder, via) => {
            fs.symlinkSync(
               text(form, via, folder, "lib/real.malloy"),
               path.join(dir, "x.malloy"),
            );
         });
         expect(model[0]).toBe(model[1]);
         // Published without the model file.
         expect(model[0]).toStartWith("200");
         expectDropped(model[0], "x.malloy");
         for (const via of ["x", "y"]) {
            expect(
               fs.existsSync(
                  path.join(await packagePath(`m${form}${via}`), "x.malloy"),
               ),
            ).toBe(false);
         }

         const manifest = await pair(`j${form}`, (dir, folder, via) => {
            fs.rmSync(path.join(dir, "publisher.json"));
            fs.symlinkSync(
               text(form, via, folder, "conf.json"),
               path.join(dir, "publisher.json"),
            );
         });
         expect(manifest[0]).toBe(manifest[1]);
         // The version is read from the staged copy, confined to it
         // (readManifestVersion), so a publisher.json that links out of
         // the staging root reads as no manifest, whatever it leads to and
         // whether its text was kept or resolved when the link was made.
         expect(manifest[0]).toContain(
            "The package has no publisher.json, so it declares no version.",
         );

         const probe = await pair(`d${form}`, (dir, folder, via) => {
            fs.symlinkSync(
               text(form, via, folder, "real.csv"),
               path.join(dir, "d.csv"),
            );
         });
         expect(probe[0]).toBe(probe[1]);
         expect(probe[0]).toStartWith("200");
         expectDropped(probe[0], "d.csv");
         const listed = probe[0].split(" || ")[1];
         expect(listed).toContain("real.csv");
         expect(listed).not.toContain("d.csv");
      });

      it(`refuses an import and a model file planted live, alike through either sibling (${form})`, async () => {
         // Where a link keeps its text the walk refuses at the sibling. On
         // Windows a relative text keeps its `..` (backslashed) and is
         // refused too, but an absolute one was resolved when the link was
         // made, and leads to the package's own file. The pairs match
         // either way.
         const refused = linkTextKeptVerbatim() || form === "rel";
         for (const [tag, link, body] of [
            [
               `li${form}`,
               "probe.malloy",
               {
                  source: 'import "probe.malloy"\nsource: n2 is numbers\n',
                  scope: "file",
               },
            ],
            [`lm${form}`, "x.malloy", { scope: "package" }],
         ] as [string, string, Record<string, unknown>][]) {
            const answers: string[] = [];
            for (const via of ["orx", "ory"]) {
               const folder = `${tag}${via.slice(-1)}`;
               expect(
                  await publish(
                     folder,
                     writePackage(folder, {
                        "ok.malloy": BASE,
                        "lib/real.malloy": BASE,
                     }),
                  ),
               ).toBe(200);
               expect(await packagePath(folder)).toBe(
                  path.join(envPath, folder, VERSION),
               );
               const answer = await plantedCompile(
                  folder,
                  [[link, text(form, via, folder, "lib/real.malloy"), "file"]],
                  "ok.malloy",
                  body,
               );
               answers.push(
                  answer.replace(new RegExp(`\\b${via}\\b`, "g"), "<via>"),
               );
            }
            expect(answers[0]).toBe(answers[1]);
            if (refused)
               expect(answers[0]).toContain(IMPORT_OUTSIDE_PACKAGE_MESSAGE);
            else expect(answers[0]).toStartWith("200");
         }
      });
   }
});

describe("the remaining lookups through an author's link answer the same whatever it leads to", () => {
   // <root>/rest/present exists, <root>/rest/absent does not.
   let rest = "";
   beforeAll(() => {
      rest = path.join(root, "rest");
      fs.mkdirSync(path.join(rest, "present"), { recursive: true });
      fs.writeFileSync(
         path.join(rest, "present", "page.html"),
         "<p>SECRETPAGE</p>",
      );
      fs.writeFileSync(path.join(rest, "present", "prompt.md"), "SECRETPROMPT");
   });

   it("a public/ link out is dropped at publish, answering 404 whether or not its target exists", async () => {
      const answers: string[] = [];
      for (const [folder, which] of [
         ["pubp", "present"],
         ["puba", "absent_"],
      ]) {
         const dir = writePackage(folder, {
            "ok.malloy": BASE,
            "public/index.html": "<p>own</p>",
         });
         fs.symlinkSync(
            path.join(rest, which, "page.html"),
            path.join(dir, "public", "leak.html"),
         );
         const published = await publishing(folder, dir);
         expect(published.status).toBe(200);
         expect(
            fs.existsSync(
               path.join(await packagePath(folder), "public", "leak.html"),
            ),
         ).toBe(false);
         const warnings = await warningsOf(folder, published.text);
         expectDropped(warnings, "public/leak.html");
         const res = await fetch(
            `${baseUrl}/environments/${ENV_NAME}/packages/${folder}/leak.html`,
         );
         const body = await res.text();
         expect(body).not.toContain("SECRETPAGE");
         answers.push(
            `${res.status} ${body.replaceAll(folder, "<pkg>")} || ${warnings}`,
         );
         const list = await (await fetch(api(`/${folder}/data-apps`))).text();
         expect(list).not.toContain("leak.html");
      }
      expect(answers[0]).toBe(answers[1]);
      expect(answers[0]).toStartWith("404");
   });

   it("a retrieval prompt that links out is dropped at publish, so the prompt is missing whether or not its target exists", async () => {
      const answers: string[] = [];
      for (const [folder, which] of [
         ["prmp", "present"],
         ["prma", "absent_"],
      ]) {
         const dir = writePackage(
            folder,
            { "ok.malloy": BASE },
            {
               name: folder,
               version: VERSION,
               retrieval: { prompts: { judge: "prompts/judge.md" } },
            },
         );
         fs.mkdirSync(path.join(dir, "prompts"));
         fs.symlinkSync(
            path.join(rest, which, "prompt.md"),
            path.join(dir, "prompts", "judge.md"),
         );
         const res = await publishing(folder, dir);
         expect(res.text).not.toContain("SECRETPROMPT");
         answers.push(`${res.status} ${res.text.replaceAll(folder, "<pkg>")}`);
      }
      expect(answers[0]).toBe(answers[1]);
      // The link was removed, so the declared prompt names no file.
      expect(answers[0]).toStartWith("424");
      expect(answers[0]).toContain(
         'retrieval.prompts.judge: cannot read \\"prompts/judge.md\\" (ENOENT',
      );
      expect(answers[0]).not.toContain(rest);
   });

   it("a directory link that goes out and back is dropped at publish, alike whatever it passes through", async () => {
      const outcomes: string[] = [];
      for (const [folder, which] of [
         ["tlsp", "present"],
         ["tlsa", "absent_"],
      ]) {
         const dir = writePackage(folder, {
            "ok.malloy": BASE,
            "sub/a.malloy": BASE,
         });
         // Through <root>/rest/<which>, then back up and down to the version
         // root's own sub/, which does not exist yet while it is staged.
         const servedSub = path.join(await envPathOf(), folder, VERSION, "sub");
         const through = path.join(rest, which);
         fs.symlinkSync(
            `${through}/${path.relative(through, servedSub)}`,
            path.join(dir, "d"),
            "dir",
         );
         const res = await publishing(folder, dir);
         expect(res.status).toBe(200);
         expect(fs.existsSync(path.join(await packagePath(folder), "d"))).toBe(
            false,
         );
         const warnings = await warningsOf(folder, res.text);
         expectDropped(warnings, "d");
         const models = await (await fetch(api(`/${folder}/models`))).text();
         outcomes.push(`${warnings} || ${models}`.replaceAll(folder, "<pkg>"));
      }
      expect(outcomes[0]).toBe(outcomes[1]);
   });

   it("a directory link that goes out and back, installed in place, lists and loads the same", async () => {
      // Unversioned, the link is kept: through <root>/rest/<which>, then
      // back to the installed package's own sub/, absolute, as the copy
      // keeps it.
      const outcomes: string[] = [];
      for (const [folder, which] of [
         ["tlup", "present"],
         ["tlua", "absent_"],
      ]) {
         const dir = writePackage(folder, {
            "ok.malloy": BASE,
            "sub/a.malloy": BASE,
         });
         const servedSub = path.join(await envPathOf(), folder, "sub");
         const through = path.join(rest, which);
         fs.symlinkSync(
            `${through}/${path.relative(through, servedSub)}`,
            path.join(dir, "d"),
            "dir",
         );
         await installUnversioned(folder, dir);
         const served = await packagePath(folder);
         expect(path.join(served, "sub")).toBe(servedSub);
         expect(fs.lstatSync(path.join(served, "d")).isSymbolicLink()).toBe(
            true,
         );
         // The kernel finds the package's own sub/ only through `present`.
         // On Windows an absolute text was resolved when the link was made,
         // so it leads straight to sub/ either way.
         expect(fs.existsSync(path.join(served, "d", "a.malloy"))).toBe(
            !linkTextKeptVerbatim() || which === "present",
         );
         const models = await (await fetch(api(`/${folder}/models`))).text();
         expect(models).toContain("sub/a.malloy");
         outcomes.push(models.replaceAll(folder, "<pkg>"));
      }
      expect(outcomes[0]).toBe(outcomes[1]);
   });
});

describe("a public/ that is itself a link", () => {
   // <root>/pubout/present holds secret.html; <root>/pubout/absent_ does not exist.
   let pubout = "";
   beforeAll(() => {
      pubout = path.join(root, "pubout");
      fs.mkdirSync(path.join(pubout, "present"), { recursive: true });
      fs.writeFileSync(
         path.join(pubout, "present", "secret.html"),
         "<p>SECRETPUBLIC</p>",
      );
   });

   // Publishing removes a public/ that leads out (or nowhere), so the
   // version has none: every page is 404 and no data app is listed, alike
   // whatever the link led to.

   /** The package was published without a public/. */
   async function expectNoPublic(folder: string) {
      expect(
         fs.existsSync(path.join(await packagePath(folder), "public")),
      ).toBe(false);
   }

   const page = (folder: string, file: string) =>
      fetch(`${baseUrl}/environments/${ENV_NAME}/packages/${folder}/${file}`);

   /**
    * Publish `dir` as `folder`: published without a public/, with a warning
    * that says so. What the publish warned, serving `file` and listing the
    * data apps answer, masked.
    */
   async function answer(
      folder: string,
      dir: string,
      file: string,
   ): Promise<string> {
      const published = await publishing(folder, dir);
      expect(published.status).toBe(200);
      await expectNoPublic(folder);
      const warnings = await warningsOf(folder, published.text);
      expectDropped(warnings, "public");
      const res = await page(folder, file);
      const body = await res.text();
      const list = await (await fetch(api(`/${folder}/data-apps`))).text();
      expect(body).not.toContain("SECRETPUBLIC");
      expect(list).not.toContain("secret.html");
      return `${warnings} || ${res.status} ${body} | ${list}`.replaceAll(
         folder,
         "<pkg>",
      );
   }

   it("serves nothing and lists nothing for a public/ that links out, whether or not its target exists", async () => {
      const answers: string[] = [];
      for (const [folder, which] of [
         ["plkp", "present"],
         ["plka", "absent_"],
      ]) {
         const dir = writePackage(folder, { "ok.malloy": BASE });
         fs.symlinkSync(
            path.join(pubout, which),
            path.join(dir, "public"),
            "dir",
         );
         answers.push(await answer(folder, dir, "secret.html"));
      }
      expect(answers[0]).toBe(answers[1]);
      expect(answers[0].split(" || ")[1]).toStartWith("404");
      expect(answers[0]).toEndWith(" | []");
   });

   it("does the same for a public/ that goes out and comes back", async () => {
      const { bootMainServer } = await import("../../harness/main_server");
      const { environmentStore } = await bootMainServer();
      const envPath = (
         await environmentStore.getEnvironment(parseEnvironmentName(ENV_NAME))
      ).getEnvironmentPath();
      const answers: string[] = [];
      for (const [folder, which] of [
         ["pbkp", "present"],
         ["pbka", "absent_"],
      ]) {
         const dir = writePackage(folder, {
            "ok.malloy": BASE,
            "web/index.html": "<p>own</p>",
         });
         const through = path.join(pubout, which);
         fs.symlinkSync(
            `${through}/${path.relative(through, path.join(envPath, folder, VERSION, "web"))}`,
            path.join(dir, "public"),
         );
         answers.push(await answer(folder, dir, "index.html"));
      }
      expect(answers[0]).toBe(answers[1]);
      // The version root it comes back to does not exist while the version
      // is staged, so the link leads nowhere inside and is removed (on
      // Windows too, where the text is resolved when the link is made).
      expect(answers[0].split(" || ")[1]).toStartWith("404");
      expect(answers[0]).toEndWith(" | []");
   });

   it("serves nothing for a public/ that links to the filesystem root", async () => {
      const dir = writePackage("plroot", { "ok.malloy": BASE });
      fs.symlinkSync("/", path.join(dir, "public"));
      const answered = await answer("plroot", dir, "etc/hosts");
      expect(answered.split(" || ")[1]).toStartWith("404");
      expect(answered).not.toContain("localhost");
   });

   it("still serves and lists a public/ that links inside the package", async () => {
      const dir = writePackage("plweb", {
         "ok.malloy": BASE,
         "web/index.html": "<title>Own app</title><p>own</p>",
      });
      fs.symlinkSync("web", path.join(dir, "public"), "dir");
      expect(await publish("plweb", dir)).toBe(200);
      const res = await page("plweb", "index.html");
      expect(res.status).toBe(200);
      expect(await res.text()).toContain("own");
      expect(await (await fetch(api("/plweb/data-apps"))).text()).toContain(
         "index.html",
      );
   });
});
