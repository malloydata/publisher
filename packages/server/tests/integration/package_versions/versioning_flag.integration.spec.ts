// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

/**
 * Package versioning is always on: a publish from a location publishes the
 * version its publisher.json declares, and a tree that declares none, or one
 * that is not semver, is refused with 400. `PUBLISHER_PACKAGE_VERSIONING`,
 * the transition setting that could turn it off, is retired: a server that
 * still sets it to `off` publishes versions all the same, and `/status` no
 * longer reports it.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { RestE2EEnv, startRestE2E } from "../../harness/rest_e2e";
import { installVariables } from "../../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../../src/test_helpers/temp_package";

const ENV_NAME = "versioning-flag-env";
const FLAG = "PUBLISHER_PACKAGE_VERSIONING";

let env: (RestE2EEnv & { stop(): Promise<void> }) | undefined;
let baseUrl = "";
let root = "";
/** The variables this suite sets, installed over the process's own settings. */
const variables: Record<string, string | undefined> = {};
let restoreSettings: (() => void) | undefined;

/** Give the in-process server `name` at `value`, or unset, as a restart with it would. */
function setVariable(name: string, value: string | undefined): void {
   variables[name] = value;
   restoreSettings?.();
   restoreSettings = installVariables(variables);
}

/** A package folder answering `answer`, with `manifest` as publisher.json. */
function writePackage(
   folder: string,
   manifest: Record<string, unknown>,
   answer: number,
): string {
   const dir = path.join(root, folder);
   writePackageFiles(
      dir,
      {
         "model.malloy":
            `source: numbers is duckdb.sql("SELECT ${answer} AS answer") extend {\n` +
            `  view: which is { select: answer }\n}\n`,
      },
      { manifest },
   );
   return dir;
}

const api = (sub: string) =>
   `${baseUrl}/api/v0/environments/${ENV_NAME}/packages${sub}`;

async function publish(
   name: string,
   location: string,
): Promise<{ status: number; json: Record<string, unknown> }> {
   const res = await fetch(api(""), {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ name, location }),
   });
   return {
      status: res.status,
      json: (await res.json()) as Record<string, unknown>,
   };
}

async function answerOf(name: string, query = ""): Promise<number> {
   const res = await fetch(api(`/${name}/models/model.malloy/query${query}`), {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
         query: "run: numbers -> which",
         compactJson: true,
      }),
   });
   expect(res.status).toBe(200);
   const json = (await res.json()) as { result: string };
   return Number((JSON.parse(json.result) as { answer: number }[])[0].answer);
}

describe("package versioning, always on", () => {
   beforeAll(async () => {
      // The retired setting, still set the way a deployment may carry it.
      setVariable(FLAG, "off");
      root = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "versioning-flag-")),
      );
      env = await startRestE2E();
      baseUrl = env.baseUrl;
      const created = await fetch(`${baseUrl}/api/v0/environments`, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({
            name: ENV_NAME,
            packages: [],
            connections: [],
         }),
      });
      expect(created.status).toBeLessThan(300);
   }, 180_000);

   afterAll(async () => {
      await fetch(`${baseUrl}/api/v0/environments/${ENV_NAME}`, {
         method: "DELETE",
      }).catch(() => undefined);
      await env?.stop();
      fs.rmSync(root, { recursive: true, force: true });
      restoreSettings?.();
   });

   it("/status does not report the retired setting", async () => {
      const status = (await (
         await fetch(`${baseUrl}/api/v0/status`)
      ).json()) as Record<string, unknown>;
      expect(status).not.toHaveProperty("packageVersioning");
   });

   it("publishes the declared version, with the retired setting at off", async () => {
      const v1 = writePackage("kept-1", { name: "kept", version: "1.0.0" }, 1);
      const published = await publish("kept", v1);
      expect([published.status, published.json.versionId]).toEqual([
         200,
         "1.0.0",
      ]);
      expect(await answerOf("kept")).toBe(1);
      expect(await answerOf("kept", "?versionId=1.0.0")).toBe(1);
      // Other content under the same version is a conflict, not a replace.
      const changed = await publish(
         "kept",
         writePackage("kept-2", { name: "kept", version: "1.0.0" }, 2),
      );
      expect([changed.status, changed.json.reason]).toEqual([
         409,
         "VERSION_CONFLICT",
      ]);
      expect(await answerOf("kept")).toBe(1);
   });

   it("refuses a tree that declares no version, or one that is not semver, and creates nothing", async () => {
      const missing = await publish(
         "strict",
         writePackage("strict-none", { name: "strict" }, 1),
      );
      expect([missing.status, missing.json.reason]).toEqual([
         400,
         "MANIFEST_VERSION_MISSING",
      ]);
      const invalid = await publish(
         "strict",
         writePackage("strict-bad", { name: "strict", version: "1.0" }, 2),
      );
      expect([invalid.status, invalid.json.reason]).toEqual([
         400,
         "MANIFEST_VERSION_INVALID",
      ]);
      expect((await fetch(api("/strict"))).status).toBe(404);
   });
});
