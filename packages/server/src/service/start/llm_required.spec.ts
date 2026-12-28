// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** A package whose manifest needs an LLM, on a server that has none. */

import { afterEach, beforeEach, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { writePackageFiles } from "../../test_helpers/temp_package";
import {
   parseRetrievalConfig,
   setRetrievalConfig,
} from "../../settings/retrieval_config";

const KEY = ["pkg", "1.0.0"] as const;
const NAME = { environmentName: "e1", packageName: "pkg", versionId: "1.0.0" };
const FILES = { "m.malloy": "source: a is warehouse.table('orders')" };
const NEEDS = "needs an LLM, and this server has none configured";

let stand: HeldServer;
beforeEach(async () => {
   stand = await heldServer();
});
afterEach(async () => {
   setRetrievalConfig(undefined);
   await stand.close();
});

const environment = () => stand.server.environment;
const publish = async (accepted: boolean) => {
   const source = path.join(stand.directory, "source");
   writePackageFiles(source, FILES, {
      manifest: {
         name: "pkg",
         version: "1.0.0",
         retrieval: { sourceSummary: { enabled: true } },
      },
   });
   return environment()
      .getVersionService()!
      .publish("pkg", (to) => fs.promises.cp(source, to, { recursive: true }), {
         sourceLocation: source,
         promotion: "on-publish",
         accepted,
      });
};
/** With a provider that needs no key. Nothing calls it. */
const withLlm = () => {
   setRetrievalConfig(
      parseRetrievalConfig({ llm: { provider: "ollama", model: "none" } }),
   );
};

it("is not published, accepted or not", async () => {
   for (const accepted of [false, true]) {
      const error = await publish(accepted).catch((e: unknown) => e);
      expect(String(error)).toContain(NEEDS);
   }
}, 60_000);

it("is not loaded by a later start without one, and is by one that has it again", async () => {
   withLlm();
   await publish(false);
   expect(stand.held.get(NAME)).toMatchObject({ state: "loaded" });
   setRetrievalConfig(undefined);
   await stand.restart();
   expect(stand.held.get(NAME)).toMatchObject({
      state: "failed",
      isRefused: true,
   });
   // A reload hears why.
   const reloaded = environment().recheckVersion(...KEY, "reload");
   expect(String(await reloaded.catch((e: unknown) => e))).toContain(NEEDS);
   withLlm();
   await stand.restart();
   expect(stand.held.get(NAME)).toMatchObject({ state: "loaded" });
}, 60_000);
