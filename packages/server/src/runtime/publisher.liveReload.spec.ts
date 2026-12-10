// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

/**
 * The runtime's half of the live-reload contract (the package `/events`
 * route): a page reloads for a change to the model or to a file it loaded,
 * and keeps its state for any other file in public/. Evaluated in a vm
 * sandbox standing in for an in-app viewer page.
 */
import { describe, expect, it } from "bun:test";
import { readFileSync } from "fs";
import path from "path";
import vm from "vm";

const SOURCE = readFileSync(path.join(import.meta.dir, "publisher.js"), "utf8");
const ORIGIN = "https://data.example";
const PREFIX = "/environments/e/packages/p/";

/** An in-app page at `public/index.html` that loaded `public/app.js` and `public/app.css`. */
function viewerPage() {
   let reloads = 0;
   const listeners: Record<string, ((e: { data?: string }) => void)[]> = {};
   class FakeEventSource {
      constructor(public url: string) {}
      addEventListener(type: string, fn: (e: { data?: string }) => void) {
         (listeners[type] ??= []).push(fn);
      }
   }
   const sandbox: Record<string, unknown> = {
      fetch: () => Promise.reject(new Error("no network")),
      location: {
         pathname: PREFIX + "index.html",
         href: ORIGIN + PREFIX + "index.html",
         origin: ORIGIN,
         search: "",
         reload: () => reloads++,
      },
      URL,
      EventSource: FakeEventSource,
      performance: {
         getEntriesByType: () => [
            { name: ORIGIN + PREFIX + "app.js" },
            { name: ORIGIN + "/api/v0/environments/e/packages/p" },
         ],
      },
      console,
      setInterval: () => 0,
      setTimeout: (fn: () => void) => {
         fn();
         return 0;
      },
      document: {
         readyState: "complete",
         body: null,
         documentElement: { scrollHeight: 0 },
         addEventListener: () => {},
         querySelectorAll: () => [
            { src: ORIGIN + "/sdk/publisher.js" },
            { href: ORIGIN + PREFIX + "app.css" },
         ],
      },
      addEventListener: () => {},
   };
   sandbox.self = sandbox;
   sandbox.top = sandbox;
   sandbox.window = sandbox;
   vm.runInContext(SOURCE, vm.createContext(sandbox), {
      filename: "publisher.js",
   });
   const changed = (data?: string) =>
      (listeners.changed ?? []).forEach((fn) => fn({ data }));
   return { changed, reloads: () => reloads };
}

const paths = (...p: string[]) => JSON.stringify({ paths: p });

describe("Publisher runtime live reload", () => {
   it("keeps the page for a public/ file it did not load", () => {
      const page = viewerPage();
      page.changed(paths("public/tour-progress.json"));
      expect(page.reloads()).toBe(0);
   });

   it("reloads for a script, stylesheet or document the page loaded", () => {
      for (const file of [
         "public/app.js",
         "public/app.css",
         "public/index.html",
      ]) {
         const page = viewerPage();
         page.changed(paths(file));
         expect(page.reloads()).toBe(1);
      }
   });

   it("reloads for a model, publisher.json or any other file outside public/", () => {
      for (const file of ["sales.malloy", "publisher.json", "data/x.csv"]) {
         const page = viewerPage();
         page.changed(paths(file));
         expect(page.reloads()).toBe(1);
      }
   });

   it("reloads on an event without paths, as a server that predates them sends", () => {
      for (const data of ["changed", undefined, "{}"]) {
         const page = viewerPage();
         page.changed(data);
         expect(page.reloads()).toBe(1);
      }
   });
});
