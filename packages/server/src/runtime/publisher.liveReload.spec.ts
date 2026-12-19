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
function viewerPage({ hidden = false }: { hidden?: boolean } = {}) {
   let reloads = 0;
   type Event = { data?: string; lastEventId?: string };
   let listeners: Record<string, ((e: Event) => void)[]> = {};
   const streams: FakeEventSource[] = [];
   class FakeEventSource {
      closed = false;
      constructor(public url: string) {
         streams.push(this);
         listeners = {};
      }
      addEventListener(type: string, fn: (e: Event) => void) {
         (listeners[type] ??= []).push(fn);
      }
      close() {
         this.closed = true;
      }
   }
   const docHandlers: Record<string, (() => void)[]> = {};
   const winHandlers: Record<string, (() => void)[]> = {};
   const document = {
      visibilityState: (hidden ? "hidden" : "visible") as "visible" | "hidden",
      readyState: "complete",
      body: null,
      documentElement: { scrollHeight: 0 },
      addEventListener: (type: string, fn: () => void) => {
         (docHandlers[type] ??= []).push(fn);
      },
      querySelectorAll: () => [
         { src: ORIGIN + "/sdk/publisher.js" },
         { href: ORIGIN + PREFIX + "app.css" },
      ],
   };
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
      document,
      addEventListener: (type: string, fn: () => void) => {
         (winHandlers[type] ??= []).push(fn);
      },
   };
   sandbox.self = sandbox;
   sandbox.top = sandbox;
   sandbox.window = sandbox;
   vm.runInContext(SOURCE, vm.createContext(sandbox), {
      filename: "publisher.js",
   });
   const changed = (data?: string, lastEventId = "") =>
      (listeners.changed ?? []).forEach((fn) => fn({ data, lastEventId }));
   // What the route sends on connect: `id:` is the package's change count,
   // empty from a server that predates it.
   const hello = (lastEventId = "") =>
      (listeners.hello ?? []).forEach((fn) =>
         fn({ data: "connected", lastEventId }),
      );
   const setVisibility = (state: "visible" | "hidden") => {
      document.visibilityState = state;
      (docHandlers.visibilitychange ?? []).forEach((fn) => fn());
   };
   const pagehide = () => (winHandlers.pagehide ?? []).forEach((fn) => fn());
   const open = () => streams.filter((s) => !s.closed);
   return {
      changed,
      hello,
      reloads: () => reloads,
      setVisibility,
      pagehide,
      open,
      streams,
   };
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

   it("closes its stream when the page is hidden and opens one when shown", () => {
      const page = viewerPage();
      expect(page.open()).toHaveLength(1);
      expect(page.open()[0].url).toBe(
         ORIGIN + "/api/v0/environments/e/packages/p/events",
      );

      page.setVisibility("hidden");
      expect(page.open()).toHaveLength(0);
      expect(page.streams).toHaveLength(1);

      page.setVisibility("visible");
      expect(page.open()).toHaveLength(1);
      expect(page.streams).toHaveLength(2);
   });

   it("closes its stream on pagehide", () => {
      const page = viewerPage();
      page.pagehide();
      expect(page.open()).toHaveLength(0);
   });

   it("never holds more than one stream across repeated toggles", () => {
      const page = viewerPage();
      for (let i = 0; i < 5; i++) {
         page.setVisibility("hidden");
         page.setVisibility("hidden");
         page.setVisibility("visible");
         page.setVisibility("visible");
         expect(page.open()).toHaveLength(1);
      }
      // One stream at start, then one per hidden-to-visible change.
      expect(page.streams).toHaveLength(6);
   });

   it("does not reload on return, and a reopened stream still reloads on a change", () => {
      const page = viewerPage();
      page.setVisibility("hidden");
      page.setVisibility("visible");
      expect(page.reloads()).toBe(0);
      page.changed(paths("sales.malloy"));
      expect(page.reloads()).toBe(1);
   });

   it("reloads on return when the change count on hello moved while it was hidden", () => {
      const page = viewerPage();
      page.hello("3");
      page.setVisibility("hidden");
      page.setVisibility("visible");
      page.hello("4");
      expect(page.reloads()).toBe(1);
   });

   it("does not reload on return when nothing changed, or for a change it already judged", () => {
      const page = viewerPage();
      page.hello("3");
      page.setVisibility("hidden");
      page.setVisibility("visible");
      page.hello("3");
      expect(page.reloads()).toBe(0);
      // A change it saw while open, and kept the page for, is not a reason later.
      page.changed(paths("public/tour-progress.json"), "4");
      page.setVisibility("hidden");
      page.setVisibility("visible");
      page.hello("4");
      expect(page.reloads()).toBe(0);
   });

   it("does not reload on return from a server that sends no change count", () => {
      const page = viewerPage();
      page.hello();
      page.setVisibility("hidden");
      page.setVisibility("visible");
      page.hello();
      expect(page.reloads()).toBe(0);
   });

   it("opens no stream for a page that loads hidden", () => {
      const page = viewerPage({ hidden: true });
      expect(page.streams).toHaveLength(0);
      page.setVisibility("visible");
      expect(page.open()).toHaveLength(1);
   });
});
