// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A model query whose client went away ends its response when the query then
 * fails, without answering it: nobody is reading, and a response left open
 * holds its socket. Driven through the registered handler with a response
 * that reports the disconnect, since Bun's server emits no `close` for one.
 */

import { describe, expect, it } from "bun:test";
import { EventEmitter } from "events";
import type express from "express";

import { buildRouteApp } from "../test_helpers/route_app";

type Layer = {
   route?: {
      path: string;
      methods: Record<string, boolean>;
      stack: { handle: express.RequestHandler }[];
   };
};

function queryHandler(app: express.Express): express.RequestHandler {
   const stack = (app as unknown as { _router: { stack: Layer[] } })._router
      .stack;
   const layer = stack.find(
      ({ route }) =>
         route?.methods.post === true &&
         route.path.startsWith("/api/v0/environments/") &&
         route.path.endsWith("/models/*?/query"),
   );
   // The route's one handler: its slot is the query use case's.
   expect(layer!.route!.stack).toHaveLength(1);
   return layer!.route!.stack[0].handle;
}

describe("a model query whose client went away", () => {
   it("ends its response when the query then fails", async () => {
      let disconnect!: () => void;
      const disconnected = new Promise<void>(
         (resolve) => (disconnect = resolve),
      );
      const app = buildRouteApp({
         queryController: {
            getQuery: async () => {
               await disconnected;
               throw new Error("cancelled after the client went away");
            },
         },
      });
      const res = Object.assign(new EventEmitter(), {
         writableFinished: false,
         headersSent: false,
         ended: 0,
         end() {
            this.ended += 1;
            return this;
         },
         status() {
            return this;
         },
         json() {
            throw new Error("must not answer a client that went away");
         },
         setHeader() {
            return this;
         },
      });
      const req = {
         params: { environmentName: "e", packageName: "p", 0: "m.malloy" },
         body: { query: "run: s -> { group_by: a }" },
         query: {},
         headers: {},
         path: "/query",
      };
      const handled = (
         queryHandler(app) as unknown as (
            req: unknown,
            res: unknown,
            next: (err?: unknown) => void,
         ) => Promise<void>
      )(req, res, (err) => {
         if (err) throw err;
      });
      res.emit("close");
      disconnect();
      await handled;
      expect(res.ended).toBe(1);
   });
});
