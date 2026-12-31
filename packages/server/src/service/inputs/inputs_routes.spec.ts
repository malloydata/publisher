// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The REST surface of a version's input contract (docs/inputs.md, §2):
// `strict` and `contractLocation` on a package reload, and
// `contractLocation` on a manifest bind.
import { describe, expect, it } from "bun:test";
import request from "supertest";
import {
   API_PREFIX,
   buildRouteApp,
   namedVersions,
} from "../../test_helpers/route_app";

const ENV = `${API_PREFIX}/environments/acme`;

function reloadApp(calls: unknown[][]) {
   return buildRouteApp({
      packageController: {
         getPackage: async (...args: unknown[]) => {
            calls.push(namedVersions(args));
            return {} as never;
         },
      },
   });
}

describe("a reload's input-contract requests", () => {
   it("passes strict and a contractLocation to the controller", async () => {
      const calls: unknown[][] = [];
      await request(reloadApp(calls))
         .get(
            `${ENV}/packages/sales?reload=true&strict=true&contractLocation=${encodeURIComponent("gs://host/c.json")}`,
         )
         .expect(200);
      expect(calls).toEqual([
         [
            "acme",
            "sales",
            true,
            undefined,
            { strict: true, contract: { location: "gs://host/c.json" } },
         ],
      ]);
   });

   it("passes neither when the request names neither", async () => {
      const calls: unknown[][] = [];
      await request(reloadApp(calls))
         .get(`${ENV}/packages/sales?reload=true`)
         .expect(200);
      expect(calls[0]).toHaveLength(4);
   });

   it("refuses a strict spelled other than true or false, and a relative contractLocation", async () => {
      const calls: unknown[][] = [];
      await request(reloadApp(calls))
         .get(`${ENV}/packages/sales?reload=true&strict=1`)
         .expect(400);
      await request(reloadApp(calls))
         .get(`${ENV}/packages/sales?reload=true&contractLocation=c.json`)
         .expect(400);
      expect(calls).toEqual([]);
   });
});

describe("a manifest bind's contractLocation", () => {
   it("reaches the controller in the bind's body", async () => {
      const bodies: unknown[] = [];
      const app = buildRouteApp({
         versionController: {
            setManifest: async (...args: unknown[]) => {
               bodies.push(args[3]);
               return {} as never;
            },
         },
      });
      await request(app)
         .put(`${ENV}/packages/sales/versions/1.0.0/manifest`)
         .send({
            manifestLocation: "gs://host/m.json",
            contractLocation: "gs://host/c.json",
         })
         .expect(200);
      expect(bodies).toEqual([
         {
            manifestLocation: "gs://host/m.json",
            contractLocation: "gs://host/c.json",
         },
      ]);
   });
});

describe("a version's stored contract", () => {
   it("serves GET .../versions/{v}/contract", async () => {
      const calls: unknown[][] = [];
      const app = buildRouteApp({
         versionController: {
            getContract: async (...args: unknown[]) => {
               calls.push(args);
               return { origin: "captured" } as never;
            },
         },
      });
      await request(app)
         .get(`${ENV}/packages/sales/versions/1.0.0/contract`)
         .expect(200, { origin: "captured" });
      expect(calls).toEqual([["acme", "sales", "1.0.0"]]);
   });
});

describe("a version's inputs and its re-check", () => {
   it("serves GET .../versions/{v}/inputs and POST .../versions/{v}/checks", async () => {
      const calls: unknown[][] = [];
      const app = buildRouteApp({
         versionController: {
            getInputs: async (...args: unknown[]) => {
               calls.push(["inputs", ...args]);
               return { inputs: [] } as never;
            },
            checkInputs: async (...args: unknown[]) => {
               calls.push(["checks", ...args]);
               return { inputs: [] } as never;
            },
         },
      });
      await request(app)
         .get(`${ENV}/packages/sales/versions/1.0.0/inputs`)
         .expect(200, { inputs: [] });
      await request(app)
         .post(`${ENV}/packages/sales/versions/1.0.0/checks`)
         .send({ mode: "refused" })
         .expect(200, { inputs: [] });
      expect(calls).toEqual([
         ["inputs", "acme", "sales", "1.0.0"],
         ["checks", "acme", "sales", "1.0.0", { mode: "refused" }],
      ]);
   });

   it("serves PUT .../versions/{v}/inputs, the host's push, with its body", async () => {
      const calls: unknown[][] = [];
      const app = buildRouteApp({
         versionController: {
            putInputs: async (...args: unknown[]) => {
               calls.push(args);
               return { inputs: [], appliedGeneration: 3 } as never;
            },
         },
      });
      const body = {
         generation: 3,
         handles: [
            {
               connectionName: "duckdb",
               handle: "t",
               verdict: "bound",
               reason: "healed",
            },
         ],
      };
      await request(app)
         .put(`${ENV}/packages/sales/versions/1.0.0/inputs`)
         .send(body)
         .expect(200, { inputs: [], appliedGeneration: 3 });
      expect(calls).toEqual([["acme", "sales", "1.0.0", body]]);
   });

   it("passes a publish's strict to the controller", async () => {
      const calls: unknown[][] = [];
      const app = buildRouteApp({
         packageController: {
            addPackage: async (...args: unknown[]) => {
               calls.push(args);
               return undefined as never;
            },
         },
      });
      await request(app)
         .post(`${ENV}/packages?strict=false`)
         .send({ name: "sales", location: "/tmp/sales" });
      await request(app)
         .post(`${ENV}/packages`)
         .send({ name: "sales", location: "/tmp/sales" });
      // The legacy alias mirrors it.
      await request(app)
         .post(`${API_PREFIX}/projects/acme/packages?strict=false`)
         .send({ name: "sales", location: "/tmp/sales" });
      await request(app)
         .post(`${API_PREFIX}/projects/acme/packages`)
         .send({ name: "sales", location: "/tmp/sales" });
      expect(calls.map((c) => c[2])).toEqual([
         false,
         undefined,
         false,
         undefined,
      ]);
   });
});
