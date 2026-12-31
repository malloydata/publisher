// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A connection create applies only to the connection its URL names, which is
// what a gateway authorizes by and what every check reads. A body naming
// another connection answers 400 before anything else, on /environments and
// on the legacy /projects alias alike; a body that omits its name, or repeats
// the URL's, is stored under the URL's.
import { describe, expect, it } from "bun:test";
import sinon from "sinon";
import request from "supertest";
import { BadRequestError } from "../errors";
import type { ConnectionAdmin } from "../service/server_root/environment_ports";
import { API_PREFIX, buildRouteApp } from "../test_helpers/route_app";
import { fakeOf } from "../test_helpers/store_fakes";
import { ConnectionController } from "./connection.controller";

const LAKE = {
   type: "ducklake",
   ducklakeConnection: {
      catalog: {
         postgresConnection: {
            host: "catalog.invalid",
            port: 5432,
            databaseName: "lake",
            userName: "u",
            password: "p",
         },
      },
   },
};

/** A controller whose service records each create instead of storing it. */
function controllerRecordingCreates(): {
   controller: ConnectionController;
   addConnection: sinon.SinonStub;
} {
   const controller = new ConnectionController(fakeOf<ConnectionAdmin>({}));
   const addConnection = sinon.stub().resolves();
   (
      controller as unknown as {
         connectionService: { addConnection: sinon.SinonStub };
      }
   ).connectionService = { addConnection } as never;
   return { controller, addConnection };
}

describe("creating a connection", () => {
   it("refuses a body naming another connection, before it reaches the service", async () => {
      const { controller, addConnection } = controllerRecordingCreates();
      await expect(
         controller.addConnection("env", "warehouse", {
            ...LAKE,
            name: "other",
         } as never),
      ).rejects.toThrow(BadRequestError);
      expect(addConnection.called).toBe(false);
   });

   it("refuses a reserved catalog name in the body under an allowed URL name", async () => {
      // The bypass: the reserved-name check read the URL's name while the
      // body's was stored.
      const { controller, addConnection } = controllerRecordingCreates();
      await expect(
         controller.addConnection("env", "okname", {
            ...LAKE,
            name: "system",
         } as never),
      ).rejects.toThrow(BadRequestError);
      expect(addConnection.called).toBe(false);
   });

   it("still refuses a reserved catalog name in the URL", async () => {
      const { controller, addConnection } = controllerRecordingCreates();
      await expect(
         controller.addConnection("env", "system", LAKE as never),
      ).rejects.toThrow(/DuckDB reserves/);
      expect(addConnection.called).toBe(false);
   });

   it("refuses a body name that is not a string", async () => {
      const { controller } = controllerRecordingCreates();
      await expect(
         controller.addConnection("env", "warehouse", {
            ...LAKE,
            name: 7,
         } as never),
      ).rejects.toThrow("The body's name must be a string.");
   });

   it.each([
      ["omits the name", {}],
      ["repeats the URL's name", { name: "warehouse" }],
   ])("stores the URL's name when the body %s", async (_label, extra) => {
      const { controller, addConnection } = controllerRecordingCreates();
      const result = await controller.addConnection("env", "warehouse", {
         ...LAKE,
         ...extra,
      } as never);
      expect(result.message).toContain('"warehouse"');
      expect(addConnection.calledOnce).toBe(true);
      expect(addConnection.firstCall.args[1]).toBe("warehouse");
      expect(addConnection.firstCall.args[2].name).toBe("warehouse");
   });

   it.each([
      ["/environments", `${API_PREFIX}/environments/env/connections/okname`],
      ["/projects", `${API_PREFIX}/projects/env/connections/okname`],
   ])("answers 400 over %s for a body naming another", async (_label, url) => {
      const { controller, addConnection } = controllerRecordingCreates();
      const res = await request(
         buildRouteApp({ connectionController: controller }),
      )
         .post(url)
         .send({ ...LAKE, name: "system" });
      expect(res.status).toBe(400);
      expect(addConnection.called).toBe(false);
   });

   it.each([
      ["/environments", `${API_PREFIX}/environments/env/connections/okname`],
      ["/projects", `${API_PREFIX}/projects/env/connections/okname`],
   ])("creates the URL's connection over %s", async (_label, url) => {
      const { controller, addConnection } = controllerRecordingCreates();
      const res = await request(
         buildRouteApp({ connectionController: controller }),
      )
         .post(url)
         .send(LAKE);
      expect(res.status).toBe(201);
      expect(addConnection.firstCall.args[2].name).toBe("okname");
   });
});
