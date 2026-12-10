// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { cleanup, fireEvent, render } from "@testing-library/react";
import { afterEach, describe, expect, it } from "bun:test";
import type { Connection } from "../../client";
import EditConnectionDialog from "./EditConnectionDialog";

afterEach(cleanup);

/** Opens the edit dialog for `connection` and returns the rendered user box. */
function userInput(connection: Connection): HTMLInputElement {
   const view = render(
      <EditConnectionDialog
         connection={connection}
         onSubmit={async () => undefined}
         isSubmitting={false}
      />,
   );
   fireEvent.click(
      view.getByRole("menuitem", {
         name: `Edit connection ${connection.name}`,
      }),
   );
   const input = document.querySelector<HTMLInputElement>("input#user");
   if (!input) throw new Error("the form rendered no user field");
   return input;
}

describe("EditConnectionDialog: a SQL Server service principal", () => {
   it("does not require a user, so the browser lets Save through", () => {
      // The form has no noValidate, so an HTML `required` on an empty box
      // stops submit before the dialog's own checks run.
      const input = userInput({
         name: "fabric",
         type: "sqlserver",
         sqlserverConnection: {
            server: "ws.datawarehouse.fabric.microsoft.com",
            database: "lake",
            authentication: "azure-service-principal",
            tenantId: "t",
            clientId: "c",
         },
         withheldFields: ["sqlserverConnection.clientSecret"],
      } as Connection);
      expect(input.required).toBe(false);
   });

   it("still requires a user for a SQL login that has none stored", () => {
      const input = userInput({
         name: "ms",
         type: "sqlserver",
         sqlserverConnection: { server: "h", database: "d" },
      } as Connection);
      expect(input.required).toBe(true);
   });
});
