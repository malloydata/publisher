// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The header's switch on a `.malloy` file's page. A report's file offers
 * Report / Code, and Report leads back to the report; any other file offers
 * Model / Code.
 */
import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, mock } from "bun:test";
import { MemoryRouter, Route, Routes, useLocation } from "react-router-dom";

let versions: { id: string }[];
let reportListing: { reports: { path: string }[]; settled: boolean };

const sdk = await import("@malloy-publisher/sdk");
mock.module("@malloy-publisher/sdk", () => ({
   ...sdk,
   usePackageVersions: () => ({
      versions,
      isPending: false,
      isError: false,
      refetch: () => {},
   }),
   useReportListing: () => reportListing,
}));

const { CodeViewToggle } = await import("./CodeViewToggle");

function Where() {
   const { pathname, search } = useLocation();
   return <div data-testid="where">{`${pathname}${search}`}</div>;
}

const renderAt = (url: string) =>
   render(
      <MemoryRouter initialEntries={[url]}>
         <Routes>
            <Route
               path="/:environmentName/:packageName/*"
               element={
                  <>
                     <CodeViewToggle />
                     <Where />
                  </>
               }
            />
         </Routes>
      </MemoryRouter>,
   );

const buttons = () =>
   screen.queryAllByRole("button").map((b) => b.textContent ?? "");
const where = () => screen.getByTestId("where").textContent;

beforeEach(() => {
   versions = [];
   reportListing = {
      reports: [{ path: "sales/q3.malloy" }],
      settled: true,
   };
});
afterEach(cleanup);

describe("CodeViewToggle on a file", () => {
   it("offers Report / Code on a report's file, and Report opens the report", () => {
      renderAt("/env/pkg/sales/q3.malloy?view=code");
      expect(buttons()).toEqual(["Report", "Code"]);
      fireEvent.click(screen.getByText("Report"));
      expect(where()).toBe("/env/pkg/sales/q3");
   });

   it("keeps the version on screen on the way back", () => {
      versions = [{ id: "1.0.0" }];
      renderAt("/env/pkg/1.0.0/sales/q3.malloy?view=code");
      fireEvent.click(screen.getByText("Report"));
      expect(where()).toBe("/env/pkg/1.0.0/sales/q3");
   });

   it("offers Model / Code on a file that is not a report", () => {
      renderAt("/env/pkg/sales/base.malloy?view=code&source=orders");
      expect(buttons()).toEqual(["Model", "Code"]);
      fireEvent.click(screen.getByText("Model"));
      expect(where()).toBe("/env/pkg/sales/base.malloy?source=orders");
   });

   it("offers Model / Code on a report whose route would open another file", () => {
      // `report.malloy.malloy`'s route is `report.malloy`, which opens that
      // file's Model view, not the report, so there is no Report to offer.
      reportListing = {
         reports: [{ path: "report.malloy.malloy" }],
         settled: true,
      };
      renderAt("/env/pkg/report.malloy.malloy?view=code");
      expect(buttons()).toEqual(["Model", "Code"]);
   });

   it("waits for the report listing before offering either", () => {
      reportListing = { reports: [], settled: false };
      renderAt("/env/pkg/sales/q3.malloy?view=code");
      expect(buttons()).toEqual([]);
   });
});

describe("CodeViewToggle on a report", () => {
   it("offers View code, which opens the report's file in the Code view", () => {
      renderAt("/env/pkg/sales/q3");
      fireEvent.click(screen.getByText("View code"));
      expect(where()).toBe("/env/pkg/sales/q3.malloy?view=code");
   });
});
