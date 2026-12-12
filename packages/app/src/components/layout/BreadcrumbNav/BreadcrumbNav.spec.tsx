// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The breadcrumb's last crumb. On a report's file in the Code view it names
 * the report and leads to it; on any other file it names the file.
 */
import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, mock } from "bun:test";
import {
   MemoryRouter,
   Route,
   Routes,
   useLocation,
   useNavigate,
} from "react-router-dom";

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
   // The app's router, not the bundled SDK's copy of it.
   useRouterClickHandler: () => {
      const navigate = useNavigate();
      return (to: string) => navigate(to);
   },
}));

const { default: BreadcrumbNav } = await import("./BreadcrumbNav");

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
                     <BreadcrumbNav />
                     <Where />
                  </>
               }
            />
         </Routes>
      </MemoryRouter>,
   );

const current = () =>
   screen
      .getAllByRole("button")
      .find((b) => b.getAttribute("aria-current") === "page");
const where = () => screen.getByTestId("where").textContent;

beforeEach(() => {
   versions = [];
   reportListing = { reports: [{ path: "sales/q3.malloy" }], settled: true };
});
afterEach(cleanup);

describe("BreadcrumbNav on a file's Code view", () => {
   it("names a report's file by the report, and leads to the report", () => {
      versions = [{ id: "1.0.0" }];
      renderAt("/env/pkg/1.0.0/sales/q3.malloy?view=code");
      expect(current()?.textContent).toBe("sales/q3");
      fireEvent.click(current()!);
      expect(where()).toBe("/env/pkg/1.0.0/sales/q3");
   });

   it("names any other file by its path", () => {
      renderAt("/env/pkg/sales/base.malloy?view=code");
      expect(current()?.textContent).toBe("sales/base.malloy");
      fireEvent.click(current()!);
      expect(where()).toBe("/env/pkg/sales/base.malloy");
   });

   it("names a report's file by its path in the Model view", () => {
      renderAt("/env/pkg/sales/q3.malloy");
      expect(current()?.textContent).toBe("sales/q3.malloy");
   });
});
