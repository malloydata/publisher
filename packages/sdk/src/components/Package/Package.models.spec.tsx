// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The package page's Models list: the files the package publishes, and, for a
 * reader the host lets read hidden files, the files its `index.malloy` hides,
 * each marked Private, with the root `index.malloy` marked Public.
 */
import { fireEvent, render, screen } from "@testing-library/react";
import { beforeEach, expect, it, mock } from "bun:test";
import {
   clearCache,
   mockServerProvider,
   pending,
   serverWrapper,
   noVersions,
} from "../../../test/serverProvider";

const listModels = mock(
   (
      _environmentName: string,
      _packageName: string,
      _versionId?: string,
      includeHidden?: boolean,
   ) =>
      Promise.resolve({
         data: includeHidden
            ? [
                 { path: "customers.malloy", isHidden: true },
                 { path: "index.malloy", isHidden: false },
              ]
            : [{ path: "index.malloy", isHidden: false }],
      }),
);

mockServerProvider({
   versions: noVersions,
   packages: { getPackage: () => Promise.resolve({ data: { name: "pkg" } }) },
   models: { listModels },
   reports: { listReports: () => Promise.resolve({ data: [] }) },
   databases: { listDatabases: () => Promise.resolve({ data: [] }) },
   dataApps: { listDataApps: () => Promise.resolve({ data: [] }) },
   workflows: { listWorkflows: () => Promise.resolve({ data: [] }) },
   skillSets: { listSkillSets: () => Promise.resolve({ data: [] }) },
   materializations: { listMaterializations: pending },
});

const { default: Package } = await import("./Package");

beforeEach(() => {
   clearCache();
   listModels.mockClear();
});

it("lists only the published files, unmarked, without the flag", async () => {
   render(<Package resourceUri="publisher://environments/env/packages/pkg" />, {
      wrapper: serverWrapper,
   });

   expect(
      await screen.findByRole("button", { name: "index.malloy" }),
   ).toBeTruthy();
   expect(listModels.mock.calls[0]).toEqual([
      "env",
      "pkg",
      undefined,
      undefined,
   ]);
   expect(screen.queryByText("customers.malloy")).toBeNull();
   expect(screen.queryByText("Private")).toBeNull();
   expect(screen.queryByText("Public")).toBeNull();
});

it("lists the hidden files marked Private after index.malloy, marked Public, and opens one as hidden", async () => {
   const onOpenModel = mock(
      (_request: { path: string; isHidden: boolean }) => {},
   );
   render(
      <Package
         resourceUri="publisher://environments/env/packages/pkg"
         includeHiddenFilesAndSources
         onOpenModel={onOpenModel}
      />,
      { wrapper: serverWrapper },
   );

   const hidden = await screen.findByRole("button", {
      name: "customers.malloy, Private: index.malloy doesn't export this file, so only people who can edit the package see it.",
   });
   expect(listModels.mock.calls[0]).toEqual(["env", "pkg", undefined, true]);
   const published = screen.getByRole("button", {
      name: /^index\.malloy, Public: /,
   });
   expect(screen.getByText("Private")).toBeTruthy();
   expect(screen.getByText("Public")).toBeTruthy();
   // The published root leads the list.
   expect(
      screen
         .getAllByRole("button", { name: /\.malloy/ })
         .map((row) => row.textContent?.replace(/(Public|Private)$/, "")),
   ).toEqual(["index.malloy", "customers.malloy"]);

   fireEvent.click(hidden);
   fireEvent.click(published);
   expect(onOpenModel.mock.calls.map((call) => call[0])).toEqual([
      { path: "customers.malloy", isHidden: true },
      { path: "index.malloy", isHidden: false },
   ]);
});
