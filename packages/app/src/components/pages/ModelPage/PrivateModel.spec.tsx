// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The line above a private file's Model view: people and agents outside the
 * package query its sources through the published file, linked from it.
 */
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import {
   fireEvent,
   render,
   renderHook,
   screen,
   waitFor,
} from "@testing-library/react";
import { describe, expect, it, mock } from "bun:test";
import type { ReactNode } from "react";

const info = (name: string) => JSON.stringify({ kind: "source", name });
const listModels = mock(() =>
   Promise.resolve({
      data: [
         { path: "index.malloy", isHidden: false },
         { path: "orders.malloy", isHidden: true },
      ],
   }),
);
const getModel = mock(
   (_env: string, _pkg: string, path: string, _v?: string, hidden?: boolean) =>
      Promise.resolve({
         data: {
            sourceInfos:
               path === "index.malloy"
                  ? [info("customers"), info("orders")]
                  : hidden
                    ? [info("orders"), info("orders_base")]
                    : [],
         },
      }),
);
const sdk = await import("@malloy-publisher/sdk");
mock.module("@malloy-publisher/sdk", () => ({
   ...sdk,
   useServer: () => ({
      server: "http://localhost/api/v0",
      apiClients: { models: { listModels, getModel } },
   }),
}));

const {
   publishedSourceHref,
   publishedSourcesFor,
   PrivateModelNote,
   usePrivateFile,
} = await import("./PrivateModel");

describe("publishedSourcesFor", () => {
   it("offers the published sources the file declares, in the published order", () => {
      expect(
         publishedSourcesFor(
            ["checklists", "observations"],
            ["species", "sites", "observations", "checklists"],
         ),
      ).toEqual(["observations", "checklists"]);
   });

   it("offers every published source for a file that publishes none of its own", () => {
      expect(
         publishedSourcesFor(
            ["observations_base"],
            ["species", "observations"],
         ),
      ).toEqual(["species", "observations"]);
   });
});

it("says the file is private to the package and links each source to the published file", () => {
   const onNavigate = mock(() => {});
   render(
      <PrivateModelNote
         sources={["observations", "checklists"]}
         sourceHref={(source) => `/env/pkg/index.malloy?source=${source}`}
         onNavigate={onNavigate}
      />,
   );
   expect(screen.getByTestId("private-model-note").textContent).toBe(
      "This file is private to the package: people and agents outside it query its sources through index.malloy: observations · checklists",
   );
   const link = screen.getByRole("link", { name: "checklists" });
   expect(link.getAttribute("href")).toBe(
      "/env/pkg/index.malloy?source=checklists",
   );
   expect(
      screen.getByRole("link", { name: "observations" }).getAttribute("href"),
   ).toBe("/env/pkg/index.malloy?source=observations");
   // A plain click is routed once, and the anchor's own navigation is
   // cancelled, so the page is not also loaded by the browser.
   expect(fireEvent.click(link)).toBe(false);
   expect(onNavigate).toHaveBeenCalledTimes(1);
   // A modified click is left to the browser: not routed, not cancelled.
   expect(fireEvent.click(link, { metaKey: true })).toBe(true);
   expect(fireEvent.click(link, { ctrlKey: true })).toBe(true);
   expect(onNavigate).toHaveBeenCalledTimes(1);
});

describe("publishedSourceHref", () => {
   it("keeps the page's givens and replaces only the source", () => {
      expect(
         publishedSourceHref(
            "/env/pkg/index.malloy",
            "?min_price=100&source=orders_base",
            "orders",
         ),
      ).toBe("/env/pkg/index.malloy?min_price=100&source=orders");
   });

   it("names just the source when the page has no query string", () => {
      expect(publishedSourceHref("/env/pkg/index.malloy", "", "orders")).toBe(
         "/env/pkg/index.malloy?source=orders",
      );
   });
});

const wrapper = ({ children }: { children: ReactNode }) => (
   <QueryClientProvider client={new QueryClient()}>
      {children}
   </QueryClientProvider>
);
const args = (modelPath: string, enabled = true) => ({
   environmentName: "env",
   packageName: "pkg",
   modelPath,
   versionId: undefined,
   enabled,
});

describe("usePrivateFile", () => {
   it("names a hidden file's published sources, reading it with the hidden-files flag", async () => {
      const { result } = renderHook(
         () => usePrivateFile(args("orders.malloy")),
         {
            wrapper,
         },
      );
      await waitFor(() =>
         expect(result.current).toEqual({
            state: "private",
            sources: ["orders"],
         }),
      );
      expect(listModels).toHaveBeenCalledWith("env", "pkg", undefined, true);
      // Only what it compares: each file's sourceInfos.
      expect(getModel).toHaveBeenCalledWith(
         "env",
         "pkg",
         "orders.malloy",
         undefined,
         true,
         undefined,
         ["sourceInfos"],
      );
   });

   it("leaves the published file to the Model view", async () => {
      const { result } = renderHook(
         () => usePrivateFile(args("index.malloy")),
         {
            wrapper,
         },
      );
      await waitFor(() => expect(result.current).toEqual({ state: "public" }));
   });

   it("asks nothing where the caller may not read hidden files", () => {
      listModels.mockClear();
      const { result } = renderHook(
         () => usePrivateFile(args("orders.malloy", false)),
         { wrapper },
      );
      expect(result.current).toEqual({ state: "public" });
      expect(listModels).not.toHaveBeenCalled();
   });
});
