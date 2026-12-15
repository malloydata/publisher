// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A private file's Model view. For the reader the Code view shows hidden files
 * to (`codeViewRead`: a package with no versions, in the watched environment;
 * its cases are pinned in codeView.spec.ts), the page reads and runs the file
 * with the hidden-files flag, under a line naming the published sources. For
 * anyone else it never sends the flag, so the server's 404 for a hidden file
 * stands.
 */
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, mock } from "bun:test";
import { MemoryRouter } from "react-router-dom";

const info = (name: string) => JSON.stringify({ kind: "source", name });

const listModels = mock(() =>
   Promise.resolve({
      data: [
         { path: "index.malloy", isHidden: false },
         { path: "orders.malloy", isHidden: true },
      ],
   }),
);
const getModel = mock((_env: string, _pkg: string, path: string) =>
   Promise.resolve({
      data: {
         sourceInfos:
            path === "index.malloy"
               ? [info("customers"), info("orders")]
               : [info("orders"), info("orders_base")],
      },
   }),
);
const modelProps: { includeHiddenFilesAndSources?: boolean }[] = [];

const sdk = await import("@malloy-publisher/sdk");
mock.module("@malloy-publisher/sdk", () => ({
   ...sdk,
   useServer: () => ({
      server: "http://localhost/api/v0",
      apiClients: { models: { listModels, getModel } },
   }),
   // Stands in for the Explorer and the model viewer: what matters here is
   // whether the page asks them to read and run hidden files.
   Model: (props: { includeHiddenFilesAndSources?: boolean }) => {
      modelProps.push(props);
      return (
         <div data-testid="model">
            {`hidden=${props.includeHiddenFilesAndSources === true}`}
         </div>
      );
   },
}));

const { default: ModelFileView } = await import("./ModelFileView");

const open = (
   modelPath: string,
   includeHiddenFilesAndSources = true,
   versionSegment?: string,
) =>
   render(
      <QueryClientProvider client={new QueryClient()}>
         <MemoryRouter>
            <ModelFileView
               environmentName="env"
               packageName="pkg"
               modelPath={modelPath}
               versionId={versionSegment}
               versionSegment={versionSegment}
               read={{ ready: true, includeHiddenFilesAndSources }}
            />
         </MemoryRouter>
      </QueryClientProvider>,
   );

beforeEach(() => {
   modelProps.length = 0;
   listModels.mockClear();
   getModel.mockClear();
});

describe("a private file's Model view", () => {
   it("reads and runs the file, under a line naming the published sources, in a package you are editing", async () => {
      open("orders.malloy");

      expect((await screen.findByTestId("model")).textContent).toBe(
         "hidden=true",
      );
      expect(screen.getByTestId("private-model-note").textContent).toBe(
         "This file is private to the package: people and agents outside it query its sources through index.malloy: orders",
      );
      expect(
         screen.getByRole("link", { name: "orders" }).getAttribute("href"),
      ).toBe("/env/pkg/index.malloy?source=orders");
      // The page never asks the Explorer for a plain read of a hidden file.
      expect(modelProps.every((p) => p.includeHiddenFilesAndSources)).toBe(
         true,
      );
   });

   it("leaves a published file exactly as it was", async () => {
      open("index.malloy");

      expect((await screen.findByTestId("model")).textContent).toBe(
         "hidden=false",
      );
      expect(screen.queryByTestId("private-model-note")).toBeNull();
   });

   it("never sends the flag where the Code view's rule refuses hidden files", async () => {
      open("orders.malloy", false);

      expect((await screen.findByTestId("model")).textContent).toBe(
         "hidden=false",
      );
      expect(screen.queryByTestId("private-model-note")).toBeNull();
      expect(listModels).not.toHaveBeenCalled();
   });

   it("never sends the flag on a published version", async () => {
      open("orders.malloy", false, "1.0.0");

      expect((await screen.findByTestId("model")).textContent).toBe(
         "hidden=false",
      );
      expect(screen.queryByTestId("private-model-note")).toBeNull();
      await waitFor(() => expect(listModels).not.toHaveBeenCalled());
   });
});
