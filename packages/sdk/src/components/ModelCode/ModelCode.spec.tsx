// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, mock } from "bun:test";
import {
   cacheKeys,
   clearCache,
   mockServerProvider,
   serverWrapper,
   TEST_SERVER,
} from "../../../test/serverProvider";

const sourceText = `import "shared/base.malloy"

source: sites is base extend {
  dimension: region is upper(raw_region)
}
`;
let answer: () => Promise<{ data: unknown }> = () =>
   Promise.resolve({ data: { sourceText } });
const getModel = mock((..._args: unknown[]) => answer());
mockServerProvider({ models: { getModel } });

const { ModelCode } = await import("./ModelCode");

const URI = "publisher://environments/env/packages/pkg/models/index.malloy";
const scrolled: Element[] = [];
const originalScroll = HTMLElement.prototype.scrollIntoView;

beforeEach(() => {
   clearCache();
   getModel.mockClear();
   scrolled.length = 0;
   answer = () => Promise.resolve({ data: { sourceText } });
   HTMLElement.prototype.scrollIntoView = function (this: HTMLElement) {
      scrolled.push(this);
   };
});

afterEach(() => {
   HTMLElement.prototype.scrollIntoView = originalScroll;
});

describe("ModelCode", () => {
   it("asks for hidden text only when told to", async () => {
      render(<ModelCode resourceUri={URI} />, { wrapper: serverWrapper });
      await screen.findByTestId("model-code");
      expect(getModel.mock.calls[0][4]).toBeFalsy();
      clearCache();
      render(<ModelCode resourceUri={URI} includeHiddenFilesAndSources />, {
         wrapper: serverWrapper,
      });
      await waitFor(() => expect(getModel).toHaveBeenCalledTimes(2));
      expect(getModel.mock.calls[1][4]).toBe(true);
   });

   it("links an import to the imported file's page, routed by the host", async () => {
      const onNavigate = mock((..._args: unknown[]) => {});
      render(
         <ModelCode
            resourceUri={URI}
            importHref={(path) => `/env/pkg/${path}?view=code`}
            onNavigate={onNavigate}
         />,
         { wrapper: serverWrapper },
      );
      // Highlighting redraws every line, so a link found before it lands is
      // a stale element that a click no longer reaches.
      await waitFor(() =>
         expect(screen.getByTestId("model-code").dataset.highlighted).toBe(
            "true",
         ),
      );
      const link = screen.getByTestId("model-code-import");
      expect(link.textContent).toBe("shared/base.malloy");
      expect(link.getAttribute("href")).toBe(
         "/env/pkg/shared/base.malloy?view=code",
      );
      fireEvent.click(link);
      expect(onNavigate.mock.calls[0][0]).toBe(
         "/env/pkg/shared/base.malloy?view=code",
      );
   });

   it("scrolls to and marks the named source's declaration", async () => {
      const { container } = render(
         <ModelCode resourceUri={URI} sourceName="sites" />,
         { wrapper: serverWrapper },
      );
      await waitFor(() => expect(scrolled.length).toBeGreaterThan(0));
      expect(scrolled[0].getAttribute("data-line")).toBe("3");
      const marked = [...container.querySelectorAll("[data-marked]")].map(
         (el) => el.getAttribute("data-line"),
      );
      expect(marked).toEqual(["3", "4", "5"]);
   });

   it("says so when the file does not declare the source", async () => {
      render(<ModelCode resourceUri={URI} sourceName="base" />, {
         wrapper: serverWrapper,
      });
      expect(
         (await screen.findByTestId("model-code-not-declared")).textContent,
      ).toBe("base is not declared in this file.");
   });

   it("names a hidden file as off the surface, not as an error", async () => {
      answer = () =>
         Promise.reject(
            Object.assign(new Error("404"), { response: { status: 404 } }),
         );
      render(<ModelCode resourceUri={URI} />, { wrapper: serverWrapper });
      expect(await screen.findByTestId("model-code-off-surface")).toBeTruthy();
   });

   it("says the text was withheld when the server sends none", async () => {
      answer = () => Promise.resolve({ data: {} });
      render(<ModelCode resourceUri={URI} />, { wrapper: serverWrapper });
      expect(
         (await screen.findByTestId("model-code-withheld")).textContent,
      ).toContain("names a source the package does not publish");
   });

   it("links every import on a line", async () => {
      answer = () =>
         Promise.resolve({
            data: { sourceText: 'import "a.malloy"; import "b.malloy"\n' },
         });
      render(
         <ModelCode
            resourceUri={URI}
            importHref={(path) => `/env/pkg/${path}?view=code`}
         />,
         { wrapper: serverWrapper },
      );
      await waitFor(() =>
         expect(screen.getByTestId("model-code").dataset.highlighted).toBe(
            "true",
         ),
      );
      await waitFor(() =>
         expect(screen.getAllByTestId("model-code-import")).toHaveLength(2),
      );
      expect(
         screen
            .getAllByTestId("model-code-import")
            .map((link) => link.getAttribute("href")),
      ).toEqual(["/env/pkg/a.malloy?view=code", "/env/pkg/b.malloy?view=code"]);
   });

   it("leaves a modified click to the browser", async () => {
      const onNavigate = mock((..._args: unknown[]) => {});
      render(
         <ModelCode
            resourceUri={URI}
            importHref={(path) => `/env/pkg/${path}?view=code`}
            onNavigate={onNavigate}
         />,
         { wrapper: serverWrapper },
      );
      await waitFor(() =>
         expect(screen.getByTestId("model-code").dataset.highlighted).toBe(
            "true",
         ),
      );
      const link = await screen.findByTestId("model-code-import");
      for (const modifier of [
         { metaKey: true },
         { ctrlKey: true },
         { shiftKey: true },
         { altKey: true },
         { button: 1 },
      ]) {
         // fireEvent returns false when the handler cancelled the default.
         expect(fireEvent.click(link, modifier)).toBe(true);
      }
      expect(onNavigate).not.toHaveBeenCalled();
      expect(fireEvent.click(link)).toBe(false);
      expect(onNavigate).toHaveBeenCalledTimes(1);
   });

   it("keys its read by the server, and passes the request a signal", async () => {
      render(<ModelCode resourceUri={URI} />, { wrapper: serverWrapper });
      await screen.findByTestId("model-code");
      const keys = cacheKeys("model-viewer-sources");
      expect(keys).toHaveLength(1);
      expect(keys[0]).toContain(TEST_SERVER);
      // The parts it reads, then the request's options.
      expect(getModel.mock.calls[0][6]).toEqual([
         "content",
         "modelInfo",
         "sourceInfos",
      ]);
      const options = getModel.mock.calls[0][7] as { signal?: unknown };
      expect(options?.signal).toBeInstanceOf(AbortSignal);
   });
});
