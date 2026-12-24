// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   onlineManager,
   QueryClient,
   QueryClientProvider,
} from "@tanstack/react-query";
import {
   act,
   fireEvent,
   render,
   renderHook,
   screen,
   waitFor,
} from "@testing-library/react";
import { describe, expect, it, mock } from "bun:test";
import type { ReactNode } from "react";
import type { OptionPage, OptionSearch } from "../../hooks/useSuggestOptions";
import { encodeFilterList } from "./filterValue";
import { GivenInput } from "./GivenInput";
import { useOptionSearch } from "./useOptionSearch";

const withClient = () => {
   const client = new QueryClient({
      defaultOptions: { queries: { retry: false } },
   });
   function Wrapper({ children }: { children: ReactNode }) {
      return (
         <QueryClientProvider client={client}>{children}</QueryClientProvider>
      );
   }
   return Wrapper;
};

/** A search whose answers the test releases, one text at a time and in any order. */
const controlledSearch = () => {
   const waiting = new Map<string, (page: OptionPage) => void>();
   /** The texts whose search is still running: neither answered nor cancelled. */
   const running = new Set<string>();
   const run = mock(
      (text: string, signal?: AbortSignal) =>
         new Promise<OptionPage>((resolve, reject) => {
            running.add(text);
            waiting.set(text, (page) => {
               running.delete(text);
               resolve(page);
            });
            signal?.addEventListener("abort", () => {
               running.delete(text);
               reject(signal.reason);
            });
         }),
   );
   const search: OptionSearch = { key: ["givenSuggestSearch", "MAKER"], run };
   const answer = (text: string, values: string[]) =>
      act(() => waiting.get(text)?.({ values, truncated: false }));
   return { search, run, answer, running };
};

describe("useOptionSearch", () => {
   it("asks nothing without a search: a list that fits filters in the browser", async () => {
      const { result } = renderHook(() => useOptionSearch(undefined, "gen"), {
         wrapper: withClient(),
      });
      await new Promise((resolve) => setTimeout(resolve, 300));
      expect(result.current).toEqual({
         active: false,
         searching: false,
         page: undefined,
         failed: false,
      });
   });

   it("waits for typing to pause, then asks once for what is typed", async () => {
      const { search, run } = controlledSearch();
      const { rerender } = renderHook(
         ({ typed }) => useOptionSearch(search, typed),
         { initialProps: { typed: "g" }, wrapper: withClient() },
      );
      rerender({ typed: "ge" });
      rerender({ typed: "gen" });
      await waitFor(() => expect(run).toHaveBeenCalledTimes(1));
      expect(run.mock.calls[0][0]).toBe("gen");
   });

   it("never shows an older text's answer over a newer one's, whichever lands first", async () => {
      const { search, run, answer } = controlledSearch();
      const { result, rerender } = renderHook(
         ({ typed }) => useOptionSearch(search, typed),
         { initialProps: { typed: "gen" }, wrapper: withClient() },
      );
      await waitFor(() => expect(run).toHaveBeenCalledTimes(1));
      rerender({ typed: "general" });
      await waitFor(() => expect(run).toHaveBeenCalledTimes(2));
      expect(result.current.searching).toBe(true);

      // The newer answer lands first, then the older one, late.
      await answer("general", ["General Motors, LLC"]);
      await waitFor(() =>
         expect(result.current.page?.values).toEqual(["General Motors, LLC"]),
      );
      await answer("gen", ["Genesis", "General Motors, LLC"]);
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(result.current.page?.values).toEqual(["General Motors, LLC"]);
      expect(result.current.searching).toBe(false);
   });

   it("reuses a text's answer when the reader types back to it", async () => {
      const { search, run, answer } = controlledSearch();
      const { result, rerender } = renderHook(
         ({ typed }) => useOptionSearch(search, typed),
         { initialProps: { typed: "gen" }, wrapper: withClient() },
      );
      await waitFor(() => expect(run).toHaveBeenCalledTimes(1));
      await answer("gen", ["Genesis"]);
      rerender({ typed: "gene" });
      await waitFor(() => expect(run).toHaveBeenCalledTimes(2));
      rerender({ typed: "gen" });
      await waitFor(() =>
         expect(result.current.page?.values).toEqual(["Genesis"]),
      );
      expect(run).toHaveBeenCalledTimes(2);
   });
});

describe("a search the reader has typed past", () => {
   it("is cancelled, so a name typed slowly has one search running, not one per letter", async () => {
      const { search, run, answer, running } = controlledSearch();
      const { result, rerender } = renderHook(
         ({ typed }) => useOptionSearch(search, typed),
         { initialProps: { typed: "g" }, wrapper: withClient() },
      );
      const texts = ["g", "ge", "gen", "gene", "gener"];
      for (const [i, typed] of texts.entries()) {
         rerender({ typed });
         await waitFor(() => expect(run).toHaveBeenCalledTimes(i + 1));
         expect([...running]).toEqual([typed]);
      }
      expect(run.mock.calls.map(([, signal]) => signal?.aborted)).toEqual([
         true,
         true,
         true,
         true,
         false,
      ]);
      await answer("gener", ["General Motors, LLC"]);
      await waitFor(() =>
         expect(result.current.page?.values).toEqual(["General Motors, LLC"]),
      );
      expect(result.current.failed).toBe(false);
   });

   it("is cancelled at the next keystroke, when the box is cleared, and when the picker goes away", async () => {
      const { search, run, running } = controlledSearch();
      const { result, rerender, unmount } = renderHook(
         ({ typed }) => useOptionSearch(search, typed),
         { initialProps: { typed: "gen" }, wrapper: withClient() },
      );
      await waitFor(() => expect([...running]).toEqual(["gen"]));
      rerender({ typed: "gene" });
      expect([...running]).toEqual([]);
      expect(result.current).toMatchObject({ searching: true, failed: false });

      await waitFor(() => expect([...running]).toEqual(["gene"]));
      rerender({ typed: "" });
      expect([...running]).toEqual([]);

      rerender({ typed: "ford" });
      await waitFor(() => expect([...running]).toEqual(["ford"]));
      unmount();
      expect([...running]).toEqual([]);
      expect(run).toHaveBeenCalledTimes(3);
   });

   it("is asked again when the reader types back to it, and is not a failure", async () => {
      const { search, run, answer } = controlledSearch();
      const { result, rerender } = renderHook(
         ({ typed }) => useOptionSearch(search, typed),
         { initialProps: { typed: "gen" }, wrapper: withClient() },
      );
      await waitFor(() => expect(run).toHaveBeenCalledTimes(1));
      rerender({ typed: "gene" });
      await waitFor(() => expect(run).toHaveBeenCalledTimes(2));
      rerender({ typed: "gen" });
      await waitFor(() => expect(run).toHaveBeenCalledTimes(3));
      expect(result.current.failed).toBe(false);
      await answer("gen", ["Genesis"]);
      await waitFor(() =>
         expect(result.current.page?.values).toEqual(["Genesis"]),
      );
   });

   it("waits for the pause again when a letter is typed and taken back", async () => {
      const { search, run } = controlledSearch();
      const { rerender } = renderHook(
         ({ typed }) => useOptionSearch(search, typed),
         { initialProps: { typed: "gen" }, wrapper: withClient() },
      );
      await waitFor(() => expect(run).toHaveBeenCalledTimes(1));
      for (let i = 0; i < 4; i++) {
         rerender({ typed: "gene" });
         rerender({ typed: "gen" });
      }
      await new Promise((resolve) => setTimeout(resolve, 100));
      expect(run).toHaveBeenCalledTimes(1);
      await waitFor(() => expect(run).toHaveBeenCalledTimes(2));
   });

   it("shows as searching, not failed, while a text that failed is asked again", async () => {
      let calls = 0;
      const run = mock(async (_text: string) => {
         if (++calls === 1) throw new Error("down");
         return new Promise<OptionPage>(() => {});
      });
      const search: OptionSearch = { key: ["k"], run };
      const { result, rerender } = renderHook(
         ({ typed }) => useOptionSearch(search, typed),
         { initialProps: { typed: "gen" }, wrapper: withClient() },
      );
      await waitFor(() => expect(result.current.failed).toBe(true));
      rerender({ typed: "gene" });
      await waitFor(() => expect(run).toHaveBeenCalledTimes(2));
      rerender({ typed: "gen" });
      await waitFor(() => expect(run).toHaveBeenCalledTimes(3));
      expect(result.current).toMatchObject({ searching: true, failed: false });
   });

   it("is cancelled while the browser is offline too", async () => {
      const { search, running } = controlledSearch();
      onlineManager.setOnline(false);
      try {
         const { rerender, unmount } = renderHook(
            ({ typed }) => useOptionSearch(search, typed),
            { initialProps: { typed: "g" }, wrapper: withClient() },
         );
         await waitFor(() => expect([...running]).toEqual(["g"]));
         rerender({ typed: "ge" });
         await waitFor(() => expect([...running]).toEqual(["ge"]));
         unmount();
         expect([...running]).toEqual([]);
      } finally {
         onlineManager.setOnline(true);
      }
   });

   it("reports a failure to a host whose client only announces new data", async () => {
      const client = new QueryClient({
         defaultOptions: { queries: { notifyOnChangeProps: ["data"] } },
      });
      const run = async () => {
         throw new Error("down");
      };
      const { result } = renderHook(
         () => useOptionSearch({ key: ["k"], run }, "gen"),
         {
            wrapper: ({ children }: { children: ReactNode }) => (
               <QueryClientProvider client={client}>
                  {children}
               </QueryClientProvider>
            ),
         },
      );
      await waitFor(() => expect(result.current.failed).toBe(true));
   });

   it("reports a failed refresh of an old answer, and recovers when one succeeds", async () => {
      const client = new QueryClient();
      const old = { values: ["Old"], truncated: false };
      const key = ["k"];
      client.setQueryData([...key, "gen"], old, { updatedAt: 1 });
      let fails = true;
      const run = mock(async (text: string) => {
         if (fails) throw new Error("down");
         return { values: [text], truncated: false };
      });
      const { result, rerender } = renderHook(
         ({ typed }) => useOptionSearch({ key, run }, typed),
         {
            initialProps: { typed: "gen" },
            wrapper: ({ children }: { children: ReactNode }) => (
               <QueryClientProvider client={client}>
                  {children}
               </QueryClientProvider>
            ),
         },
      );
      await waitFor(() => expect(result.current.failed).toBe(true));
      expect(result.current.page).toBeUndefined();
      fails = false;
      rerender({ typed: "" });
      rerender({ typed: "gen" });
      await waitFor(() => expect(result.current.page?.values).toEqual(["gen"]));
      expect(result.current.failed).toBe(false);
   });

   it("keeps running while another picker still waits on the same search", async () => {
      const { search, run, answer, running } = controlledSearch();
      const Wrapper = withClient();
      const { result, rerender } = renderHook(
         ({ first }) => ({
            first: useOptionSearch(search, first),
            second: useOptionSearch(search, "gen"),
         }),
         { initialProps: { first: "gen" }, wrapper: Wrapper },
      );
      await waitFor(() => expect(run).toHaveBeenCalledTimes(1));
      rerender({ first: "" });
      expect([...running]).toEqual(["gen"]);
      await answer("gen", ["Genesis"]);
      await waitFor(() =>
         expect(result.current.second.page?.values).toEqual(["Genesis"]),
      );
   });

   it("reports a search that failed, and does not send it again by itself", async () => {
      const run = mock(async () => {
         throw new Error("down");
      });
      const { result } = renderHook(
         () => useOptionSearch({ key: ["k"], run }, "gen"),
         {
            // A client with react-query's default of three retries.
            wrapper: ({ children }: { children: ReactNode }) => (
               <QueryClientProvider client={new QueryClient()}>
                  {children}
               </QueryClientProvider>
            ),
         },
      );
      await waitFor(() => expect(result.current.failed).toBe(true));
      expect(run).toHaveBeenCalledTimes(1);
   });
});

describe("GivenInput over a cut-off list", () => {
   const MAKER = {
      name: "MAKER",
      type: "filter<string>",
      control: "select" as const,
      label: "Manufacturer",
   };
   // The first thousand, alphabetically: "General Motors, LLC" is not among them.
   const firstThousand = Array.from(
      { length: 1000 },
      (_, i) => `A${String(i).padStart(4, "0")}`,
   );

   it("finds a value past the cutoff by searching the server, and picking it filters by it", async () => {
      const run = mock(async (text: string) => ({
         values: text.toLowerCase().includes("general")
            ? ["General Motors, LLC"]
            : [],
         truncated: false,
      }));
      const onChange = mock((_next: unknown) => {});
      const Wrapper = withClient();
      render(
         <Wrapper>
            <GivenInput
               given={MAKER}
               value={undefined}
               onChange={onChange}
               options={firstThousand}
               optionsTruncated
               optionSearch={{ key: ["givenSuggestSearch", "MAKER"], run }}
            />
         </Wrapper>,
      );
      const box = screen.getByRole("combobox", { name: "Manufacturer" });
      fireEvent.focus(box);
      fireEvent.change(box, { target: { value: "General Motors" } });

      const option = await screen.findByRole("option", {
         name: "General Motors, LLC",
      });
      expect(run.mock.calls.at(-1)?.[0]).toBe("General Motors");
      fireEvent.click(option);
      // The filter that matches exactly that value, as the control row sends it.
      expect(onChange).toHaveBeenCalledWith(
         encodeFilterList(["General Motors, LLC"]),
      );
   });

   it("cancels the search when the list is closed, and searches again when it is reopened", async () => {
      const { search, run, running } = controlledSearch();
      const Wrapper = withClient();
      render(
         <Wrapper>
            <GivenInput
               given={MAKER}
               value={undefined}
               onChange={() => {}}
               options={firstThousand}
               optionsTruncated
               optionSearch={search}
            />
         </Wrapper>,
      );
      const box = screen.getByRole("combobox", { name: "Manufacturer" });
      fireEvent.focus(box);
      fireEvent.change(box, { target: { value: "General" } });
      await waitFor(() => expect([...running]).toEqual(["General"]));
      fireEvent.keyDown(box, { key: "Escape" });
      expect([...running]).toEqual([]);
      fireEvent.keyDown(box, { key: "ArrowDown" });
      await waitFor(() => expect([...running]).toEqual(["General"]));
      expect(run).toHaveBeenCalledTimes(2);
   });

   it("says the list is partial before anything is typed", async () => {
      const Wrapper = withClient();
      render(
         <Wrapper>
            <GivenInput
               given={MAKER}
               value={undefined}
               onChange={() => {}}
               options={firstThousand}
               optionsTruncated
               optionSearch={{
                  key: ["givenSuggestSearch", "MAKER"],
                  run: async () => ({ values: [], truncated: false }),
               }}
            />
         </Wrapper>,
      );
      fireEvent.mouseDown(
         screen.getByRole("combobox", { name: "Manufacturer" }),
      );
      expect((await screen.findByRole("note")).textContent).toBe(
         "Showing the first 1,000 values. Type to search them all.",
      );
   });

   it("for a named query, filters what it has and says a value can still be typed", async () => {
      render(
         <GivenInput
            given={MAKER}
            value={undefined}
            onChange={() => {}}
            options={firstThousand}
            optionsTruncated
         />,
      );
      fireEvent.mouseDown(
         screen.getByRole("combobox", { name: "Manufacturer" }),
      );
      expect((await screen.findByRole("note")).textContent).toBe(
         "Showing the first 1,000 values. A value not listed can still be typed.",
      );
   });

   it("adds no footnote to a list that is whole", async () => {
      render(
         <GivenInput
            given={MAKER}
            value={undefined}
            onChange={() => {}}
            options={["Ford", "General Motors, LLC"]}
         />,
      );
      fireEvent.mouseDown(
         screen.getByRole("combobox", { name: "Manufacturer" }),
      );
      await screen.findByRole("option", { name: "Ford" });
      expect(screen.queryByRole("note")).toBeNull();
   });
});
