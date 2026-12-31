// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { QueryClientContext, QueryObserver } from "@tanstack/react-query";
import { useContext, useEffect, useState } from "react";
import type { OptionPage, OptionSearch } from "../../hooks/useSuggestOptions";
import { RETRY_WHILE_STARTING } from "../../utils/queryClient";

/** How long typing has to pause before the server is asked. */
export const OPTION_SEARCH_DEBOUNCE_MS = 250;

/** How long a search's answer is reused for the same text: option lists change with the data, not the page. */
const SEARCH_STALE_MS = 5 * 60 * 1000;

export interface OptionSearchState {
   /** Text is typed and the list is cut off, so what is offered comes from the server. */
   active: boolean;
   /** Waiting on the server for the text as it is now: still debouncing, or in flight. */
   searching: boolean;
   /** The server's answer for exactly the text as it is now. Undefined until it has one. */
   page: OptionPage | undefined;
   /** The search for the text as it is now failed. */
   failed: boolean;
}

/**
 * Search a cut-off option list on the server as the reader types.
 *
 * Without `search` (a list that was not cut off, or a named query that cannot
 * be searched) this is inert and sends nothing: the picker filters the list it
 * has in the browser, as before.
 *
 * Each search is cached under the suggest's key plus the text, in the page's
 * query client, so typing back to an earlier text reuses its answer. An answer
 * is shown only for the text it was asked for.
 *
 * Typing on cancels the search in flight, so one picker has at most one
 * request open. A search another picker is also waiting on keeps running until
 * neither is.
 *
 * Reads the query client from context rather than requiring one: a picker
 * rendered outside a provider (a test, a host without react-query) has no
 * cache, and gets no server search rather than an error.
 */
export function useOptionSearch(
   search: OptionSearch | undefined,
   typed: string,
): OptionSearchState {
   const client = useContext(QueryClientContext);
   const text = typed.trim();
   // Empty at first, so even the first text waits for typing to pause.
   const [debounced, setDebounced] = useState("");
   useEffect(() => {
      // Forgotten at each keystroke, so a letter typed and taken back waits
      // for the pause again instead of restarting the search at once.
      setDebounced("");
      const timer = setTimeout(
         () => setDebounced(text),
         OPTION_SEARCH_DEBOUNCE_MS,
      );
      return () => clearTimeout(timer);
   }, [text]);

   const [answer, setAnswer] = useState<{
      key: string;
      text: string;
      page?: OptionPage;
      failed?: boolean;
   }>();
   const keyText = search ? JSON.stringify(search.key) : undefined;
   // Empty from the first new keystroke until typing pauses again, so the
   // search for the older text is dropped at once, not at the next one.
   const asked = debounced === text ? text : "";
   useEffect(() => {
      if (!search || !client || asked === "") return;
      // An earlier failure of this same text is not this search's answer.
      setAnswer((last) => (last?.failed ? undefined : last));
      const observer = new QueryObserver<OptionPage>(client, {
         queryKey: [...search.key, asked],
         queryFn: ({ signal }) => search.run(asked, signal),
         staleTime: SEARCH_STALE_MS,
         ...RETRY_WHILE_STARTING,
         // Offline, a paused search would ignore its cancellation and run on
         // reconnecting; this one is sent, and fails, like any request.
         networkMode: "always",
         // Set here so a host client's narrower default cannot hide a failure.
         notifyOnChangeProps: "all",
         refetchOnWindowFocus: false,
         refetchOnReconnect: false,
      });
      const show = ({
         data,
         isError,
         isFetching,
      }: {
         data?: OptionPage;
         isError: boolean;
         isFetching: boolean;
      }) => {
         // Before `data`: a failed refresh keeps the answer it could not
         // replace, and stays an error until its retry settles.
         if (isError) {
            if (!isFetching)
               setAnswer({ key: keyText!, text: asked, failed: true });
         } else if (data) setAnswer({ key: keyText!, text: asked, page: data });
      };
      // Unsubscribing the last observer of a query aborts its signal, which
      // `run` hands to the request.
      const unsubscribe = observer.subscribe(show);
      // An answer already in the cache is not announced to a new subscriber.
      show(observer.getCurrentResult());
      return unsubscribe;
      // `keyText` stands for `search`, whose object identity is not the point.
      // eslint-disable-next-line react-hooks/exhaustive-deps
   }, [client, keyText, asked]);

   const active = search !== undefined && client !== undefined && text !== "";
   // For this suggest and exactly this text: an answer for another control's
   // list, or for what was typed a moment ago, is not this one's.
   const answered =
      answer !== undefined && answer.key === keyText && answer.text === text;
   return {
      active,
      searching: active && !answered,
      page: active && answered ? answer.page : undefined,
      failed: active && answered && answer.failed === true,
   };
}
