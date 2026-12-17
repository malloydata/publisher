// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { QueryClientProvider, useQuery } from "@tanstack/react-query";
import axios, { type AxiosAdapter } from "axios";
import React, {
   createContext,
   ReactNode,
   useCallback,
   useContext,
   useEffect,
   useMemo,
   useState,
} from "react";
import {
   ConnectionsApi,
   DataAppsApi,
   DatabasesApi,
   EnvironmentsApi,
   MaterializationsApi,
   TestsApi,
   ModelsApi,
   PackagesApi,
   PublisherApi,
   ReportsApi,
   SkillSetsApi,
   VersionsApi,
   WatchModeApi,
   WorkflowsApi,
} from "../client";
import { Configuration } from "../client/configuration";
import { resolveMode } from "../theme/resolveTheme";
import { ThemeProvider } from "../theme/ThemeContext";
import type { ReportUiOverrides } from "../theme/ui";
import type { Theme, ThemeMode } from "../theme/types";
import { globalQueryClient } from "../utils/queryClient";
import { modelPageState, type ModelPage } from "./modelPage";

export type { ModelPage };

const THEME_MODE_STORAGE_KEY = "publisher:themeMode";

/** SSR-safe read of the viewer's persisted mode choice. */
function readStoredMode(): ThemeMode | "auto" | undefined {
   if (typeof window === "undefined") return undefined;
   try {
      const raw = window.localStorage.getItem(THEME_MODE_STORAGE_KEY);
      if (raw === "light" || raw === "dark" || raw === "auto") return raw;
   } catch {
      // localStorage can throw (Safari private mode, sandboxed iframes).
   }
   return undefined;
}

function writeStoredMode(mode: ThemeMode | "auto" | undefined) {
   if (typeof window === "undefined") return;
   try {
      if (mode === undefined) {
         window.localStorage.removeItem(THEME_MODE_STORAGE_KEY);
      } else {
         window.localStorage.setItem(THEME_MODE_STORAGE_KEY, mode);
      }
   } catch {
      // Persistence is best-effort; swallow.
   }
}

function getPrefersDark(): boolean {
   if (typeof window === "undefined" || !window.matchMedia) return false;
   return window.matchMedia("(prefers-color-scheme: dark)").matches;
}

// There's a bug in the OpenAPI generator that causes it to ignore baseURL in
// the axios request if axios.defaults.baseURL is not set. The per-instance
// baseURL on the custom axios instance below is the real value we use; this
// sentinel exists only to satisfy the generated client's code path.
if (!axios.defaults.baseURL) {
   axios.defaults.baseURL = "IfYouAreSeeingThis_baseURL_IsNotSet";
}

export interface ServerContextValue {
   server: string;
   getAccessToken?: () => Promise<string>;
   apiClients: ApiClients;
   /** `undefined` while `/status` loads (or failed) and the host passed no `mutable`. */
   mutable: boolean | undefined;
   /**
    * `/status` has neither answered nor failed yet, including while a retry is
    * paused (offline, or a hidden tab).
    */
   isLoadingStatus: boolean;
   /**
    * Instance-wide default theme, pulled from the `/api/v0/status` response.
    * `undefined` while loading, or when the operator has not configured a
    * theme in `publisher.config.json`.
    */
   instanceTheme?: Theme;
   /**
    * Which page `Model` shows, the server's `PUBLISHER_MODEL_PAGE` from
    * `/status`: `explorer`, the Malloy Explorer, unless the server says
    * `viewer`, and `viewer` when `/status` could not be read (see
    * `modelPageOf`). `explorer` while `/status` loads and from a server
    * that predates the setting, so wait on `isLoadingStatus` before showing
    * anything the Explorer would replace.
    */
   modelPage: ModelPage;
   /**
    * Whether the server accepts `includeHiddenFilesAndSources=true` (its
    * `rest.includeHiddenFilesAndSources` setting, reported on `/status`):
    * `undefined` until `/status` answers, and `false` when it cannot say (an
    * older server, a failed request), so a caller never asks for what it
    * would be refused.
    */
   hiddenFilesAccepted: boolean | undefined;
}

const ServerContext = createContext<ServerContextValue | undefined>(undefined);

export interface ServerProviderProps {
   children: ReactNode;
   /** An optional alternative base URL of the Publisher server. */
   baseURL?: string;
   /** An optional function to get an access token.
    *
    * @example
    * ```ts
    * <ServerProvider getAccessToken={async () => "Bearer 123"}>
    * ```
    * Will send "Bearer 123" in the Authorization header.
    */
   getAccessToken?: () => Promise<string>;
   /** Whether the publisher should allow environment and package management operations.
    * When false, users can only view and explore existing environments and packages.
    * @default true
    */
   mutable?: boolean;
   /** An optional theme supplied by the embedding app, for a host that wants its
    * own brand palette and fonts on the rendered charts and tables. It is added
    * as the highest-precedence base layer, so it wins over the operator's
    * instance theme from `/status`, while per-chart `# theme` annotations still
    * layer on top. Omit to use only the instance theme. Mode (light/dark) is
    * unaffected, so set both variants of any per-mode key if the host is
    * single-mode.
    */
   theme?: Theme;
   /**
    * The host's design tokens for the report reader's and builder's chrome:
    * radii, control sizes, the type scale, the mono face, the menu shadow. Any
    * subset; the rest stay the SDK's. Colour is the host's MUI palette and the
    * theme above, not this. See `ReportUi`, and `reportClasses` for styling
    * what tokens do not reach.
    */
   ui?: ReportUiOverrides;
   /**
    * Carry the SDK's API calls some other way than HTTP to `baseURL`: an
    * axios adapter that receives each request (method, URL under `baseURL`,
    * body) and answers it. For a host whose page cannot reach the server
    * directly, such as an MCP App panel, which sends each call through the
    * MCP host as a tool call. Omit for plain HTTP.
    */
   adapter?: AxiosAdapter;
   /**
    * Light or dark, decided by the host. When set, the viewer's own choice
    * and the operating system's preference are not consulted, and nothing is
    * stored. For a host with its own theme switch, such as an MCP host that
    * tells its panels which theme it is in. Omit to let the viewer choose.
    */
   mode?: ThemeMode;
}

const getApiClients = (
   baseURL?: string,
   accessToken?: () => Promise<string>,
   adapter?: AxiosAdapter,
) => {
   const basePath = `${window.location.protocol}//${window.location.host}/api/v0`;

   // Create a custom axios instance with proper configuration
   const axiosInstance = axios.create({
      baseURL: baseURL || basePath,
      withCredentials: true,
      timeout: 600000,
      ...(adapter ? { adapter } : {}),
   });

   axiosInstance.interceptors.request.use(async (config) => {
      const token = await accessToken?.();
      config.headers.Authorization = token || "";
      return config;
   });

   const config = new Configuration({ basePath });

   return {
      models: new ModelsApi(config, basePath, axiosInstance),
      publisher: new PublisherApi(config, basePath, axiosInstance),
      environments: new EnvironmentsApi(config, basePath, axiosInstance),
      packages: new PackagesApi(config, basePath, axiosInstance),
      workflows: new WorkflowsApi(config, basePath, axiosInstance),
      skillSets: new SkillSetsApi(config, basePath, axiosInstance),
      dataApps: new DataAppsApi(config, basePath, axiosInstance),
      reports: new ReportsApi(config, basePath, axiosInstance),
      connections: new ConnectionsApi(config, basePath, axiosInstance),
      databases: new DatabasesApi(config, basePath, axiosInstance),
      materializations: new MaterializationsApi(
         config,
         basePath,
         axiosInstance,
      ),
      watchMode: new WatchModeApi(config, basePath, axiosInstance),
      tests: new TestsApi(config, basePath, axiosInstance),
      versions: new VersionsApi(config, basePath, axiosInstance),
   };
};

export type ApiClients = ReturnType<typeof getApiClients>;

/**
 * Outer wrapper that owns the QueryClient. The inner component runs
 * react-query hooks for /status, so it has to live below the
 * QueryClientProvider.
 */
export const ServerProvider: React.FC<ServerProviderProps> = (props) => {
   return (
      <QueryClientProvider client={globalQueryClient}>
         <ServerProviderInner {...props} />
      </QueryClientProvider>
   );
};

const ServerProviderInner: React.FC<ServerProviderProps> = ({
   children,
   getAccessToken,
   baseURL,
   mutable: mutableProp,
   theme: themeProp,
   ui,
   adapter,
   mode: modeProp,
}) => {
   const apiClients = useMemo(
      () => getApiClients(baseURL, getAccessToken, adapter),
      [baseURL, getAccessToken, adapter],
   );

   const server =
      baseURL || `${window.location.protocol}//${window.location.host}/api/v0`;

   // Fetch /status via react-query so callers like the Theme Editor can
   // invalidate the "status" key after a write and pick up the new
   // instanceTheme without a full page reload. Keyed by the server too: the
   // query client is shared, and two providers on different servers must not
   // read one server's model page, theme or frozen config.
   const statusQuery = useQuery({
      queryKey: ["status", server],
      // Retried, unlike the client's other reads: the model page depends on
      // the answer for the whole session, and one dropped request would
      // otherwise settle it.
      retry: 3,
      queryFn: async () => {
         const response = await apiClients.publisher.getStatus();
         return response.data as {
            frozenConfig?: boolean;
            theme?: Theme;
            modelPage?: ModelPage;
            includeHiddenFilesAndSources?: boolean;
         };
      },
   });

   if (statusQuery.error) {
      console.error("Failed to fetch publisher status:", statusQuery.error);
   }

   const frozenConfig = statusQuery.data?.frozenConfig;
   const instanceTheme = statusQuery.data?.theme;
   const { modelPage, isLoadingStatus } = modelPageState(statusQuery);
   const hiddenFilesAccepted = statusQuery.isError
      ? false
      : statusQuery.isPending
        ? undefined
        : statusQuery.data?.includeHiddenFilesAndSources === true;

   // Preserve original semantics: while loading or on error, mirror the
   // mutableProp the caller passed in (which itself may be undefined).
   // Once /status arrives, frozenConfig forces read-only; otherwise the
   // explicit prop wins, with a default of true.
   let mutable: boolean | undefined;
   if (statusQuery.isLoading || statusQuery.error) {
      mutable = mutableProp;
   } else if (frozenConfig) {
      mutable = false;
   } else {
      mutable = mutableProp ?? true;
   }

   // Stable layers reference so ThemeProvider's useMemo doesn't reshuffle on
   // every render when the inputs are unchanged. Layers are low-to-high
   // precedence, so the embedder-supplied theme (if any) comes last and
   // overrides the operator's instance theme from /status.
   const themeLayers = useMemo(
      () => [instanceTheme, themeProp],
      [instanceTheme, themeProp],
   );

   // Viewer's light/dark/auto preference. localStorage is the source of
   // truth across reloads; matchMedia provides the OS hint that 'auto'
   // resolves against.
   const [userChoice, setUserChoice] = useState<ThemeMode | "auto" | undefined>(
      readStoredMode,
   );
   const [prefersDark, setPrefersDark] = useState<boolean>(getPrefersDark);

   useEffect(() => {
      if (typeof window === "undefined" || !window.matchMedia) return;
      const media = window.matchMedia("(prefers-color-scheme: dark)");
      const listener = (e: MediaQueryListEvent) => setPrefersDark(e.matches);
      media.addEventListener("change", listener);
      return () => media.removeEventListener("change", listener);
   }, []);

   const setMode = useCallback((next: ThemeMode | "auto") => {
      setUserChoice(next);
      writeStoredMode(next);
   }, []);

   // When the operator forbids viewer overrides, ignore localStorage and
   // honour only the instance defaultMode (with the OS preference for
   // 'auto'). The toggle UI hides itself in this case, but this guard
   // protects against an old localStorage entry from before the operator
   // locked it.
   const allowUserToggle = instanceTheme?.allowUserToggle ?? true;
   const effectiveUserChoice = allowUserToggle ? userChoice : undefined;
   const mode: ThemeMode = useMemo(
      () =>
         modeProp ??
         resolveMode(
            instanceTheme?.defaultMode,
            effectiveUserChoice,
            prefersDark,
         ),
      [modeProp, instanceTheme?.defaultMode, effectiveUserChoice, prefersDark],
   );

   const value: ServerContextValue = {
      server,
      getAccessToken,
      apiClients,
      mutable,
      isLoadingStatus,
      instanceTheme,
      modelPage,
      hiddenFilesAccepted,
   };

   return (
      <ServerContext.Provider value={value}>
         <ThemeProvider
            layers={themeLayers}
            mode={mode}
            userChoice={effectiveUserChoice}
            setMode={setMode}
            allowUserToggle={allowUserToggle && modeProp === undefined}
            {...(ui ? { ui } : {})}
         >
            {children}
         </ThemeProvider>
      </ServerContext.Provider>
   );
};

export const useServer = (): ServerContextValue => {
   const context = useContext(ServerContext);
   if (context === undefined) {
      throw new Error("useServer must be used within a ServerProvider");
   }
   return context;
};
