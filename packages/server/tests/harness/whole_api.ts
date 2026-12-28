// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every answer a server gives about its packages, asked over HTTP: each GET
 * route of the API filled in with what the server itself lists, each named view
 * and query run, and the MCP tools that read. Two walks of the same packages
 * can be compared answer by answer ({@link differences}).
 */

import * as fs from "fs";
import * as path from "path";
import {
   lacksItsData,
   REPOSITORY,
   REPOSITORY_PACKAGES,
} from "../../src/test_helpers/repository_packages";
import type { SpawnedServer } from "./spawn_server";

export const ENV = "repository";

/** One answer: its status and its body, without what differs from one call to the next. */
interface Answer {
   status: number;
   body: unknown;
}
export type Answers = Map<string, Answer>;

/** The GET routes that a walk leaves out, and why. */
const NOT_ASKED: Record<string, string> = {
   "/theme": "holds nothing of a package",
   "/environments/{environmentName}/packages/{packageName}/events":
      "a stream that does not end",
   ...Object.fromEntries(
      [
         "/environments/{environmentName}",
         "/environments/{environmentName}/packages/{packageName}",
      ].flatMap((owner) =>
         [
            "/schemas/{schemaName}/tables",
            "/schemas/{schemaName}/tables/{tablePath}",
            "/schemas/{schemaName}/tables/{tablePath}/stats",
         ].map((rest) => [
            `${owner}/connections/{connectionName}${rest}`,
            "reads a database, never a model",
         ]),
      ),
   ),
};

/** Every GET route of `api-doc.yaml`. */
export function getRoutes(): string[] {
   const routes: string[] = [];
   let route: string | undefined;
   const text = fs.readFileSync(path.join(REPOSITORY, "api-doc.yaml"), "utf8");
   const paths = text.slice(
      text.indexOf("\npaths:"),
      text.indexOf("\ncomponents:"),
   );
   for (const line of paths.split("\n")) {
      route = /^ {2}(\/\S*):\s*$/.exec(line)?.[1] ?? route;
      if (/^ {4}get:/.test(line)) routes.push(route!);
   }
   return routes;
}

/**
 * Copies the packages of the repository under `dir`, each named as its folder and with
 * a version where it declares none, and returns the config that publishes them. Not
 * those whose data is downloaded, nor those named in `without`.
 */
export function repositoryConfig(
   dir: string,
   {
      without = [],
      packages = [],
      connections = [],
   }: {
      without?: string[];
      packages?: unknown[];
      connections?: unknown[];
   } = {},
): Record<string, unknown> {
   const copied = REPOSITORY_PACKAGES.filter(
      (at) => !lacksItsData(at) && !without.includes(path.basename(at)),
   ).map((from) => {
      const name = path.basename(from);
      const location = path.join(dir, name);
      fs.cpSync(from, location, { recursive: true, errorOnExist: true });
      const file = path.join(location, "publisher.json");
      const manifest = JSON.parse(fs.readFileSync(file, "utf8"));
      fs.writeFileSync(
         file,
         JSON.stringify({ version: "1.0.0", ...manifest, name }),
      );
      return { name, location };
   });
   return {
      frozenConfig: false,
      environments: [
         { name: ENV, packages: [...copied, ...packages], connections },
      ],
   };
}

/** Times, and what the process says of itself: they differ between two calls. */
const DIFFERS =
   /(At|Ms|Time|Date|timestamp|bootId|resourceUsage|duckdbMemoryOvercommit)$/;

function steady(value: unknown): unknown {
   if (Array.isArray(value)) return value.map(steady);
   // Results are JSON in a string, and an MCP answer is one event.
   const json =
      typeof value === "string"
         ? /^(?:event: message\ndata: )?([[{][^]*)$/.exec(value)?.[1]
         : undefined;
   if (json !== undefined) {
      try {
         return steady(JSON.parse(json));
      } catch {
         return value;
      }
   }
   if (value === null || typeof value !== "object") return value;
   return Object.fromEntries(
      Object.entries(value)
         .filter(([key]) => !DIFFERS.test(key))
         .map(([key, inner]) => [key, steady(inner)]),
   );
}

type Named = { name?: string; path?: string; id?: string; versionId?: string };

interface Model {
   sources?: { name: string; views?: { name: string }[] }[];
   queries?: { name: string }[];
}

const encoded = (path: string) =>
   path.split("/").map(encodeURIComponent).join("/");

export interface Walk {
   answers: Answers;
   /** The GET routes that were asked at least once. */
   routes: Set<string>;
}

/**
 * Asks `baseUrl` everything, one question after another. `asks` hears the text of each
 * query before it is sent, a named one as Publisher writes it.
 */
export async function walkWholeApi(
   server: Pick<SpawnedServer, "baseUrl" | "mcpPort" | "output">,
   asks: (query: string) => void = () => {},
): Promise<Walk> {
   const { baseUrl, mcpPort } = server;
   const answers: Answers = new Map();
   const routes = new Set<string>();

   const ask = async (
      name: string,
      url: string,
      init?: { method: string; body: unknown; headers?: object },
   ): Promise<unknown> => {
      const res = await fetch(url, {
         ...(init && {
            method: init.method,
            body: JSON.stringify(init.body),
            headers: { "content-type": "application/json", ...init.headers },
         }),
         signal: AbortSignal.timeout(60_000),
      }).catch((error: unknown) => {
         // A request that hangs names itself, with what the server last said.
         throw new Error(
            `${name} got no answer: ${String(error)}\n${server.output().slice(-4_000)}`,
         );
      });
      const text = await res.text();
      let body: unknown = text;
      try {
         body = JSON.parse(text);
      } catch {
         // A file, or the event form of an MCP answer.
      }
      answers.set(name, { status: res.status, body: steady(body) });
      return body;
   };

   /** A GET route with its parameters filled in. */
   const get = async <T>(
      route: string,
      params: Record<string, string> = {},
      query = "",
   ): Promise<T> => {
      routes.add(route);
      const filled = route.replace(/\{(\w+)\}/g, (_, key: string) =>
         key === "path"
            ? encoded(params[key]!)
            : encodeURIComponent(params[key]!),
      );
      return (await ask(
         `GET ${filled}${query}`,
         `${baseUrl}/api/v0${filled}${query}`,
      )) as T;
   };
   const list = async (...of: Parameters<typeof get>): Promise<Named[]> => {
      const answer = await get<unknown>(...of);
      return Array.isArray(answer) ? answer : [];
   };

   const tool = (name: string, args: object) =>
      ask(
         `MCP ${name} ${JSON.stringify(args)}`,
         `http://127.0.0.1:${mcpPort}/mcp`,
         {
            method: "POST",
            headers: { accept: "application/json, text/event-stream" },
            body: {
               jsonrpc: "2.0",
               id: 1,
               method: "tools/call",
               params: { name, arguments: args },
            },
         },
      );

   await get("/status");
   await list("/environments");
   await tool("get_status", {});
   await tool("list_packages", {});

   const E = "/environments/{environmentName}";
   const env = { environmentName: ENV };
   await get(E, env);
   for (const { name } of await list(`${E}/connections`, env)) {
      const connection = { ...env, connectionName: name! };
      await get(`${E}/connections/{connectionName}`, connection);
      await get(`${E}/connections/{connectionName}/schemas`, connection);
   }

   const P = `${E}/packages/{packageName}`;
   for (const { name: packageName } of await list(`${E}/packages`, env)) {
      const pkg = { ...env, packageName: packageName! };
      const base = `${baseUrl}/api/v0/environments/${ENV}/packages/${packageName}`;
      await get(P, pkg);
      for (const rest of [
         "status",
         "entities",
         "build-plan",
         "embedding-index",
         "classification",
         "databases",
         "data-apps",
      ])
         await get(`${P}/${rest}`, pkg);
      await get(`${P}/connections/{connectionName}/schemas`, {
         ...pkg,
         connectionName: "duckdb",
      });
      for (const { id, versionId = id } of await list(`${P}/versions`, pkg)) {
         const version = { ...pkg, versionId: versionId! };
         await get(`${P}/versions/{versionId}`, version);
         await get(`${P}/versions/{versionId}/inputs`, version);
         await get(`${P}/versions/{versionId}/contract`, version);
         await get(P, pkg, `?versionId=${versionId}`);
      }
      for (const { id } of await list(`${P}/materializations`, pkg))
         await get(`${P}/materializations/{materializationId}`, {
            ...pkg,
            materializationId: id!,
         });
      for (const { name } of await list(`${P}/skills`, pkg))
         await get(`${P}/skills/{skillName}`, { ...pkg, skillName: name! });
      for (const { name } of await list(`${P}/skill-sets`, pkg)) {
         const set = { ...pkg, skillSetName: name! };
         const { skills = [] } = await get<{
            skills?: { relative_filepath: string }[];
         }>(`${P}/skill-sets/{skillSetName}`, set);
         for (const skill of skills)
            await get(`${P}/skill-sets/{skillSetName}/skills/{path}`, {
               ...set,
               path: skill.relative_filepath,
            });
      }
      for (const { name } of await list(`${P}/workflows`, pkg))
         await get(`${P}/workflows/{workflowName}`, {
            ...pkg,
            workflowName: name!,
         });
      for (const report of await list(`${P}/reports`, pkg))
         await get(`${P}/reports/{path}`, { ...pkg, path: report.path! });

      for (const { path: modelPath } of await list(`${P}/models`, pkg)) {
         const model = await get<Model>(`${P}/models/{path}`, {
            ...pkg,
            path: modelPath!,
         });
         const run = (body: {
            query?: string;
            queryName?: string;
            sourceName?: string;
         }) => {
            const named = [body.sourceName, body.queryName]
               .filter(Boolean)
               .map((name) => `\`${name}\``);
            asks(body.query ?? `run: ${named.join(" -> ")}`);
            return ask(
               `POST ${packageName}/${modelPath} ${JSON.stringify(body)}`,
               `${base}/models/${encoded(modelPath!)}/query`,
               { method: "POST", body: { ...body, compactJson: true } },
            );
         };
         for (const { name: queryName } of model.queries ?? [])
            await run({ queryName });
         for (const { name: sourceName, views } of model.sources ?? []) {
            for (const { name: queryName } of views ?? [])
               await run({ sourceName, queryName });
            await run({
               query: `run: \`${sourceName}\` -> { aggregate: rows_here is count() }`,
            });
         }
      }

      const scopes = [{ environment: ENV, package: packageName }];
      await tool("get_context", { scopes });
      await tool("get_context", {
         scopes,
         search_targets: [
            { target_type: "source", search_text: "orders" },
            { target_type: "measure", search_text: "total amount" },
            { target_type: "dimensional_value", search_text: "west" },
         ],
      });
      await tool("list_reports", { environmentName: ENV, packageName });
   }
   return { answers, routes };
}

/** The routes that no walk of `walks` asked, but for those left out on purpose. */
export const routesLeft = (...walks: Walk[]): string[] =>
   getRoutes().filter(
      (route) =>
         !(route in NOT_ASKED) &&
         !walks.some(({ routes }) => routes.has(route)),
   );

/**
 * Where `b` answers otherwise than `a`: the question, and each place in the answer
 * that differs.
 */
export function differences(a: Answers, b: Answers): string[] {
   return [...new Set([...a.keys(), ...b.keys()])].flatMap((asked) =>
      placesThatDiffer(a.get(asked), b.get(asked)).map(
         (place) => `${asked}: ${place}`,
      ),
   );
}

function placesThatDiffer(a: unknown, b: unknown, at = ""): string[] {
   const isObject = (value: unknown): value is Record<string, unknown> =>
      typeof value === "object" && value !== null;
   if (isObject(a) && isObject(b) && Array.isArray(a) === Array.isArray(b)) {
      return [...new Set([...Object.keys(a), ...Object.keys(b)])].flatMap(
         (key) => placesThatDiffer(a[key], b[key], `${at}/${key}`),
      );
   }
   const [first, second] = [a, b].map((value) => JSON.stringify(value));
   return first === second
      ? []
      : [`${at} ${first?.slice(0, 300)} | ${second?.slice(0, 300)}`];
}
