// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { components } from "../../api";
import { isTransientDatabaseError } from "../../transient_database_errors";
import {
   exactJson,
   trinoPages,
   trinoQuery,
   trinoSessionOf,
} from "./trino_session";

type ApiConnection = components["schemas"]["Connection"];

const trino = (t: Record<string, unknown>): ApiConnection =>
   ({ name: "tr", type: "trino", trinoConnection: t }) as ApiConnection;

const basic = (user: string, password: string) =>
   `Basic ${Buffer.from(`${user}:${password}`).toString("base64")}`;

describe("a Trino extract's session reaches the coordinator as the driver does", () => {
   it("merges the port, and sends the user, catalog, schema and UTC", () => {
      const s = trinoSessionOf(
         trino({
            server: "http://coord.internal",
            port: 8080,
            catalog: "hive",
            schema: "sales",
            user: "etl",
         }),
      );
      expect(s.base.href).toBe("http://coord.internal:8080/");
      expect(s.headers).toEqual({
         "X-Trino-Source": "malloy-publisher-extract",
         "X-Trino-Time-Zone": "UTC",
         "X-Trino-Client-Capabilities": "PARAMETRIC_DATETIME",
         "X-Trino-User": "etl",
         "X-Trino-Catalog": "hive",
         "X-Trino-Schema": "sales",
         Authorization: basic("etl", ""),
      });
   });

   it("sends the password only over https, as the core entry carries it", () => {
      const over = (server: string) =>
         trinoSessionOf(
            trino({ server, user: "etl", password: "pw-0x7f3a", catalog: "c" }),
         ).headers.Authorization;
      expect(over("https://coord:8443")).toBe(basic("etl", "pw-0x7f3a"));
      expect(over("http://coord:8080")).toBe(basic("etl", ""));
   });

   it("sends a Peaka key as an extra credential", () => {
      expect(
         trinoSessionOf(
            trino({ server: "https://peaka:443", user: "u", peakaKey: "k-91" }),
         ).headers["X-Trino-Extra-Credential"],
      ).toBe("peakaKey=k-91");
   });

   it("refuses a server that is not an http(s) URL, or that carries a user and password", () => {
      expect(() => trinoSessionOf(trino({ server: "coord:8080" }))).toThrow(
         "Invalid Trino connection",
      );
      expect(() =>
         trinoSessionOf(trino({ server: "https://u:p@coord:8443" })),
      ).toThrow("set user and password instead");
   });
});

describe("exactJson", () => {
   it("keeps every number as its source text", () => {
      expect(
         exactJson(
            '{"data":[[9223372036854775807, 0.1, 1e300, true, "NaN", [5]]]}',
         ),
      ).toEqual({
         data: [["9223372036854775807", "0.1", "1e300", true, "NaN", ["5"]]],
      });
   });
});

/** A coordinator answering `pages` in turn, recording each request. */
/** A last page whose statement finished, with no rows. */
const FINISHED = JSON.stringify({ stats: { state: "FINISHED" } });

function coordinator(
   pages: (object | string)[],
   headers: Record<string, string> = {},
) {
   const requests: {
      url: string;
      method: string;
      headers: Record<string, string>;
      body?: string;
   }[] = [];
   let i = 0;
   const fetchImpl = (async (url: string, init: RequestInit) => {
      requests.push({
         url,
         method: init.method ?? "GET",
         headers: init.headers as Record<string, string>,
         ...(typeof init.body === "string" ? { body: init.body } : {}),
      });
      if (init.method === "DELETE") return new Response("{}");
      const page = pages[i++];
      return new Response(
         typeof page === "string" ? page : JSON.stringify(page),
         {
            headers: i === 1 ? headers : {},
         },
      );
   }) as unknown as typeof fetch;
   return { requests, fetchImpl };
}

const session = trinoSessionOf(
   trino({ server: "http://coord:8080", user: "etl", catalog: "c" }),
);

describe("trinoPages", () => {
   it("posts one statement, follows nextUri, and answers columns, rows and the prepared statement", async () => {
      const { requests, fetchImpl } = coordinator(
         [
            { nextUri: "http://coord:8080/v1/statement/q/1" },
            '{"columns":[{"name":"a","type":"bigint"}],"data":[[9007199254740993]],"nextUri":"http://coord:8080/v1/statement/q/2"}',
            { data: [[2]], stats: { state: "FINISHED" } },
         ],
         { "X-Trino-Added-Prepare": "p=SELECT+1" },
      );
      const result = await trinoQuery(session, "SELECT 1", {
         prepared: "s=x",
         fetchImpl,
      });
      expect(result).toEqual({
         columns: ["a"],
         rows: [["9007199254740993"], ["2"]],
         addedPrepare: "p=SELECT+1",
      });
      expect(requests.map((r) => [r.method, r.url, r.body])).toEqual([
         ["POST", "http://coord:8080/v1/statement", "SELECT 1"],
         ["GET", "http://coord:8080/v1/statement/q/1", undefined],
         ["GET", "http://coord:8080/v1/statement/q/2", undefined],
      ]);
      expect(requests[0].headers["X-Trino-Prepared-Statement"]).toBe("s=x");
   });

   it("fails on Trino's error, and cancels a statement it leaves before its last page", async () => {
      const failing = coordinator([
         { nextUri: "http://coord:8080/v1/statement/q/1" },
         { error: { message: "line 1:8: Column 'x' cannot be resolved" } },
      ]);
      await expect(
         trinoQuery(session, "SELECT x", { fetchImpl: failing.fetchImpl }),
      ).rejects.toThrow("Column 'x' cannot be resolved");

      const left = coordinator([
         {
            columns: [{ name: "a", type: "integer" }],
            data: [[1]],
            nextUri: "http://coord:8080/v1/statement/q/1",
         },
         { data: [[2]] },
      ]);
      for await (const page of trinoPages(session, "SELECT 1", {
         fetchImpl: left.fetchImpl,
      })) {
         expect(page.rows).toEqual([["1"]]);
         break;
      }
      await Promise.resolve();
      expect(left.requests.at(-1)).toMatchObject({
         method: "DELETE",
         url: "http://coord:8080/v1/statement/q/1",
      });
   });

   it("posts beneath a server URL's path, as the driver does", async () => {
      const urls: string[] = [];
      const fetchImpl = (async (url: string) => {
         urls.push(url);
         return new Response(FINISHED);
      }) as unknown as typeof fetch;
      for (const server of [
         "https://gw.internal/clusterA",
         "https://gw.internal/clusterA/",
      ]) {
         await trinoQuery(trinoSessionOf(trino({ server })), "SELECT 1", {
            fetchImpl,
         });
      }
      expect(urls).toEqual([
         "https://gw.internal/clusterA/v1/statement",
         "https://gw.internal/clusterA/v1/statement",
      ]);
   });

   it("never sends an HTTPS session's credentials to a next page over plain HTTP", async () => {
      const secure = trinoSessionOf(
         trino({ server: "https://coord:8443", user: "etl", password: "pw" }),
      );
      const requests: string[] = [];
      const fetchImpl = (async (url: string, init: RequestInit) => {
         requests.push(`${init.method} ${url}`);
         return new Response(
            JSON.stringify({ nextUri: "http://coord:8080/v1/statement/q/1" }),
         );
      }) as unknown as typeof fetch;
      await expect(
         trinoQuery(secure, "SELECT 1", { fetchImpl }),
      ).rejects.toThrow("over plain HTTP");
      await Promise.resolve();
      expect(requests).toEqual(["POST https://coord:8443/v1/statement"]);
   });

   it("asks again for a next page a gateway answered 502, 503 or 504, never for the statement itself", async () => {
      const urls: string[] = [];
      const answers = [
         new Response(JSON.stringify({ nextUri: "http://coord:8080/q/1" })),
         new Response("", { status: 503 }),
         new Response("", { status: 502 }),
         new Response(
            JSON.stringify({ data: [[1]], stats: { state: "FINISHED" } }),
         ),
      ];
      const fetchImpl = (async (url: string) => {
         urls.push(url);
         return answers.shift()!;
      }) as unknown as typeof fetch;
      expect(
         (await trinoQuery(session, "SELECT 1", { fetchImpl })).rows,
      ).toEqual([["1"]]);
      expect(urls).toEqual([
         "http://coord:8080/v1/statement",
         "http://coord:8080/q/1",
         "http://coord:8080/q/1",
         "http://coord:8080/q/1",
      ]);
      // The statement's own POST is not sent twice: it may have started.
      let posts = 0;
      const once = (async () => {
         posts++;
         return new Response("", { status: 503 });
      }) as unknown as typeof fetch;
      await expect(
         trinoQuery(session, "SELECT 1", { fetchImpl: once }),
      ).rejects.toThrow("Trino answered 503");
      expect(posts).toBe(1);
   });

   it("fails a last page whose statement did not finish, never reading it as whole", async () => {
      const fetchImpl = (async () =>
         new Response(
            JSON.stringify({ data: [[1]], stats: { state: "CANCELED" } }),
         )) as unknown as typeof fetch;
      await expect(
         trinoQuery(session, "SELECT 1", { fetchImpl }),
      ).rejects.toThrow("Trino ended the statement CANCELED, not FINISHED");
      // A last page that says nothing of its state is not taken as whole.
      for (const page of ["{}", '{"stats":{}}', '{"data":[[1]]}']) {
         const silent = (async () =>
            new Response(page)) as unknown as typeof fetch;
         await expect(
            trinoQuery(session, "SELECT 1", { fetchImpl: silent }),
         ).rejects.toThrow(
            "Trino ended the statement with no state, not FINISHED",
         );
      }
   });

   it("never follows a redirect", async () => {
      let redirect: RequestRedirect | undefined;
      const fetchImpl = (async (_url: string, init: RequestInit) => {
         redirect = init.redirect;
         return new Response(FINISHED);
      }) as unknown as typeof fetch;
      await trinoQuery(session, "SELECT 1", { fetchImpl });
      expect(redirect).toBe("error");
   });

   it("reads a coordinator it could not reach as unreachable, and Trino's own answer as not", async () => {
      const failingWith = async (
         fetchImpl: typeof fetch,
         signal?: AbortSignal,
      ): Promise<unknown> =>
         trinoQuery(session, "SELECT 1", {
            fetchImpl,
            ...(signal ? { signal } : {}),
         }).then(
            () => undefined,
            (e: unknown) => e,
         );
      const rejecting = (error: unknown) =>
         (async () => {
            throw error;
         }) as unknown as typeof fetch;
      const answering = (status: number, body = "{}") =>
         (async () =>
            new Response(body, { status })) as unknown as typeof fetch;

      // Bun's refused connect, and Node's (its socket code on the cause).
      const bun = Object.assign(new TypeError("Unable to connect"), {
         code: "ConnectionRefused",
      });
      const node = new TypeError("fetch failed", {
         cause: Object.assign(new Error("connect ECONNREFUSED 10.0.0.1:8080"), {
            code: "ECONNREFUSED",
         }),
      });
      for (const error of [bun, node, new TypeError("network down")]) {
         const thrown = await failingWith(rejecting(error));
         expect(thrown).toBeInstanceOf(Error);
         expect((thrown as Error).message).toStartWith(
            "Trino could not be reached: ",
         );
         expect(isTransientDatabaseError(thrown)).toBe(true);
      }
      // A gateway with no answer from the coordinator, or one starting up.
      for (const status of [502, 503, 504]) {
         expect(
            isTransientDatabaseError(await failingWith(answering(status))),
         ).toBe(true);
      }
      // A coordinator still starting answers for itself, and is not reached.
      expect(
         isTransientDatabaseError(
            await failingWith(
               answering(
                  200,
                  JSON.stringify({
                     error: {
                        message: "Trino server is still initializing",
                        errorName: "SERVER_STARTING_UP",
                     },
                  }),
               ),
            ),
         ),
      ).toBe(true);
      // A certificate the session refused is a misconfiguration, kept as such.
      const cert = await failingWith(
         rejecting(
            Object.assign(new TypeError("self signed certificate"), {
               code: "DEPTH_ZERO_SELF_SIGNED_CERT",
            }),
         ),
      );
      expect((cert as { code?: string }).code).toBe(
         "DEPTH_ZERO_SELF_SIGNED_CERT",
      );
      expect(isTransientDatabaseError(cert)).toBe(false);
      // The coordinator's own answers: the query, never the reach.
      expect(isTransientDatabaseError(await failingWith(answering(401)))).toBe(
         false,
      );
      expect(
         isTransientDatabaseError(
            await failingWith(
               answering(
                  200,
                  JSON.stringify({
                     error: { message: "Table 'hive.s.t' does not exist" },
                  }),
               ),
            ),
         ),
      ).toBe(false);
      // A read its caller cancelled fails as the cancel, never as unreachable.
      const cancel = new AbortController();
      cancel.abort();
      const aborted = await failingWith(
         rejecting(new DOMException("aborted", "AbortError")),
         cancel.signal,
      );
      expect(isTransientDatabaseError(aborted)).toBe(false);
      expect((aborted as Error).message).not.toContain("could not be reached");
   });
});
