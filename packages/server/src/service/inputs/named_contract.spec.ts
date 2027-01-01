// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The contract a host names with a request (docs/inputs.md, §2): read once,
// checked against its hash, and refused in words that say nothing of what the
// storage answered.
import { afterAll, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { internalErrorToHttpError } from "../../errors";
import { logger } from "../../logger";
import { sha256Hex } from "../address/digest";
import * as location from "./contract_location";
import { contractForms, type VersionContract } from "./contract";
import {
   readNamedContract,
   type ReadContract,
   requestNamedContract,
} from "./named_contract";

const dir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "named-")));
afterAll(() => fs.rmSync(dir, { recursive: true, force: true }));

const TEXT = `${JSON.stringify(
   contractForms({
      formatVersion: 1,
      capturedAt: "",
      inputs: [],
   } as VersionContract),
   null,
   2,
)}\n`;
const HASH = sha256Hex(TEXT);
const LINK = "https://files.example.com/contracts/v1/c.json?sig=s3cr3t";
const ROOTS = ["https://files.example.com/contracts/"];

function file(name: string, text: string | Uint8Array): string {
   const at = path.join(dir, name);
   fs.writeFileSync(at, text);
   return at;
}

const read = (
   named: { location: unknown; hash?: unknown },
   from: Partial<Parameters<typeof readNamedContract>[1]> = {},
) =>
   readNamedContract(requestNamedContract(named.location, named.hash)!, {
      heldHashes: [],
      storageRoot: dir,
      roots: ROOTS,
      ...from,
   });

/** The answer a caller gets for the failure of `reading`. */
async function refusal(reading: () => unknown) {
   try {
      await reading();
   } catch (error) {
      const { status, json } = internalErrorToHttpError(error as Error);
      return { status, body: json as unknown as Record<string, unknown> };
   }
   throw new Error("it was not refused");
}

const answering = (text: string, status = 200) => {
   const asked: string[] = [];
   return {
      asked,
      fetch: async (url: string) => {
         asked.push(url);
         return new Response(text, { status });
      },
   };
};

describe("what a request names", () => {
   it("is nothing without a location, and a location with or without a hash", () => {
      expect(requestNamedContract(undefined, HASH)).toBeUndefined();
      expect(requestNamedContract("/a/c.json", undefined)).toEqual({
         location: "/a/c.json",
         hash: undefined,
      });
      expect(requestNamedContract(LINK, HASH)).toEqual({
         location: LINK,
         hash: HASH,
      });
   });

   it("needs a hash with a link", async () => {
      const { status, body } = await refusal(() =>
         requestNamedContract(LINK, undefined),
      );
      expect([status, body.reason]).toEqual([
         424,
         "CONTRACT_LOCATION_NOT_ALLOWED",
      ]);
      expect(JSON.stringify(body)).not.toContain("s3cr3t");
   });
});

describe("the file that a request names", () => {
   it("is answered with its exact text and the hash of its bytes", async () => {
      const at = file("whole.json", TEXT);
      const found = (await read({ location: at, hash: HASH })) as ReadContract;
      expect(found.text).toBe(TEXT);
      expect(found.hash).toBe(HASH);
      expect(found.contract.inputs).toEqual([]);
      expect(found.recordedLocation).toBe(at);
      expect(((await read({ location: at })) as ReadContract).hash).toBe(HASH);
   });

   it("is refused as too large, not as gone, over the size limit", async () => {
      const chunk = new Uint8Array(1024 * 1024);
      let sent = 0;
      const { status, body } = await refusal(() =>
         read(
            { location: LINK, hash: HASH },
            {
               fetch: async () =>
                  new Response(
                     new ReadableStream({
                        pull(stream) {
                           if (sent++ < 70) stream.enqueue(chunk);
                           else stream.close();
                        },
                     }),
                  ),
            },
         ),
      );
      expect([status, body.reason, body.detail]).toEqual([
         424,
         "CONTRACT_UNREADABLE",
         { reason: "format_unsupported" },
      ]);
      expect(body.message).toContain("over the size limit");
      expect(JSON.stringify(body)).not.toContain("s3cr3t");
      expect(sent).toBeLessThan(70);
   });

   it("is not read again when the version has it", async () => {
      const bytes = spyOn(location, "contractBytesAt");
      try {
         expect(
            await read(
               { location: path.join(dir, "gone.json"), hash: HASH },
               { heldHashes: ["other", HASH] },
            ),
         ).toEqual({
            held: true,
            recordedLocation: path.join(dir, "gone.json"),
         });
         expect(
            await read({ location: LINK, hash: HASH }, { heldHashes: [HASH] }),
         ).toEqual({
            held: true,
            recordedLocation: "https://files.example.com/contracts/v1/c.json",
         });
         expect(bytes).not.toHaveBeenCalled();
      } finally {
         bytes.mockRestore();
      }
   });

   it("is refused, and says which way it is wrong", async () => {
      const bom = `\ufeff${TEXT}`;
      const later = TEXT.replace('"formatVersion": 1', '"formatVersion": 99');
      expect(later).not.toBe(TEXT);
      const cases: [string, string, string | undefined][] = [
         [path.join(dir, "none.json"), "not_found", HASH],
         [dir, "not_found", HASH],
         [file("other.json", `${TEXT} `), "hash_mismatch", HASH],
         [file("later.json", later), "format_unsupported", sha256Hex(later)],
         [file("bom.json", bom), "format_unsupported", sha256Hex(bom)],
         [file("text.json", "no JSON"), "format_unsupported", undefined],
      ];
      for (const [at, reason, hash] of cases) {
         const { status, body } = await refusal(() =>
            read({ location: at, hash }),
         );
         expect([at, status, body.reason, body.detail]).toEqual([
            at,
            424,
            "CONTRACT_UNREADABLE",
            { reason },
         ]);
      }
   });

   it("is refused with the name of a connection that it gives two kinds of database", async () => {
      const input = (dialect: string, handle: string) => ({
         connectionName: "lake",
         handle,
         kind: "table",
         origin: "inferred",
         columns: [],
         schema: {
            type: "table",
            name: `lake:${handle}`,
            dialect,
            connection: "lake",
            tablePath: handle,
            fields: [],
         },
      });
      const inputs = [input("snowflake", "a"), input("postgres", "b")];
      const schema = { formatVersion: 1, capturedAt: "", inputs };
      const at = file("two-kinds.json", JSON.stringify({ schema }));
      const { status, body } = await refusal(() => read({ location: at }));
      expect(status).toBe(424);
      expect(body).toMatchObject({
         reason: "CONTRACT_UNREADABLE",
         detail: { reason: "format_unsupported" },
      });
      expect(body.message).toContain(
         'it gives connection "lake" two kinds of database, snowflake and postgres. Send the right contract file as `contractLocation`, or publish a new version.',
      );
   });

   it("says what a hash looks like when the one sent is of another form", async () => {
      const at = file("same.json", TEXT);
      for (const hash of [HASH.toUpperCase(), "", 7]) {
         const { body } = await refusal(() => read({ location: at, hash }));
         expect(body.detail).toEqual({ reason: "hash_mismatch" });
         expect(body.message).toContain("64 lower-case hex digits");
      }
      const other = await refusal(() =>
         read({ location: at, hash: sha256Hex("other") }),
      );
      expect(other.body.message).not.toContain("hex digits");
   });

   it("answers 503 when the storage may answer later, and quotes nothing that it said", async () => {
      const bytes = spyOn(location, "contractBytesAt").mockRejectedValue(
         Object.assign(new Error("host db7.internal does not exist"), {
            code: "ETIMEDOUT",
         }),
      );
      try {
         const { status, body } = await refusal(() =>
            read({ location: path.join(dir, "c.json"), hash: HASH }),
         );
         expect([status, body.reason, body.detail]).toEqual([
            503,
            "CONTRACT_UNAVAILABLE",
            { reason: "storage_unavailable" },
         ]);
         expect(JSON.stringify(body)).not.toMatch(/db7|does not exist/);
      } finally {
         bytes.mockRestore();
      }
   });
});

describe("a signed link", () => {
   it("is read once, and recorded and shown without its signature", async () => {
      const warned = spyOn(logger, "warn");
      try {
         const { asked, fetch } = answering(TEXT);
         const found = (await read(
            { location: LINK, hash: HASH },
            { fetch },
         )) as ReadContract;
         expect(asked).toEqual([LINK]);
         expect(found.text).toBe(TEXT);
         expect(found.recordedLocation).toBe(
            "https://files.example.com/contracts/v1/c.json",
         );
         for (const [text, status, code, reason] of [
            ["no", 403, 424, "not_found"],
            ["no", 404, 424, "not_found"],
            ["no", 500, 503, "storage_unavailable"],
            ["other", 200, 424, "hash_mismatch"],
         ] as const) {
            const link = answering(text, status);
            const answer = await refusal(() =>
               read({ location: LINK, hash: HASH }, link),
            );
            expect([answer.status, answer.body.detail]).toEqual([
               code,
               { reason },
            ]);
            expect(link.asked).toHaveLength(1);
            expect(JSON.stringify(answer.body)).not.toContain("s3cr3t");
         }
         expect(JSON.stringify(warned.mock.calls)).not.toContain("s3cr3t");
      } finally {
         warned.mockRestore();
      }
   });

   it("is not asked for outside the https roots, also when it redirects there", async () => {
      const { asked, fetch } = answering(TEXT);
      for (const link of [
         "https://elsewhere.example.com/contracts/c.json?sig=s3cr3t",
         "https://files.example.com/contracts2/c.json?sig=s3cr3t",
         "https://files.example.com/contracts/../c.json?sig=s3cr3t",
         "https://files.example.com/contracts/%2e%2e/c.json?sig=s3cr3t",
         "https://files.example.com/contracts/a%2f..%2fc.json?sig=s3cr3t",
         "https://files.example.com/contracts\\..\\c.json?sig=s3cr3t",
         "https://files.example.com:8443/contracts/c.json?sig=s3cr3t",
         "https://files.example.com@elsewhere.example.com/contracts/c.json",
      ]) {
         const { status, body } = await refusal(() =>
            read({ location: link, hash: HASH }, { fetch }),
         );
         expect([link, status, body.reason]).toEqual([
            link,
            424,
            "CONTRACT_LOCATION_NOT_ALLOWED",
         ]);
         expect(JSON.stringify(body)).not.toContain("s3cr3t");
      }
      expect(asked).toEqual([]);
      const hops: string[] = [];
      const { status, body } = await refusal(() =>
         read(
            { location: LINK, hash: HASH },
            {
               fetch: async (url) => {
                  hops.push(url);
                  return new Response(null, {
                     status: 302,
                     headers: { location: "https://elsewhere.example.com/c" },
                  });
               },
            },
         ),
      );
      expect([status, body.reason, hops]).toEqual([
         424,
         "CONTRACT_LOCATION_NOT_ALLOWED",
         [LINK],
      ]);
   });
});
