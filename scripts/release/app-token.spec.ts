// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { beforeEach, describe, expect, it } from "bun:test";
import { createVerify, generateKeyPairSync } from "node:crypto";
import {
  appJwt,
  clearTokenCache,
  decodeKeychainPassword,
  JWT_TTL_SECONDS,
  keychainService,
  main,
  parseRepo,
  PERMISSIONS,
  readAppKey,
  redact,
} from "./app-token.mjs";

const { privateKey, publicKey } = generateKeyPairSync("rsa", {
  modulusLength: 2048,
});
const PEM = privateKey.export({ type: "pkcs1", format: "pem" }).toString();
// Built at runtime so the secret scanner does not read a token-shaped literal.
const TOKEN = ["ghs", "fake".repeat(9)].join("_");
const NOW = Date.parse("2026-12-20T12:00:00Z");

/** A fake `security`: one item per service, the PEM printed as hex like the real one. */
function keychain(items: Record<string, { acct: string; pem: string }>) {
  return (args: string[]) => {
    const item = items[args[args.indexOf("-s") + 1]];
    if (!item) return { status: 44, stdout: "" };
    if (args.includes("-w"))
      return {
        status: 0,
        stdout: `${Buffer.from(item.pem).toString("hex")}\n`,
      };
    return {
      status: 0,
      stdout: `keychain: "login"\nattributes:\n    "acct"<blob>="${item.acct}"\n    "svce"<blob>="x"\n`,
    };
  };
}
const noKeychain = () => ({ status: 44, stdout: "" });

function sink() {
  let text = "";
  return {
    write: (s: string) => ((text += s), true),
    get text() {
      return text;
    },
  };
}

/** A fake GitHub: the installation lookup, then the token mint. Records each call. */
function github({
  mintStatus = 201,
  mintBody = { token: TOKEN, expires_at: "2026-12-20T13:00:00Z" },
} = {}) {
  const calls: { url: string; method: string; auth: string; body: unknown }[] =
    [];
  const fetch = async (
    url: string,
    init: { method: string; headers: Record<string, string>; body?: string },
  ) => {
    calls.push({
      url,
      method: init.method,
      auth: init.headers.authorization,
      body: init.body ? JSON.parse(init.body) : null,
    });
    if (url.endsWith("/installation")) return Response.json({ id: 77 });
    return Response.json(mintBody, { status: mintStatus });
  };
  return { fetch, calls };
}

const decode = (part: string) =>
  JSON.parse(Buffer.from(part, "base64url").toString("utf8"));

beforeEach(() => clearTokenCache());

describe("appJwt", () => {
  it("is an RS256 JWT for the App, valid for 9 minutes, signed by its key", () => {
    const jwt = appJwt({ appId: "4242", pem: PEM, now: NOW });
    const [h, p, sig] = jwt.split(".");
    expect(jwt.split(".")).toHaveLength(3);
    expect(decode(h)).toEqual({ alg: "RS256", typ: "JWT" });
    const payload = decode(p);
    const t = NOW / 1000;
    expect(payload.iss).toBe("4242");
    expect(payload.exp).toBe(t + JWT_TTL_SECONDS);
    expect(JWT_TTL_SECONDS).toBe(540);
    expect(payload.iat).toBeLessThan(t);
    expect(payload.exp - payload.iat).toBeLessThanOrEqual(600);
    const v = createVerify("RSA-SHA256");
    v.update(`${h}.${p}`);
    expect(v.verify(publicKey, Buffer.from(sig, "base64url"))).toBe(true);
  });

  it("refuses a key that is not a PEM", () => {
    expect(() => appJwt({ appId: "1", pem: "nope" })).toThrow(
      /not a readable PEM/,
    );
  });
});

describe("readAppKey", () => {
  it("reads the App id from the item's account and decodes the hex PEM", () => {
    const k = readAppKey("author", {
      env: {},
      security: keychain({
        [keychainService("author")]: { acct: "99", pem: PEM },
      }),
    });
    expect(k).toEqual({ appId: "99", pem: PEM, from: "keychain" });
  });

  it("falls back to the env path when the Keychain has no item", () => {
    const k = readAppKey("reviewer", {
      env: {
        PUBLISHER_REVIEWER_APP_KEY_PATH: "/k.pem",
        PUBLISHER_REVIEWER_APP_ID: "7",
      },
      security: noKeychain,
      readFile: (p: string) => (p === "/k.pem" ? PEM : ""),
    });
    expect(k).toEqual({ appId: "7", pem: PEM, from: "env" });
  });

  it("leaves a plain password alone", () => {
    expect(decodeKeychainPassword("-----BEGIN X-----\n")).toBe(
      "-----BEGIN X-----",
    );
  });
});

describe("main", () => {
  it("prints only the token to stdout, scoped to the one repository", async () => {
    const out = sink();
    const err = sink();
    const gh = github();
    const code = await main(
      ["reviewer", "--repo", "example-org/example-repo"],
      {
        stdout: out,
        stderr: err,
        fetch: gh.fetch,
        now: () => NOW,
        env: {},
        security: keychain({
          [keychainService("reviewer")]: { acct: "5", pem: PEM },
        }),
      },
    );
    expect(code).toBe(0);
    expect(out.text).toBe(`${TOKEN}\n`);
    expect(err.text).toBe("");
    expect(gh.calls.map((c) => `${c.method} ${c.url}`)).toEqual([
      "GET https://api.github.com/repos/example-org/example-repo/installation",
      "POST https://api.github.com/app/installations/77/access_tokens",
    ]);
    expect(gh.calls[1].body).toEqual({
      repositories: ["example-repo"],
      permissions: PERMISSIONS.reviewer,
    });
    expect(gh.calls[0].auth).toMatch(/^Bearer [\w-]+\.[\w-]+\.[\w-]+$/);
  });

  it("refuses with exit 2 and no stdout when there is no key", async () => {
    const out = sink();
    const err = sink();
    const gh = github();
    const code = await main(["author"], {
      stdout: out,
      stderr: err,
      fetch: gh.fetch,
      env: {},
      security: noKeychain,
    });
    expect(code).toBe(2);
    expect(out.text).toBe("");
    expect(err.text).toContain('no Keychain item "publisher-author-app"');
    expect(gh.calls).toHaveLength(0);
  });

  it("refuses an unknown role and a malformed repo", async () => {
    for (const argv of [["admin"], ["author", "--repo", "nope"], []]) {
      const out = sink();
      expect(
        await main(argv, {
          stdout: out,
          stderr: sink(),
          env: {},
          security: noKeychain,
        }),
      ).toBe(2);
      expect(out.text).toBe("");
    }
  });

  it("refuses a --repo with no value or an empty one, and mints nothing", async () => {
    for (const argv of [
      ["author", "--repo"],
      ["author", "--repo", ""],
      ["author", "--repo="],
    ]) {
      const gh = github();
      const out = sink();
      const err = sink();
      expect(
        await main(argv, {
          stdout: out,
          stderr: err,
          fetch: gh.fetch,
          now: () => NOW,
          env: {},
          security: keychain({
            [keychainService("author")]: { acct: "5", pem: PEM },
          }),
        }),
      ).toBe(2);
      expect(out.text).toBe("");
      expect(err.text).toContain("--repo needs owner/name");
      expect(gh.calls).toHaveLength(0);
    }
  });

  it("never writes the token to stderr, even when GitHub's error echoes it", async () => {
    const err = sink();
    const out = sink();
    const gh = github({
      mintStatus: 422,
      mintBody: { message: `bad request near ${TOKEN}` } as never,
    });
    const code = await main(["author"], {
      stdout: out,
      stderr: err,
      fetch: gh.fetch,
      now: () => NOW,
      env: {},
      security: keychain({
        [keychainService("author")]: { acct: "5", pem: PEM },
      }),
    });
    expect(code).toBe(1);
    expect(out.text).toBe("");
    expect(err.text).toContain("422");
    expect(err.text).not.toContain(TOKEN);
    expect(err.text).not.toContain(PEM.split("\n")[1]);
  });

  it("mints once and answers from memory after", async () => {
    const gh = github();
    const opts = {
      stdout: sink(),
      stderr: sink(),
      fetch: gh.fetch,
      now: () => NOW,
      env: {},
      security: keychain({
        [keychainService("author")]: { acct: "5", pem: PEM },
      }),
    };
    const first = { ...opts, stdout: sink() };
    const second = { ...opts, stdout: sink() };
    expect(await main(["author"], first)).toBe(0);
    expect(await main(["author"], second)).toBe(0);
    expect(first.stdout.text).toBe(`${TOKEN}\n`);
    expect(second.stdout.text).toBe(`${TOKEN}\n`);
    expect(gh.calls).toHaveLength(2);
  });

  it("refuses repo names GitHub would not accept", () => {
    expect(parseRepo("a-b/c.d_e")).toEqual(["a-b", "c.d_e"]);
    for (const bad of [
      "a/b/c",
      "a",
      "/b",
      "a/",
      "-a/b",
      "a/..",
      "a/b?x=1",
      "a b/c",
      "a/b#c",
    ]) {
      expect(() => parseRepo(bad)).toThrow(/owner\/name/);
    }
  });

  it("asks for no more than each role's grant", () => {
    expect(PERMISSIONS.author).not.toHaveProperty("issues");
    for (const p of Object.values(PERMISSIONS)) {
      expect(p).not.toHaveProperty("workflows");
      expect(p).not.toHaveProperty("administration");
    }
  });

  it("redacts token-shaped text", () => {
    expect(redact(`x ${TOKEN} y ghp_abc`)).toBe("x [redacted] y [redacted]");
  });
});
