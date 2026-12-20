// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { beforeEach, describe, expect, it } from "bun:test";
import {
  appsOn,
  appToken,
  botLogin,
  clearTokens,
  ghEnv,
  IDENTITIES,
  mergeEnv,
  prComments,
  trustedMarkerAuthor,
} from "./identities.mjs";

const ids = {
  authorApp: "pa-author",
  reviewerApp: "pa-reviewer",
  maintainers: ["KyleNesbit"],
};
const ON = { PUBLISHER_AGENT_IDENTITY: "apps" };
const TOKEN = "ghs_reviewerTOKEN";
const ok = () => ({ status: 0, stdout: `${TOKEN}\n`, stderr: "" });

beforeEach(() => clearTokens());

describe("the allowlist", () => {
  it("names both Apps by slug and at least one maintainer", () => {
    expect(IDENTITIES.authorApp).toMatch(/^[a-z0-9-]+$/);
    expect(IDENTITIES.reviewerApp).toMatch(/^[a-z0-9-]+$/);
    expect(IDENTITIES.maintainers.length).toBeGreaterThan(0);
    expect(botLogin("reviewer", ids)).toBe("pa-reviewer[bot]");
  });
});

describe("trustedMarkerAuthor", () => {
  it("accepts the reviewer bot and a maintainer", () => {
    expect(trustedMarkerAuthor({ login: "pa-reviewer[bot]" }, ids)).toBe(true);
    expect(
      trustedMarkerAuthor({ login: "pa-reviewer", __typename: "Bot" }, ids),
    ).toBe(true);
    expect(trustedMarkerAuthor({ login: "kylenesbit" }, ids)).toBe(true);
  });

  it("refuses a person who took the bot's bare slug, the author App and anyone else", () => {
    expect(trustedMarkerAuthor({ login: "pa-reviewer" }, ids)).toBe(false);
    expect(
      trustedMarkerAuthor({ login: "pa-reviewer", __typename: "User" }, ids),
    ).toBe(false);
    expect(trustedMarkerAuthor({ login: "pa-author[bot]" }, ids)).toBe(false);
    expect(trustedMarkerAuthor({ login: "someone" }, ids)).toBe(false);
    expect(trustedMarkerAuthor(null, ids)).toBe(false);
  });
});

describe("prComments", () => {
  it("asks GraphQL for each author's type and parses one comment per line", () => {
    let seen: string[] = [];
    const gh = (args: string[]) => {
      seen = args;
      return {
        status: 0,
        stdout:
          '{"author":{"__typename":"Bot","login":"pa-reviewer"},"body":"x"}\n',
        stderr: "",
      };
    };
    const c = prComments(gh, 12);
    expect(c).toEqual([
      { author: { __typename: "Bot", login: "pa-reviewer" }, body: "x" },
    ]);
    expect(seen).toContain("pr=12");
    expect(seen.join(" ")).toContain("__typename");
  });
});

describe("tokens", () => {
  it("changes nothing with the switch off", () => {
    const env = { PATH: "/bin" };
    expect(appsOn(env)).toBe(false);
    expect(
      ghEnv("author", {
        env,
        run: () => {
          throw new Error("must not mint");
        },
      }),
    ).toBe(env);
    expect(mergeEnv("main", { env })).toBe(env);
  });

  it("merges into release/* as the reviewer App, and refuses main", () => {
    const calls: string[] = [];
    const run = (role: string, repo: string) => (
      calls.push(`${role} ${repo}`),
      ok()
    );
    expect(
      mergeEnv("release/0.29", { env: ON, run, repo: "o/r" }).GH_TOKEN,
    ).toBe(TOKEN);
    expect(calls).toEqual(["reviewer o/r"]);
    expect(() => mergeEnv("main", { env: ON, run })).toThrow(
      /release\/\* only/,
    );
    expect(() => mergeEnv("release/0.29/x", { env: ON, run })).toThrow();
  });

  it("mints once per role and repo, in memory", () => {
    let n = 0;
    const run = () => (n++, ok());
    appToken("author", { run, repo: "o/r" });
    appToken("author", { run, repo: "o/r" });
    appToken("reviewer", { run, repo: "o/r" });
    expect(n).toBe(2);
  });

  it("reports app-token's reason, not a token", () => {
    const run = () => ({
      status: 2,
      stdout: "",
      stderr: "app-token: no key for the author App",
    });
    expect(() => appToken("author", { run })).toThrow(
      /no key for the author App/,
    );
  });
});
