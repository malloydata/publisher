// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { beforeEach, describe, expect, it } from "bun:test";
import {
  appsOn,
  appToken,
  assertHeadNotPushedByReviewer,
  botLogin,
  clearTokens,
  ghEnv,
  IDENTITIES,
  mergeEnv,
  prComments,
  trustedMarkerAuthor,
} from "./identities.mjs";
import { TransientError } from "./required-checks.mjs";

const ids = {
  authorApp: "pa-author",
  reviewerApp: "pa-reviewer",
  maintainers: [{ login: "maint", id: 101 }],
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
    for (const m of IDENTITIES.maintainers)
      expect(Number.isInteger(m.id)).toBe(true);
    expect(botLogin("reviewer", ids)).toBe("pa-reviewer[bot]");
  });
});

describe("trustedMarkerAuthor", () => {
  it("accepts the reviewer bot and a maintainer", () => {
    expect(trustedMarkerAuthor({ login: "pa-reviewer[bot]" }, ids)).toBe(true);
    expect(
      trustedMarkerAuthor({ login: "pa-reviewer", __typename: "Bot" }, ids),
    ).toBe(true);
    expect(trustedMarkerAuthor({ login: "maint", databaseId: 101 }, ids)).toBe(
      true,
    );
    expect(trustedMarkerAuthor({ login: "renamed", id: 101 }, ids)).toBe(true);
  });

  it("refuses a person who took the bot's bare slug, the author App and anyone else", () => {
    expect(trustedMarkerAuthor({ login: "pa-reviewer" }, ids)).toBe(false);
    expect(
      trustedMarkerAuthor({ login: "pa-reviewer", __typename: "User" }, ids),
    ).toBe(false);
    expect(trustedMarkerAuthor({ login: "pa-author[bot]" }, ids)).toBe(false);
    expect(trustedMarkerAuthor({ login: "someone" }, ids)).toBe(false);
    // A maintainer's login with another id: the login was renamed and retaken.
    expect(trustedMarkerAuthor({ login: "maint" }, ids)).toBe(false);
    expect(trustedMarkerAuthor({ login: "maint", databaseId: 999 }, ids)).toBe(
      false,
    );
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
    expect(seen.join(" ")).toContain("lastEditedAt editor");
  });
  it("throws TransientError on an outage or a rate limit, Error on anything else", () => {
    for (const stderr of ["HTTP 502: Bad Gateway", "dial tcp: lookup api.github.com: ENOTFOUND", "HTTP 403: secondary rate limit"]) {
      expect(() => prComments(() => ({ status: 1, stdout: "", stderr }), 12)).toThrow(TransientError);
    }
    let err: unknown;
    try {
      prComments(() => ({ status: 1, stdout: "", stderr: "HTTP 404: Not Found" }), 12);
    } catch (e) {
      err = e;
    }
    expect(err).toBeInstanceOf(Error);
    expect(err).not.toBeInstanceOf(TransientError);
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
    // Each mint answers a different token, so a cached answer is told apart from a fresh one.
    const run = () => (
      n++,
      { status: 0, stdout: `ghs_token${n}\n`, stderr: "" }
    );
    expect(appToken("author", { run, repo: "o/r" })).toBe("ghs_token1");
    expect(appToken("author", { run, repo: "o/r" })).toBe("ghs_token1");
    expect(appToken("reviewer", { run, repo: "o/r" })).toBe("ghs_token2");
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

describe("assertHeadNotPushedByReviewer", () => {
  const HEAD = "a".repeat(40);
  const kyle = { name: "Kyle Nesbit", email: "kjnesbit@example.com" };
  const reviewerGit = {
    name: "pa-reviewer[bot]",
    email: "123+pa-reviewer[bot]@users.noreply.github.com",
  };
  const timeline =
    (...events: object[]) =>
    () => ({
      status: 0,
      stdout: events.map((e) => JSON.stringify(e)).join("\n") + "\n",
      stderr: "",
    });
  const committed = (
    author: object,
    committer: object = author,
    sha = HEAD,
  ) => ({
    event: "committed",
    sha,
    author,
    committer,
  });
  const check = (gh: () => object, env: object = ON) =>
    assertHeadNotPushedByReviewer(7, { gh: gh as never, head: HEAD, env, ids });

  it("passes a head the maintainer wrote and the author App pushed", () => {
    expect(() =>
      check(
        timeline(committed(kyle), {
          event: "head_ref_force_pushed",
          actor: { login: "pa-author[bot]", type: "Bot" },
        }),
      ),
    ).not.toThrow();
  });

  it("refuses a force-push by the reviewer App", () => {
    expect(() =>
      check(
        timeline(committed(kyle), {
          event: "head_ref_force_pushed",
          actor: { login: "pa-reviewer[bot]", type: "Bot" },
        }),
      ),
    ).toThrow(/force-pushed/);
  });

  it("refuses a head commit the reviewer App authored or committed", () => {
    expect(() => check(timeline(committed(reviewerGit)))).toThrow(
      /reviewer App/,
    );
    expect(() => check(timeline(committed(kyle, reviewerGit)))).toThrow(
      /reviewer App/,
    );
    expect(() =>
      check(
        timeline(
          committed(kyle, {
            name: "x",
            email: "pa-reviewer[bot]@users.noreply.github.com",
          }),
        ),
      ),
    ).toThrow(/reviewer App/);
  });

  it("refuses when it cannot see the head", () => {
    expect(() =>
      check(timeline(committed(kyle, kyle, "b".repeat(40)))),
    ).toThrow(/does not list head/);
    expect(() =>
      check(() => ({ status: 1, stdout: "", stderr: "boom" })),
    ).toThrow(/could not read the timeline/);
  });

  it("does nothing with the switch off", () => {
    const gh = () => {
      throw new Error("must not call gh");
    };
    expect(() => check(gh, {})).not.toThrow();
  });
});
