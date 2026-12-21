#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Mint a GitHub App installation token for one of the two agent identities
// (docs/agents/github-apps.md) and print it to stdout, for
//
//   GH_TOKEN=$(node scripts/release/app-token.mjs author) gh pr create ...
//   node scripts/release/app-token.mjs reviewer --repo <owner>/<name>
//
// The App's private key and id come from the macOS Keychain item named
// `publisher-<role>-app` (its account is the App id, its password the PEM).
// Where there is no Keychain, or no item, PUBLISHER_<ROLE>_APP_KEY_PATH names
// the PEM and PUBLISHER_<ROLE>_APP_ID the App id. The script signs an RS256
// App JWT that expires in 9 minutes, finds the App's installation on the
// repository, and mints a token scoped to that one repository.
//
// The token goes to stdout and nowhere else: never to stderr, a log or a file.
// A process that imports this module keeps it in memory only, until shortly
// before it expires. Exit codes: 0 token printed, 1 GitHub refused, 2 usage or
// no key.

import { spawnSync } from "node:child_process";
import { createPrivateKey, createSign } from "node:crypto";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

export const ROLES = ["author", "reviewer"];
export const API = "https://api.github.com";
export const DEFAULT_REPO = "malloydata/publisher";
/** The App JWT's lifetime. GitHub refuses one that ends more than 10 minutes out. */
export const JWT_TTL_SECONDS = 9 * 60;
/** How far `iat` is set back, for clock drift between here and GitHub. */
export const JWT_BACKDATE_SECONDS = 60;
/** A cached token is dropped this long before GitHub says it expires. */
const REFRESH_MARGIN_MS = 5 * 60 * 1000;

/**
 * The permissions each role's token is minted with: the App's grant
 * (docs/agents/github-apps.md), asked for explicitly so a wider grant added to
 * an App later does not widen the token.
 */
export const PERMISSIONS = {
  author: {
    contents: "write",
    pull_requests: "write",
    checks: "read",
    statuses: "read",
    actions: "read",
    metadata: "read",
  },
  reviewer: {
    contents: "write",
    pull_requests: "write",
    issues: "write",
    checks: "read",
    statuses: "read",
    actions: "read",
    metadata: "read",
  },
};

const OWNER = /^[A-Za-z0-9](?:[A-Za-z0-9-]{0,38})$/;
const NAME = /^[A-Za-z0-9._-]{1,100}$/;

/** `owner/name` as `[owner, name]`, refusing any character GitHub does not allow there. */
export function parseRepo(repo) {
  const parts = String(repo ?? "").split("/");
  const [owner, name] = parts;
  if (
    parts.length !== 2 ||
    !OWNER.test(owner) ||
    !NAME.test(name) ||
    name === "." ||
    name === ".."
  ) {
    throw new AppTokenError(`--repo must be owner/name, not "${repo}"`, 2);
  }
  return [owner, name];
}

/** The Keychain service name of a role's key. */
export const keychainService = (role) => `publisher-${role}-app`;
const envPrefix = (role) => `PUBLISHER_${role.toUpperCase()}_APP`;

export class AppTokenError extends Error {
  constructor(message, exitCode = 1) {
    super(message);
    this.exitCode = exitCode;
  }
}

/** Run `security`; returns `{ status, stdout }`. Its stderr is discarded. */
function securityRun(args) {
  const r = spawnSync("security", args, { encoding: "utf8" });
  return { status: r.error ? 127 : (r.status ?? 1), stdout: r.stdout ?? "" };
}

/**
 * `security find-generic-password -w` prints a password holding a newline,
 * as every PEM does, as hex. Turn that back into text.
 */
export function decodeKeychainPassword(out) {
  const s = out.replace(/\n$/, "");
  if (/^(?:[0-9a-f]{2})+$/i.test(s) && !s.startsWith("-----")) {
    return Buffer.from(s, "hex").toString("utf8");
  }
  return s;
}

/**
 * The role's `{ appId, pem, from }`: the Keychain first, then the env vars.
 * Throws an AppTokenError (exit 2) when neither has it; the message names
 * where it looked, never any key material.
 */
export function readAppKey(
  role,
  { env = process.env, security = securityRun, readFile = readFileSync } = {},
) {
  const service = keychainService(role);
  const attrs = security(["find-generic-password", "-s", service]);
  if (attrs.status === 0) {
    const acct = attrs.stdout.match(/"acct"<blob>="([^"]*)"/)?.[1];
    const pw = security(["find-generic-password", "-s", service, "-w"]);
    if (pw.status === 0 && acct) {
      return {
        appId: acct,
        pem: decodeKeychainPassword(pw.stdout),
        from: "keychain",
      };
    }
  }
  const path = env[`${envPrefix(role)}_KEY_PATH`];
  const appId = env[`${envPrefix(role)}_ID`];
  if (path && appId) {
    let pem;
    try {
      pem = readFile(path, "utf8");
    } catch (e) {
      throw new AppTokenError(
        `${envPrefix(role)}_KEY_PATH could not be read (${e.code ?? "error"})`,
        2,
      );
    }
    return { appId: String(appId), pem, from: "env" };
  }
  throw new AppTokenError(
    `no key for the ${role} App: no Keychain item "${service}" (with the App id as its account), ` +
      `and ${envPrefix(role)}_KEY_PATH with ${envPrefix(role)}_ID are not both set. ` +
      `See docs/agents/github-apps.md.`,
    2,
  );
}

const b64url = (buf) => Buffer.from(buf).toString("base64url");

/** An RS256 App JWT: `iat` set back a minute, `exp` JWT_TTL_SECONDS out, `iss` the App id. */
export function appJwt({ appId, pem, now = Date.now() }) {
  let key;
  try {
    key = createPrivateKey(pem);
  } catch {
    throw new AppTokenError("the App private key is not a readable PEM", 2);
  }
  const t = Math.floor(now / 1000);
  const header = b64url(JSON.stringify({ alg: "RS256", typ: "JWT" }));
  const payload = b64url(
    JSON.stringify({
      iat: t - JWT_BACKDATE_SECONDS,
      exp: t + JWT_TTL_SECONDS,
      iss: String(appId),
    }),
  );
  const signer = createSign("RSA-SHA256");
  signer.update(`${header}.${payload}`);
  return `${header}.${payload}.${b64url(signer.sign(key))}`;
}

async function call(fetchImpl, method, path, bearer, body) {
  const res = await fetchImpl(`${API}${path}`, {
    method,
    headers: {
      authorization: `Bearer ${bearer}`,
      accept: "application/vnd.github+json",
      "x-github-api-version": "2022-11-28",
      "user-agent": "publisher-release-scripts",
      ...(body ? { "content-type": "application/json" } : {}),
    },
    body: body ? JSON.stringify(body) : undefined,
  });
  let json = null;
  try {
    json = await res.json();
  } catch {
    // An empty or non-JSON body; the status says enough.
  }
  if (!res.ok) {
    // GitHub's message only: never echo a request header or a response token.
    const msg = typeof json?.message === "string" ? json.message : "";
    throw new AppTokenError(
      `${method} ${path}: ${res.status}${msg ? ` ${msg}` : ""}`,
    );
  }
  return json;
}

const cache = new Map();

/** Drop every cached token (for specs). */
export function clearTokenCache() {
  cache.clear();
}

/**
 * An installation token for `role` on `repo` (`owner/name`), scoped to that
 * repository, from the in-memory cache while it has more than five minutes left.
 */
export async function mintToken(
  role,
  {
    repo = DEFAULT_REPO,
    fetch: fetchImpl = globalThis.fetch,
    now = Date.now,
    ...keyOpts
  } = {},
) {
  if (!ROLES.includes(role))
    throw new AppTokenError(`role must be one of ${ROLES.join(", ")}`, 2);
  const [owner, name] = parseRepo(repo);
  const id = `${role} ${owner}/${name}`.toLowerCase();
  const hit = cache.get(id);
  if (hit && hit.expiresAt - REFRESH_MARGIN_MS > now()) return hit.token;

  const { appId, pem } = readAppKey(role, keyOpts);
  const jwt = appJwt({ appId, pem, now: now() });
  const installation = await call(
    fetchImpl,
    "GET",
    `/repos/${owner}/${name}/installation`,
    jwt,
  );
  if (!installation?.id)
    throw new AppTokenError(
      `the ${role} App is not installed on ${owner}/${name}`,
    );
  const minted = await call(
    fetchImpl,
    "POST",
    `/app/installations/${installation.id}/access_tokens`,
    jwt,
    { repositories: [name], permissions: PERMISSIONS[role] },
  );
  if (typeof minted?.token !== "string")
    throw new AppTokenError("GitHub returned no token");
  const expiresAt =
    Date.parse(minted.expires_at ?? "") || now() + 60 * 60 * 1000;
  cache.set(id, { token: minted.token, expiresAt });
  return minted.token;
}

export function parseArgs(argv) {
  const out = { role: null, repo: process.env.GH_REPO || DEFAULT_REPO };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--repo" || a.startsWith("--repo=")) {
      out.repo = a === "--repo" ? argv[++i] : a.slice("--repo=".length);
      if (!out.repo) throw new AppTokenError("--repo needs owner/name", 2);
    } else if (!out.role && !a.startsWith("-")) out.role = a;
    else throw new AppTokenError(`unexpected argument "${a}"`, 2);
  }
  if (!ROLES.includes(out.role)) {
    throw new AppTokenError(
      `usage: app-token.mjs <${ROLES.join("|")}> [--repo owner/name]`,
      2,
    );
  }
  return out;
}

/** Hide anything shaped like a GitHub token. */
export const redact = (s) =>
  String(s).replace(/\bgh[a-z]_[A-Za-z0-9_]+/g, "[redacted]");

/** The CLI: the token on `stdout`, a one-line reason on `stderr`; returns the exit code. */
export async function main(
  argv,
  { stdout = process.stdout, stderr = process.stderr, ...opts } = {},
) {
  try {
    const { role, repo } = parseArgs(argv);
    const token = await mintToken(role, { repo, ...opts });
    stdout.write(`${token}\n`);
    return 0;
  } catch (e) {
    const code = e instanceof AppTokenError ? e.exitCode : 1;
    const msg = redact(
      e instanceof AppTokenError ? e.message : `failed: ${e?.message ?? e}`,
    );
    stderr.write(`app-token: ${msg}\n`);
    return code;
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  process.exitCode = await main(process.argv.slice(2));
}
