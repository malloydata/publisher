// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it, spyOn } from "bun:test";
import { execFileSync } from "child_process";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { simpleGit, type SimpleGitOptions } from "simple-git";
import {
   internalErrorToHttpError,
   PackageFetchFailedError,
} from "../../errors";
import { logger } from "../../logger";
import { assertNoGitHubQuery, GitPackageSource } from "./git_source";

/**
 * A simple-git stand-in: each clone answers with the next result. One that
 * succeeds checks out its `--branch`, or the default branch `trunk`.
 */
function fakeGit(results: (Error | null)[]) {
   const calls: Record<string, unknown>[] = [];
   const envs: Record<string, string | undefined>[] = [];
   const factory = () => ({
      env(vars: Record<string, string | undefined>) {
         envs.push(vars);
         return this;
      },
      clone(
         _url: string,
         dir: string,
         options: Record<string, unknown>,
         callback: (err: Error | null) => void,
      ) {
         calls.push(options);
         const result = results.shift() ?? null;
         if (result === null) {
            fs.mkdirSync(path.join(dir, ".git"), { recursive: true });
            fs.writeFileSync(
               path.join(dir, ".git", "HEAD"),
               `ref: refs/heads/${(options["--branch"] as string | undefined) ?? "trunk"}\n`,
            );
         }
         callback(result);
      },
   });
   return { git: factory as unknown as typeof simpleGit, calls, envs };
}

/** The real simple-git, its clone aimed at `url`: the one thing a spec cannot do offline is reach GitHub. */
function realGitCloning(url: string): typeof simpleGit {
   return ((options: Partial<SimpleGitOptions> = {}) => {
      const real = simpleGit(options);
      return new Proxy(real, {
         get(target, prop, receiver) {
            if (prop !== "clone") return Reflect.get(target, prop, receiver);
            return (_url: string, ...rest: unknown[]) =>
               (target.clone as (...args: unknown[]) => unknown)(url, ...rest);
         },
      });
   }) as typeof simpleGit;
}

describe("GitPackageSource on the real simple-git", () => {
   const GUARDED = {
      EDITOR: "vi",
      GIT_ASKPASS: "/bin/true",
      GIT_TERMINAL_PROMPT: "0",
   };
   let saved: Record<string, string | undefined>;
   afterEach(() => {
      for (const [key, value] of Object.entries(saved)) {
         if (value === undefined) delete process.env[key];
         else process.env[key] = value;
      }
   });

   it("clones a local bare repository on a host that sets the variables simple-git guards", async () => {
      saved = Object.fromEntries(
         Object.keys(GUARDED).map((key) => [key, process.env[key]]),
      );
      Object.assign(process.env, GUARDED);
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "git-source-real-"));
      try {
         const work = path.join(dir, "work");
         const bare = path.join(dir, "bare.git");
         const git = (cwd: string, ...args: string[]) =>
            execFileSync(
               "git",
               [
                  "-c",
                  "user.name=t",
                  "-c",
                  "user.email=t@example.test",
                  "-c",
                  "commit.gpgsign=false",
                  ...args,
               ],
               { cwd, stdio: "ignore", env: { PATH: process.env.PATH } },
            );
         fs.mkdirSync(work);
         fs.writeFileSync(path.join(work, "publisher.json"), "{}");
         git(work, "init", "-q");
         git(work, "add", ".");
         git(work, "commit", "-q", "-m", "package");
         git(dir, "clone", "-q", "--bare", work, bare);

         await new GitPackageSource(realGitCloning(bare)).fetch(
            "https://github.com/owner/repo",
            path.join(dir, "pkg"),
         );

         expect(fs.existsSync(path.join(dir, "pkg", "publisher.json"))).toBe(
            true,
         );
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   it("reaches git, whose own error answers, on a host that sets the variables simple-git guards", async () => {
      saved = Object.fromEntries(
         Object.keys(GUARDED).map((key) => [key, process.env[key]]),
      );
      Object.assign(process.env, GUARDED);
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "git-source-real-"));
      try {
         const missing = path.join(dir, "no-such-repository");
         const error = await new GitPackageSource(realGitCloning(missing))
            .fetch("https://github.com/owner/repo", path.join(dir, "pkg"))
            .then(
               () => undefined,
               (e: unknown) => e as Error,
            );
         // git words a missing repository differently on Windows; both name the path.
         expect(error?.message).toContain("fatal:");
         expect(error?.message).toContain("no-such-repository");
         expect(error?.message).not.toMatch(/environment guard|not permitted/);
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });
});

describe("GitPackageSource", () => {
   const dirs: string[] = [];
   const target = () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "git-source-"));
      dirs.push(dir);
      return path.join(dir, "pkg");
   };
   afterEach(() => {
      for (const dir of dirs.splice(0)) {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   it("clones a /tree/ location at the ref it names", async () => {
      const { git, calls } = fakeGit([null]);
      const fetched = await new GitPackageSource(git).fetch(
         "https://github.com/owner/repo/tree/v0.18.9",
         target(),
      );
      expect(calls).toHaveLength(1);
      expect(calls[0]["--branch"]).toBe("v0.18.9");
      expect(fetched).toEqual({ gitRef: "v0.18.9" });
   });

   it("answers no ref for a location that names none", async () => {
      const { git } = fakeGit([null]);
      expect(
         await new GitPackageSource(git).fetch(
            "https://github.com/owner/repo",
            target(),
         ),
      ).toEqual({});
   });

   it("runs git under LC_ALL=C, so the failure classes it is read by do not depend on the host's locale", async () => {
      const { git, envs } = fakeGit([null]);
      await new GitPackageSource(git).fetch(
         "https://github.com/owner/repo",
         target(),
      );
      expect(envs).toHaveLength(1);
      expect(envs[0].LC_ALL).toBe("C");
      // The rest of the environment goes on as it was.
      expect(envs[0].PATH).toBe(process.env.PATH);
   });

   it("serves the default branch when the ref is not a branch or a tag", async () => {
      const { git, calls } = fakeGit([
         new Error("fatal: Remote branch main not found in upstream origin"),
         null,
      ]);
      const fetched = await new GitPackageSource(git).fetch(
         "https://github.com/owner/repo/tree/main",
         target(),
      );
      expect(calls).toHaveLength(2);
      expect(calls[1]["--branch"]).toBeUndefined();
      // The default branch it fell back to, for the version to record (#2225).
      expect(fetched).toEqual({ gitRef: "trunk" });
   });

   it.each([
      ["https://github.com/o/r/tree/rélease/données", "rélease", "données"],
      [
         "https://tok:pw@github.com/o/r/tree/rélease/données",
         "rélease",
         "données",
      ],
      [
         "https:///tok:pw@github.com/o/r/tree/feat{1}/my pkg",
         "feat{1}",
         "my pkg",
      ],
   ])(
      "hands git the ref and the directory of %s as written, not as the URL parser spells them",
      async (location, ref, directory) => {
         const calls: { url: string; options: Record<string, unknown> }[] = [];
         const git = (() => ({
            env() {
               return this;
            },
            clone(
               url: string,
               dir: string,
               options: Record<string, unknown>,
               callback: (err: Error | null) => void,
            ) {
               calls.push({ url, options });
               fs.mkdirSync(path.join(dir, directory));
               callback(null);
            },
         })) as unknown as typeof simpleGit;
         await new GitPackageSource(git).fetch(location, target());
         expect(calls).toHaveLength(1);
         expect(calls[0].options["--branch"]).toBe(ref);
         expect(calls[0].url).not.toContain("pw");
      },
   );

   it("does not retry a clone failure that is not a missing ref", async () => {
      const { git, calls } = fakeGit([
         new Error(
            "remote: Repository not found.\nfatal: repository 'https://github.com/o/r/' not found",
         ),
      ]);
      await expect(
         new GitPackageSource(git).fetch(
            "https://github.com/owner/repo/tree/main",
            target(),
         ),
      ).rejects.toBeInstanceOf(PackageFetchFailedError);
      expect(calls).toHaveLength(1);
   });

   it.each([
      [
         "a repository git cannot find",
         "remote: Repository not found.\nfatal: repository 'https://github.com/o/r/' not found",
         "refused",
         424,
      ],
      [
         "a repository that asks for credentials",
         "fatal: could not read Username for 'https://github.com': terminal prompts disabled",
         "refused",
         424,
      ],
      [
         "a rejected credential",
         "fatal: Authentication failed for 'https://github.com/o/r/'",
         "refused",
         424,
      ],
      [
         // The clone host is always github.com, so a failed lookup is this server's own DNS (EAI_AGAIN included): a retry mends it.
         "a host that does not resolve",
         "fatal: unable to access 'https://github.com/o/r/': Could not resolve host: github.com",
         "unreachable",
         502,
      ],
      [
         "a certificate git does not trust",
         "fatal: unable to access 'https://github.com/o/r/': SSL certificate problem: unable to get local issuer certificate",
         "unreachable",
         502,
      ],
      [
         "a handshake that fails",
         "fatal: unable to access 'https://github.com/o/r/': OpenSSL SSL_connect: Connection reset by peer in connection to github.com:443",
         "unreachable",
         502,
      ],
      [
         "a connection that fails",
         "fatal: unable to access 'https://github.com/o/r/': Failed to connect to github.com port 443 after 5 ms: Couldn't connect to server",
         "unreachable",
         502,
      ],
      [
         "a server error",
         "fatal: unable to access 'https://github.com/o/r/': The requested URL returned error: 503",
         "unreachable",
         502,
      ],
      [
         "a throttle",
         "fatal: unable to access 'https://github.com/o/r/': The requested URL returned error: 429",
         "unreachable",
         502,
      ],
      [
         "a transfer cut short",
         "error: RPC failed; curl 56 OpenSSL SSL_read: Connection reset by peer\nfatal: early EOF",
         "unreachable",
         502,
      ],
      [
         "a server certificate git cannot verify",
         "fatal: unable to access 'https://github.com/o/r/': server certificate verification failed. CAfile: /etc/ssl/certs/ca-certificates.crt CRLfile: none",
         "unreachable",
         502,
      ],
      [
         "a peer certificate that is not OK",
         "fatal: unable to access 'https://github.com/o/r/': SSL peer certificate or SSH remote key was not OK",
         "unreachable",
         502,
      ],
      [
         "a lookup that times out",
         "fatal: unable to access 'https://github.com/o/r/': Resolving timed out after 10000 milliseconds",
         "unreachable",
         502,
      ],
      [
         "an HTTP/2 stream that is cut",
         "fatal: unable to access 'https://github.com/o/r/': HTTP/2 stream 1 was not closed cleanly: PROTOCOL_ERROR (err 1)",
         "unreachable",
         502,
      ],
      [
         "a server that closes without a reply",
         "fatal: unable to access 'https://github.com/o/r/': Empty reply from server",
         "unreachable",
         502,
      ],
      [
         "a remote that hangs up",
         "fatal: the remote end hung up unexpectedly",
         "unreachable",
         502,
      ],
      [
         "an HTTP error on the transfer, refused",
         "error: RPC failed; HTTP 403 curl 22 The requested URL returned error: 403\nfatal: the remote end hung up unexpectedly",
         "refused",
         424,
      ],
   ])(
      "answers %s by its cause, naming neither git's text nor the status",
      async (_label, message, failure, status) => {
         const { git } = fakeGit([new Error(message)]);
         const error = (await new GitPackageSource(git)
            .fetch("https://github.com/owner/repo/tree/main", target())
            .catch((e: unknown) => e)) as Error;
         expect(error).toBeInstanceOf(PackageFetchFailedError);
         expect((error as PackageFetchFailedError).failure).toBe(
            failure as "refused" | "unreachable",
         );
         expect(error.message).not.toMatch(/fatal|curl|503|429/);
         expect(internalErrorToHttpError(error, { log: false }).status).toBe(
            status,
         );
      },
   );

   it.each([
      "fatal: could not create work tree dir '/data/classless/pkg': Permission denied",
      "fatal: could not create leading directories of '/srv/hassle.malloy/pkg': No space left on device",
      "error: unable to write file /srv/tlsdata/pkg/a.malloy: No space left on device\nfatal: unable to checkout working tree",
      "fatal: could not create work tree dir '/mnt/ssl-certs/pkg': Read-only file system",
      // Git's own words inside a file name, on a line that is this disk's.
      "error: unable to create file Authentication failed.md: No space left on device\nfatal: unable to checkout working tree\nwarning: Clone succeeded, but checkout failed.",
      "error: unable to create file docs/Connection reset by peer.md: No space left on device\nfatal: unable to checkout working tree",
      "fatal: could not create work tree dir '/srv/gnutls-models/pkg': Permission denied",
      "error: unable to create file Repository not found.md: No space left on device\nfatal: unable to checkout working tree",
   ])(
      "leaves this server's own disk failure (%s) a 500, never the location's",
      async (message) => {
         const { git } = fakeGit([new Error(message)]);
         const error = (await new GitPackageSource(git)
            .fetch("https://github.com/owner/repo/tree/main", target())
            .catch((e: unknown) => e)) as Error;
         expect(error).not.toBeInstanceOf(PackageFetchFailedError);
         expect(internalErrorToHttpError(error, { log: false }).status).toBe(
            500,
         );
      },
   );

   it("logs a refused clone by its class, never as an HTTP status git did not answer", async () => {
      const warn = spyOn(logger, "warn").mockImplementation(
         (() => logger) as never,
      );
      try {
         const { git } = fakeGit([
            new Error(
               "fatal: Authentication failed for 'https://github.com/o/r/'",
            ),
         ]);
         await new GitPackageSource(git)
            .fetch("https://github.com/owner/repo", target())
            .catch(() => undefined);
         const [message, meta] = (warn.mock.calls as unknown[][]).find(
            ([text]) =>
               String(text).startsWith("Failed to download the package"),
         ) as [string, Record<string, unknown>];
         expect(message).toContain("https://github.com/owner/repo");
         expect(meta.failure).toBe("refused");
         expect(meta.status).toBeUndefined();
      } finally {
         warn.mockRestore();
      }
   });

   it("leaves a clone failure it cannot place as git raised it, a 500", async () => {
      const { git } = fakeGit([
         new Error("fatal: something git has not said before"),
      ]);
      const error = (await new GitPackageSource(git)
         .fetch("https://github.com/owner/repo/tree/main", target())
         .catch((e: unknown) => e)) as Error;
      expect(error).not.toBeInstanceOf(PackageFetchFailedError);
      expect(error.message).toContain("something git has not said before");
   });

   it("keeps a `#` in a ref: the branch name is the whole segment", async () => {
      const calls: Record<string, unknown>[] = [];
      const git = (() => ({
         env() {
            return this;
         },
         clone(
            _url: string,
            dir: string,
            options: Record<string, unknown>,
            callback: (err: Error | null) => void,
         ) {
            calls.push(options);
            fs.mkdirSync(path.join(dir, "pkg"));
            callback(null);
         },
      })) as unknown as typeof simpleGit;
      await new GitPackageSource(git).fetch(
         "https://github.com/owner/repo/tree/fix#1/pkg",
         target(),
      );
      expect(calls).toHaveLength(1);
      expect(calls[0]["--branch"]).toBe("fix#1");
   });

   it("never hands git a location with userinfo", async () => {
      const urls: string[] = [];
      const git = (() => ({
         env() {
            return this;
         },
         clone(
            url: string,
            _dir: string,
            _options: unknown,
            callback: (err: Error | null) => void,
         ) {
            urls.push(url);
            callback(null);
         },
      })) as unknown as typeof simpleGit;
      await new GitPackageSource(git).fetch(
         "https://x-access-token:s3cr3t@github.com/owner/repo",
         target(),
      );
      expect(urls).toEqual(["https://github.com/owner/repo"]);
   });
});

describe("assertNoGitHubQuery", () => {
   it("refuses a GitHub location with a query, naming it without the query or userinfo and the /tree/<ref> form", () => {
      for (const location of [
         "https://github.com/owner/repo?ref=v1.2",
         "https://github.com/owner/repo/tree/main/pkg?x=1",
         "https://x-access-token:s3cr3t@github.com/owner/repo?ref=v1.2",
         "git@github.com:owner/repo?ref=v1.2",
      ]) {
         let message = "";
         try {
            assertNoGitHubQuery(location);
         } catch (error) {
            message = (error as Error).message;
         }
         expect(message).toContain("takes no query");
         expect(message).toContain("tree/<ref>");
         expect(message).not.toContain("ref=v1.2");
         expect(message).not.toContain("s3cr3t");
      }
   });

   it("refuses a GitHub location with a query however its scheme and host are cased", () => {
      for (const location of [
         "HTTPS://GitHub.com/owner/repo?ref=v1.2",
         "https://GITHUB.COM/owner/repo/tree/main?x=1",
         "https://www.github.com/owner/repo?ref=v1.2",
         "git@GitHub.com:owner/repo?ref=v1.2",
      ]) {
         expect(() => assertNoGitHubQuery(location), location).toThrow(
            "A GitHub package location takes no query",
         );
      }
   });

   it("names a location with a `#` in its ref whole, cutting only at the query", () => {
      expect(() =>
         assertNoGitHubQuery("https://u:p@github.com/o/r/tree/fix#1/pkg?x=1"),
      ).toThrow('"https://github.com/o/r/tree/fix#1/pkg"');
   });

   it("lets a `#`, a plain location and a non-GitHub location with a query through", () => {
      for (const location of [
         "https://github.com/owner/repo/tree/fix#1/pkg",
         "https://github.com/owner/repo",
         "git@github.com:owner/repo",
         "https://signed.example.test/sales.zip?sig=abc",
      ]) {
         expect(() => assertNoGitHubQuery(location)).not.toThrow();
      }
   });
});

describe("GitPackageSource cancellation", () => {
   it("kills the clone's git process when the load is cancelled, and fails with why", async () => {
      // simple-git kills the child and fails the clone when its `abort`
      // signal fires; this stand-in does the same.
      let given: AbortSignal | undefined;
      let cloning!: () => void;
      const cloneStarted = new Promise<void>((r) => (cloning = r));
      const factory = (options: { abort?: AbortSignal }) => ({
         env() {
            return this;
         },
         clone(
            _url: string,
            _dir: string,
            _options: unknown,
            callback: (err: Error | null) => void,
         ) {
            given = options.abort;
            options.abort?.addEventListener("abort", () =>
               callback(new Error("GitPluginError: Abort signal received")),
            );
            cloning();
         },
      });
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "git-source-"));
      const controller = new AbortController();
      const why = new Error("the load's deadline passed");
      try {
         const fetching = new GitPackageSource(
            factory as unknown as typeof simpleGit,
         ).fetch("https://github.com/owner/repo", path.join(dir, "pkg"), {
            signal: controller.signal,
         });
         // The clone is running, however long the directory setup took.
         await cloneStarted;
         expect(given).toBe(controller.signal);
         controller.abort(why);
         await expect(fetching).rejects.toBe(why);
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });
});
