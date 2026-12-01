// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The token provider behind a `publisher` connection's `tokenCommand`.
 *
 * A proxy connection's bearer token is short-lived, and a long local session
 * outlives it. Instead of a token copied into config, `tokenCommand` names a
 * command that prints a current one. The command's contract: it prints the
 * token and a newline on stdout, writes diagnostics to stderr, and exits
 * non-zero when it cannot give a valid token.
 *
 * The provider runs the command with `execFile` (no shell), caches the token
 * until a minute before its JWT `exp`, and shares one run between concurrent
 * callers. `forceRefresh` skips the cache; the caller asks for it after the
 * remote answered 401.
 */

import { execFile } from "child_process";
import path from "path";

export type TokenProvider = (opts?: {
   forceRefresh?: boolean;
}) => Promise<string>;

/** How long the command may run before it is killed. */
export const TOKEN_COMMAND_TIMEOUT_MS = 15_000;

/** A JWT is refreshed this long before its `exp`. */
export const TOKEN_EXPIRY_MARGIN_MS = 60_000;

/** How long a token that is not a JWT (so has no `exp`) is reused. */
export const OPAQUE_TOKEN_TTL_MS = 5 * 60_000;

/** Most characters of the command's stderr an error message carries. */
const STDERR_MAX_CHARS = 1_000;

/** Most bytes read from either stream; a token is far smaller. */
const OUTPUT_MAX_BYTES = 256 * 1024;

export interface CommandResult {
   stdout: string;
   stderr: string;
}

/**
 * Runs `argv` and resolves with its output when it exits 0. Rejects with a
 * {@link TokenCommandError} otherwise. Swappable in tests.
 */
export type CommandRunner = (argv: readonly string[]) => Promise<CommandResult>;

/** The token command could not produce a token. Never carries its stdout. */
export class TokenCommandError extends Error {
   constructor(message: string) {
      super(message);
      this.name = "TokenCommandError";
   }
}

/**
 * The command as an error message names it: each argument that is a path
 * shortened to its basename, so the message says which tool failed without
 * spelling out where it is installed.
 */
export function describeTokenCommand(argv: readonly string[]): string {
   return argv
      .map((arg) => (path.isAbsolute(arg) ? path.basename(arg) : arg))
      .join(" ");
}

function runCommand(argv: readonly string[]): Promise<CommandResult> {
   const [file, ...args] = argv;
   const name = describeTokenCommand(argv);
   return new Promise((resolve, reject) => {
      execFile(
         file,
         args,
         {
            timeout: TOKEN_COMMAND_TIMEOUT_MS,
            maxBuffer: OUTPUT_MAX_BYTES,
            encoding: "utf8",
            windowsHide: true,
         },
         (error, stdout, stderr) => {
            if (!error) {
               resolve({ stdout, stderr });
               return;
            }
            const detail = String(stderr ?? "")
               .trim()
               .slice(0, STDERR_MAX_CHARS);
            const failure = error as NodeJS.ErrnoException & {
               killed?: boolean;
               signal?: NodeJS.Signals | null;
            };
            let message: string;
            if (failure.killed && failure.signal) {
               message = `\`${name}\` timed out after ${TOKEN_COMMAND_TIMEOUT_MS / 1000}s`;
            } else if (typeof failure.code === "number") {
               message = `\`${name}\` exited ${failure.code}`;
            } else if (failure.code === "ERR_CHILD_PROCESS_STDIO_MAXBUFFER") {
               message = `\`${name}\` printed more than ${OUTPUT_MAX_BYTES} bytes`;
            } else if (typeof failure.code === "string") {
               // Spawn failed (ENOENT, EACCES): nothing ran.
               message = `\`${name}\` could not be run (${failure.code})`;
            } else {
               message = `\`${name}\` failed${failure.signal ? ` (${failure.signal})` : ""}`;
            }
            reject(
               new TokenCommandError(
                  `${message}${detail ? `: ${detail}` : ""}. ` +
                     `Sign in again with the tool this command runs, or fix the connection's tokenCommand, then retry.`,
               ),
            );
         },
      );
   });
}

/**
 * When `token` stops being reused: a minute before a JWT's `exp`, or
 * {@link OPAQUE_TOKEN_TTL_MS} from `now` for any other token. The JWT is
 * decoded, never verified: the remote verifies it, and only the expiry is
 * read here.
 */
export function tokenReuseDeadline(token: string, now: number): number {
   const parts = token.split(".");
   if (parts.length === 3) {
      try {
         const payload = JSON.parse(
            Buffer.from(parts[1], "base64url").toString("utf8"),
         ) as { exp?: unknown };
         if (typeof payload.exp === "number" && Number.isFinite(payload.exp)) {
            return payload.exp * 1000 - TOKEN_EXPIRY_MARGIN_MS;
         }
      } catch {
         // Not a JWT after all; treated as opaque below.
      }
   }
   return now + OPAQUE_TOKEN_TTL_MS;
}

/**
 * A provider that runs `argv` for a token, caching it and sharing one run
 * between concurrent callers. `now` and `run` are for tests.
 */
export function createTokenCommandProvider(
   argv: readonly string[],
   options: { now?: () => number; run?: CommandRunner } = {},
): TokenProvider {
   const now = options.now ?? Date.now;
   const run = options.run ?? runCommand;
   const name = describeTokenCommand(argv);
   let cached: { token: string; reuseUntil: number } | undefined;
   let inFlight: Promise<string> | undefined;

   const fetchToken = async (): Promise<string> => {
      const { stdout } = await run(argv);
      const token = stdout.trim();
      if (token === "") {
         throw new TokenCommandError(
            `\`${name}\` exited 0 but printed no token. ` +
               `It must print the token alone on stdout.`,
         );
      }
      if (/\s/.test(token)) {
         // The output is never echoed: it may hold the token.
         throw new TokenCommandError(
            `\`${name}\` printed more than a token on stdout. ` +
               `It must print the token alone, with diagnostics on stderr.`,
         );
      }
      cached = { token, reuseUntil: tokenReuseDeadline(token, now()) };
      return token;
   };

   return async (opts) => {
      if (!opts?.forceRefresh && cached && now() < cached.reuseUntil) {
         return cached.token;
      }
      // A forced refresh also joins a run already under way: that run
      // started after the cached token was handed out, so it is fresh.
      if (!inFlight) {
         if (opts?.forceRefresh) cached = undefined;
         inFlight = fetchToken().finally(() => {
            inFlight = undefined;
         });
      }
      return inFlight;
   };
}

const providers = new Map<string, TokenProvider>();

/**
 * The provider for `argv`, one per distinct command for the life of the
 * process, so the query path and the introspection path of every connection
 * that names the same command share one cached token.
 */
export function tokenProviderFor(argv: readonly string[]): TokenProvider {
   const key = JSON.stringify(argv);
   let provider = providers.get(key);
   if (!provider) {
      provider = createTokenCommandProvider(argv);
      providers.set(key, provider);
   }
   return provider;
}
