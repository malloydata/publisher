// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The few GitHub REST calls the release scripts make, with the token the
// workflow provides. Without a token every call is skipped and its caller gets
// an empty answer, so the scripts also run in a local checkout.

const API = "https://api.github.com";

function token() {
  return process.env.GH_TOKEN || process.env.GITHUB_TOKEN || "";
}

export function repo() {
  return process.env.GITHUB_REPOSITORY ?? "malloydata/publisher";
}

/** Whether a token is set; without one the scripts report what they would do. */
export function hasToken() {
  return Boolean(token());
}

/** A GitHub GraphQL call; throws on any error the API reports. */
export async function graphql(query, variables) {
  const response = await fetch(`${API}/graphql`, {
    method: "POST",
    headers: {
      authorization: `Bearer ${token()}`,
      "content-type": "application/json",
    },
    body: JSON.stringify({ query, variables }),
  });
  const result = await response.json();
  if (!response.ok || result.errors) {
    throw new Error(`graphql: ${JSON.stringify(result.errors ?? result)}`);
  }
  return result.data;
}

/** Turn on auto-merge for a PR, by its GraphQL node id. */
export async function enableAutoMerge(nodeId, mergeMethod) {
  await graphql(
    `
      mutation ($id: ID!, $method: PullRequestMergeMethod!) {
        enablePullRequestAutoMerge(
          input: { pullRequestId: $id, mergeMethod: $method }
        ) {
          clientMutationId
        }
      }
    `,
    { id: nodeId, method: mergeMethod },
  );
}

/** A REST call, with the workflow's token unless `options.token` names another. */
export async function request(method, path, body, options = {}) {
  const response = await fetch(`${API}${path}`, {
    method,
    headers: {
      authorization: `Bearer ${options.token ?? token()}`,
      accept: "application/vnd.github+json",
      "x-github-api-version": "2022-11-28",
      ...(body ? { "content-type": "application/json" } : {}),
    },
    body: body ? JSON.stringify(body) : undefined,
  });
  if (!response.ok) {
    throw new Error(
      `${method} ${path}: ${response.status} ${await response.text()}`,
    );
  }
  return response.status === 204 ? null : response.json();
}

/** Upload a file as an asset of a release, by the release's id. */
export async function uploadAsset(releaseId, name, bytes, options = {}) {
  const response = await fetch(
    `https://uploads.github.com/repos/${repo()}/releases/${releaseId}/assets?name=${encodeURIComponent(name)}`,
    {
      method: "POST",
      headers: {
        authorization: `Bearer ${options.token ?? token()}`,
        accept: "application/vnd.github+json",
        "content-type": "application/octet-stream",
      },
      body: bytes,
    },
  );
  if (!response.ok) {
    throw new Error(
      `upload ${name}: ${response.status} ${await response.text()}`,
    );
  }
  return response.json();
}

/** A release asset's bytes, by the asset's id. */
export async function downloadAsset(assetId, options = {}) {
  const response = await fetch(
    `${API}/repos/${repo()}/releases/assets/${assetId}`,
    {
      headers: {
        authorization: `Bearer ${options.token ?? token()}`,
        accept: "application/octet-stream",
      },
    },
  );
  if (!response.ok) {
    throw new Error(`download asset ${assetId}: ${response.status}`);
  }
  return Buffer.from(await response.arrayBuffer());
}

/** The GitHub login of each PR's author, by PR number. */
export async function authorsOf(prs) {
  const authors = new Map();
  if (!token()) return authors;
  for (const pr of new Set(prs)) {
    try {
      const pull = await request("GET", `/repos/${repo()}/pulls/${pr}`);
      authors.set(pr, pull.user.login);
    } catch (error) {
      console.error(`could not read the author of #${pr}: ${error.message}`);
    }
  }
  return authors;
}

/**
 * Create or replace the comment on a PR (or issue) that carries `marker`, an
 * HTML comment identifying it, so a PR has one such comment however many times
 * a job writes it.
 */
export async function upsertComment(number, marker, body) {
  if (!token()) {
    console.log(`(no token) #${number}:\n${body}`);
    return;
  }
  const text = `${marker}\n${body}`;
  const comments = await request(
    "GET",
    `/repos/${repo()}/issues/${number}/comments?per_page=100`,
  );
  const existing = comments.find((c) => c.body.startsWith(marker));
  if (existing) {
    await request("PATCH", `/repos/${repo()}/issues/comments/${existing.id}`, {
      body: text,
    });
  } else {
    await request("POST", `/repos/${repo()}/issues/${number}/comments`, {
      body: text,
    });
  }
}

/** The body of the comment on a PR that carries `marker`, or null. */
export async function readComment(number, marker) {
  if (!token()) return null;
  const comments = await request(
    "GET",
    `/repos/${repo()}/issues/${number}/comments?per_page=100`,
  );
  const existing = comments.find((c) => c.body.startsWith(marker));
  return existing ? existing.body.slice(marker.length + 1) : null;
}
