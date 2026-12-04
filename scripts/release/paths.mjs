// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Which repository paths ship, and which package a shipped path belongs to.
//
// The rule is a deny-list: every path ships except the ones listed here, which
// cannot reach a user. A path nobody thought to classify (a new top-level
// directory, the Dockerfile, the root lockfile) therefore counts as shipped, so
// a mistake costs an unneeded patch release instead of a change that ships
// unannounced. RELEASING.md, "What counts as shipped", is the prose of this
// file; keep the two in step.

/** The group every Publisher-versioned package belongs to, named by one member. */
export const PUBLISHER = "@malloy-publisher/server";
export const SKILLS = "@malloy-publisher/skills";
export const SCAFFOLDER = "@malloy-publisher/create-malloy-package";

/** The packages that share the Publisher version. */
export const PUBLISHER_GROUP = [
  "@malloy-publisher/sdk",
  "@malloy-publisher/app",
  "@malloy-publisher/server",
  "@malloy-publisher/cli",
];

/** Every package a release can version. */
export const RELEASED_PACKAGES = [...PUBLISHER_GROUP, SKILLS, SCAFFOLDER];

/**
 * The order a release publishes in: a package after what it depends on (app
 * on sdk), and the scaffolder, which pins the server, last. A publish that
 * stops partway leaves no published package naming one that is not there.
 */
export const PUBLISH_ORDER = [
  "@malloy-publisher/sdk",
  "@malloy-publisher/server",
  "@malloy-publisher/cli",
  "@malloy-publisher/app",
  SKILLS,
  SCAFFOLDER,
];

/** Each released package's directory. */
export const DIRS = {
  "@malloy-publisher/sdk": "packages/sdk",
  "@malloy-publisher/app": "packages/app",
  "@malloy-publisher/server": "packages/server",
  "@malloy-publisher/cli": "packages/cli",
  [SKILLS]: "packages/skills",
  [SCAFFOLDER]: "packages/create-malloy-package",
};

/**
 * The version lines a release moves. Each has its own tags, and a line's last
 * release is its newest tag. The Publisher line's tag is `v<version>`, the tag
 * the Docker image, the GitHub Release and the bundled examples name.
 */
export const LINES = [
  { id: "publisher", packages: PUBLISHER_GROUP, tagPrefix: "v" },
  { id: "skills", packages: [SKILLS], tagPrefix: `${SKILLS}@` },
  { id: "scaffolder", packages: [SCAFFOLDER], tagPrefix: `${SCAFFOLDER}@` },
];

/** The line a package's version moves with. */
export function lineOf(name) {
  return LINES.find((line) => line.packages.includes(name));
}

const NOT_SHIPPED = [
  // Tests, wherever they live.
  /(^|\/)[^/]+\.(spec|test)\.[^/]+$/,
  /(^|\/)tests\//,
  /^e2e\//,
  /^hammer\//,
  // CI and repository tooling.
  /^\.github\//,
  /^\.claude\//,
  /^\.changeset\//,
  // Repository docs: the docs tree, the release-notes archive, and Markdown
  // at the top level.
  /^docs\//,
  /^changelog\//,
  /^[^/]+\.md$/,
];

/** Whether a change to this path can reach a user. */
export function isShipped(path) {
  return !NOT_SHIPPED.some((pattern) => pattern.test(path));
}

/**
 * The package a shipped path is attributed to. A path in one of the Publisher
 * packages names that package; anything outside a package directory belongs to
 * the Publisher version, which the Docker image and the root files ship with.
 */
export function packageForPath(path) {
  if (path.startsWith("packages/skills/") || path.startsWith("skills/")) {
    return SKILLS;
  }
  if (path.startsWith("packages/create-malloy-package/")) {
    return SCAFFOLDER;
  }
  const match = /^packages\/(sdk|app|server|cli)\//.exec(path);
  if (match) {
    return `@malloy-publisher/${match[1]}`;
  }
  return PUBLISHER;
}

/**
 * Server sources the skills build loads by path, so a change to one ships in
 * both packages. skills-npm.yml's path filters name the same files.
 */
export const SHARED_WITH_SKILLS = [
  "packages/server/src/service/skills/skill_files.ts",
  "packages/server/src/compare_text.ts",
];

/** The packages a set of changed paths releases, with unshipped paths ignored. */
export function packagesForPaths(paths) {
  const packages = new Set();
  for (const path of paths) {
    if (isShipped(path)) {
      packages.add(packageForPath(path));
      if (SHARED_WITH_SKILLS.includes(path)) packages.add(SKILLS);
    }
  }
  return packages;
}
