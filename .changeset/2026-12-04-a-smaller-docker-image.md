---
"@malloy-publisher/server": minor
---

A smaller Docker image

**The image's `/publisher/node_modules` now holds only the packages the bundled server loads at run time.** It is 362M instead of 1.7G by `du`. The image is 1.59 GB instead of 3.22 GB unpacked, and about 360 MB instead of 550 MB compressed. If you build on this image, check what your layer relies on:

- The Console's and the SDK's dependencies, and the packages the server bundles into `server.mjs`, are no longer installed. A script or extension that `require`s any of them must install it itself.
- `/publisher/packages/app` and `/publisher/packages/sdk` are gone, `dist` included. The Console's files are at `/publisher/packages/server/dist/app/`, where they always were.
- The workspace links `node_modules/@malloy-publisher/{app,sdk,server}` are gone, so nothing in the image resolves `@malloy-publisher/*` by package name. Read `/publisher/packages/server/...` by path.
- The root `package.json`, `bun.lock` and `patches/` are gone, so the image carries no lockfile. Nothing reads them at run time.
- `/publisher/packages/server/dist/bundled-packages.cdx.json` is new: a CycloneDX SBOM of the packages bundled into `server.mjs`, plus the Console's dependency closure (a superset of what the Console ships), for image scanners. It ships in the image only, not the npm package. A path-scoped ignore does not match those packages; scope it by purl.
