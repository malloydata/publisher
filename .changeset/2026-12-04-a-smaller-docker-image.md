---
"@malloy-publisher/server": minor
---

A smaller Docker image

**[breaking] The image's `/publisher/node_modules` now holds only the packages the bundled server loads at run time.** It is 362M instead of 1.7G by `du`, and the image is 1.59 GB instead of 3.22 GB. If you build on this image, check what your layer relies on:

- The Console's and SDK's dependencies, the packages the server bundles into `server.mjs`, `packages/app/dist` and `packages/sdk/dist` are no longer in the image. A script or extension that `require`s any of them must install it itself.
- The Console's files are at `/publisher/packages/server/dist/app/`, where they always were.
- The workspace links `node_modules/@malloy-publisher/{app,sdk,server}` are gone, so nothing in the image resolves `@malloy-publisher/*` by package name. Read `/publisher/packages/server/...` by path.
- `dist/bundled-packages.cdx.json` lists what the server and the Console bundle, as a CycloneDX SBOM, and image scanners read it. It ships in the npm package too, so a scan of a project's `node_modules` lists those packages as well, at the versions Publisher was built with. A path-scoped ignore does not match them; scope it by purl.
