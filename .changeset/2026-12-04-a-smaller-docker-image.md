---
"@malloy-publisher/server": minor
---

A smaller Docker image

**The image's `/publisher/node_modules` now holds only the packages the bundled server loads at run time.** It is 362M instead of 1.7G by `du`. The image is 1.59 GB instead of 3.22 GB unpacked (`docker image inspect`), and about 360 MB instead of 550 MB compressed (`docker save | gzip | wc -c`: 362 MB and 549 MB). If you build on this image, check what your layer relies on:

- The Console's and the SDK's dependencies, and the packages the server bundles into `server.mjs`, are no longer installed. A script or extension that `require`s any of them must install it itself.
- `/publisher/packages/app` and `/publisher/packages/sdk` are gone, `dist` included. The Console's files are at `/publisher/packages/server/dist/app/`, where they always were.
- The workspace links `node_modules/@malloy-publisher/{app,sdk,server}` are gone, so nothing in the image resolves `@malloy-publisher/*` by package name. Read `/publisher/packages/server/...` by path.
- `/publisher/packages/server/dist/bundled-packages.cdx.json` lists what the server and the Console bundle, as a CycloneDX SBOM, and image scanners read it. It ships in the npm package too, so an image scan, or `trivy rootfs` of a project that installs it, lists those packages as well, at the versions Publisher was built with (`trivy fs` skips `dist`). A path-scoped ignore does not match them; scope it by purl.
