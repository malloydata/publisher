---
section: clients
breaking: yes
situation: `GET …/versions/{versionId}/contract` for a version that no host owns, whose `contractLocation` names a file that lacks something the version reads, once that file can no longer be read
before: 200 with an older capture of the server's own, `origin: captured`, if it had one
after: 404 with no `reason`. A load of the version was refused in both releases
action: put the file back, or name a complete contract with a reload (`contractLocation`), or publish the package as a new version, whose contract the server captures
---
