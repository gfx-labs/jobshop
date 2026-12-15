# Verify a root pack

2026-11-07. JOB-122. Updated 2026-12-15 for CUE-only loading.

Use a disposable root with its own store and explicit admin socket. Do not
inherit `JOBSHOP_SOCKET` or `JOBSHOP_SESSION` from a live session.

1. Run `jobshop init ./root-pack-check`. Confirm `jobshop.yaml` selects
   `pack: pack.cue` and `pack.cue` contains the project. A second init
   must fail without changing either file. A pre-existing `pack.cue` must
   not be overwritten or leave a newly created service file behind.
2. Put shared agents, projects, resources and work definitions in the root
   CUE package. Compose reusable instances with imports and a named `packs`
   mapping, not a YAML list. Keep storage, credentials, listeners and
   runtime security defaults in the service file. Preserve each instance's
   explicit asset `path`, vars and prefix. See the
   [minimal module](../packs.md#a-minimal-pack).
3. Run `jobshop config check --file <service-file>` and compare resolved
   projects, pools, workflows, resources and source paths with the approved
   baseline. The service selector must name a `.cue` file. A selector naming
   `pack.yaml`, a service `packs:` list, or an exported CUE `packs` list
   must fail clearly, not load legacy work definitions.
4. With `reload.watch: true` in the service file, edit a root CUE definition,
   then an imported instance's prompt. Check `jobshop config show` reflects
   each change. Add a new local CUE package and import/instance, then edit
   that instance's prompt to verify the watcher follows its assets.
5. Make the root CUE package invalid. The controller must report invalid
   config while retaining its last working configuration. Restore the file
   and confirm the alert clears. A host-only setting such as `store` in the
   root pack must be rejected.

Automated coverage: `go test ./pkg/config ./pkg/pack/... ./pkg/transport/cli`
and `go test ./pkg/orchestration/control -run '^TestConfigWatch'`. These
cover composition, namespacing, provenance, linked configs, deployment path
rewrites, startup fallback, initialization collisions and event-driven reload.
