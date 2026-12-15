# External Desk UI

2026-12-15. The Go release serves the Desk API without static files.
Standalone installs that need the browser must supply a trusted static build:

```sh
nix build .#desk-ui --out-link result-desk
jobshop desk --ui-dir ./result-desk
```

The Nix modules pass the pinned build to Desk when enabled. Override
`services.jobshop.desk.uiPackage` to change it or select `null` for API only.
Restart Desk after changing builds because it reads index.html at startup.
No controller restart or database migration is needed for UI updates.
