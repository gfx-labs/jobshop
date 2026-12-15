# Service-only switch reloads the controller (#210)

On gasserver, change only a reloadable service setting, such as
`settings.reload.debounce`, that ends up in `jobshop.yaml`, and switch.
Pack variables belong in `pack.cue`, not Nix workspace options. `systemctl show jobshop -p
ExecMainPID` is unchanged (no restart), the journal has the controller's
reload line at the switch time, and `jobshop config show` has the new
value without a manual `jobshop reload`.
