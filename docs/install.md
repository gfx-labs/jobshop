# Installing without Nix

Runs Jobshop as system services on a systemd Linux host from the release
binary. Checked on Debian 13; Ubuntu works the same way. With Nix, use
the [NixOS](nixos.md) or [Home Manager](home-manager.md) module instead,
which writes the same units.

The commands run as root unless they use `sudo -u jobshop`.

## Packages

```sh
apt-get install git openssh-client bubblewrap gawk procps jq curl ca-certificates
```

Git, a shell and coreutils are what the controller runs. Bubblewrap is
the session sandbox ([isolation.md](isolation.md)). Install `gh` from
GitHub's apt repository if packs use GitHub. Per-pool users and pasta
networking need more (passt, nftables, uidmap and a subuid range); this
guide does not set them up.

Install the agents your pools run (jcode, Claude Code's ACP adapter,
`copilot --acp`, ...) somewhere on the default PATH, such as
`/usr/local/bin`.

## Binary

Unpack each version into its own directory and point a symlink at it
(use `linux_arm64` on ARM):

```sh
v=0.12.5
cd /tmp
curl -fsSLO https://github.com/gfx-labs/jobshop/releases/download/v$v/jobshop_${v}_linux_amd64.tar.gz
curl -fsSLO https://github.com/gfx-labs/jobshop/releases/download/v$v/checksums.txt
sha256sum --check --ignore-missing checksums.txt
mkdir -p /opt/jobshop/$v
tar -xzf jobshop_${v}_linux_amd64.tar.gz -C /opt/jobshop/$v --strip-components=1
ln -sfn /opt/jobshop/$v/jobshop /usr/local/bin/jobshop
jobshop version
```

Session hosts run the controller's resolved binary
(`/opt/jobshop/<version>/jobshop`) and keep running across controller
restarts, so an old version directory has to stay until its hosts move
to the new one (see [Upgrading](#upgrading)). Replacing the file in
place breaks new sessions until the controller restarts.

## User and root

The root directory is the jobshop user's home, as with the modules:

```sh
useradd --system --home-dir /var/lib/jobshop --create-home --shell /bin/bash jobshop
sudo -u jobshop jobshop init /var/lib/jobshop
```

`jobshop init` writes `jobshop.yaml` and an empty `pack.cue`. A pool
needs an agent and, to sandbox it, a profile. On Debian 12+ and current
Ubuntu, `/bin`, `/lib`, `/lib64` and `/sbin` are symlinks into `/usr`,
and the sandbox needs them too: without them the session's `host.log`
shows `bwrap: execvp <agent>: No such file or directory`.

```cue
package jobshop

default_project: "js"
projects: js: {}
agents: jcode: {command: "jcode", args: ["acp"]}
sandbox_profiles: host: {
	backend: "bubblewrap"
	ro: ["/usr", "/bin", "/lib", "/lib64", "/sbin", "/etc"]
	env_keep: ["HOME", "USER", "LOGNAME", "LANG", "TZ", "TERM", "GIT_*"]
	// Tool caches and agent state the sessions write, for example:
	// rw: ["~/.cache/go-build", "~/.jcode"]
}
pools: dev: {
	agent: "jcode"
	repo: "/var/lib/jobshop/repos/widget"
	max_sessions: 2
	sandbox: profiles: ["host"]
}
```

Clone the pool's repository as the jobshop user
(`sudo -u jobshop git clone <url> /var/lib/jobshop/repos/widget`); each
session gets a worktree of it. Check the config with
`sudo -u jobshop jobshop config check --root /var/lib/jobshop`.

## Controller

`/etc/systemd/system/jobshop.service`:

```ini
[Unit]
Description=Jobshop controller
Wants=network-online.target
After=network-online.target

[Service]
User=jobshop
Group=jobshop
WorkingDirectory=/var/lib/jobshop
Environment=JOBSHOP_ROOT=/var/lib/jobshop
Environment=HOME=/var/lib/jobshop
ExecStart=/usr/local/bin/jobshop serve
ExecReload=/bin/kill -HUP $MAINPID
# Session hosts outlive restarts and are re-adopted; jobshop-shutdown.service stops them.
KillMode=process
Restart=on-failure
RestartSec=2

[Install]
WantedBy=multi-user.target
```

`/etc/systemd/system/jobshop-shutdown.service` ends every session at
system shutdown, and only then:

```ini
[Unit]
Description=Stop all Jobshop sessions at system shutdown
After=jobshop.service

[Service]
Type=oneshot
RemainAfterExit=yes
User=jobshop
Group=jobshop
Environment=JOBSHOP_ROOT=/var/lib/jobshop
ExecStart=/bin/true
ExecStop=/bin/sh -c 'case "$(systemctl is-system-running)" in running|degraded) exit 0;; esac; exec /usr/local/bin/jobshop shutdown'
TimeoutStopSec=120

[Install]
WantedBy=multi-user.target
```

```sh
systemctl daemon-reload
systemctl enable --now jobshop.service jobshop-shutdown.service
```

After editing `jobshop.yaml` or `pack.cue`, run
`sudo -u jobshop jobshop reload --root /var/lib/jobshop`; it keeps the
running config if the new one fails its check.

## GitHub credentials

With a GitHub identity in `jobshop.yaml` ([running.md](running.md#running-as-your-own-user)),
git fetches and pushes take tokens from Jobshop. The modules set this
through git's environment; add it as a drop-in,
`/etc/systemd/system/jobshop.service.d/git.conf`:

```ini
[Service]
Environment=GIT_CONFIG_COUNT=3
Environment="GIT_CONFIG_KEY_0=credential.https://github.com.helper" "GIT_CONFIG_VALUE_0=!jobshop identity git-credential"
Environment=GIT_CONFIG_KEY_1=url.https://github.com/.insteadOf GIT_CONFIG_VALUE_1=git@github.com:
Environment=GIT_CONFIG_KEY_2=credential.https://github.com.useHttpPath GIT_CONFIG_VALUE_2=true
Environment="PATH=/usr/local/lib/jobshop/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin"
```

The `PATH` entry puts a `gh` wrapper first, so `gh` gets the identity
token and the guard hooks. Sessions inherit this `PATH`, and the wrapper
is under `/usr` so the sandbox mounts it:

```sh
install -d /usr/local/lib/jobshop/bin
cat > /usr/local/lib/jobshop/bin/gh <<'EOF'
#!/bin/sh
JOBSHOP_GH=/usr/bin/gh exec /usr/local/bin/jobshop gh "$@"
EOF
chmod 755 /usr/local/lib/jobshop/bin/gh
systemctl daemon-reload && systemctl restart jobshop.service
```

Keep `GIT_*` in the sandbox profile's `env_keep`, as above.

## Desk

Desk's UI is a separate static build from
[jobshop-ui-p9](https://github.com/gfx-labs/jobshop-ui-p9). Build the
revision the release pins, with Node 22.12 or newer (Debian 13 ships 20;
use the nodejs.org binaries, or build on another machine and copy
`ui/dist`):

```sh
v=0.12.5
rev=$(curl -fsSL https://raw.githubusercontent.com/gfx-labs/jobshop/v$v/flake.lock | jq -r .nodes.p9.locked.rev)
git clone https://github.com/gfx-labs/jobshop-ui-p9 && git -C jobshop-ui-p9 checkout "$rev"
npm --prefix jobshop-ui-p9/ui ci
npm --prefix jobshop-ui-p9/ui run build
rm -rf /opt/jobshop/desk-ui && cp -r jobshop-ui-p9/ui/dist /opt/jobshop/desk-ui
```

`/etc/systemd/system/jobshop-desk.service`:

```ini
[Unit]
Description=Jobshop Desk
After=jobshop.service

[Service]
User=jobshop
Group=jobshop
WorkingDirectory=/var/lib/jobshop
Environment=JOBSHOP_ROOT=/var/lib/jobshop
ExecStart=/usr/local/bin/jobshop desk --listen 127.0.0.1:7480 --ui-dir /opt/jobshop/desk-ui
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
```

Desk has no login of its own. To reach it from other machines, put an
authenticating reverse proxy in front and add `--user-header <header>`
and `--trusted-proxy <proxy address>`, so writes record the user. Give
users roles with `desk.access` ([running.md](running.md#desk-users-and-requesters)).

## Webhooks

For GitHub or Linear webhooks ([ingest.md](ingest.md)), add two units in
the same form as Desk: `ExecStart=/usr/local/bin/jobshop ingest serve`
(the receiver; `After=network-online.target`) and
`ExecStart=/usr/local/bin/jobshop ingest work --worker %H` (admission;
`After=jobshop.service`), both with `Restart=always`.

## Upgrading

```sh
v=0.12.6   # the new version: download and unpack as in Binary, then
ln -sfn /opt/jobshop/$v/jobshop /usr/local/bin/jobshop
systemctl restart jobshop.service jobshop-desk.service
```

Rebuild the Desk UI at the new tag's pinned revision. The restarted
controller re-adopts running sessions; each host moves to the new
binary once its current turn leaves it idle. Remove an old version
directory once nothing runs it; this prints nothing then:

```sh
ls -l /proc/[0-9]*/exe 2>/dev/null | grep /opt/jobshop/0.12.5/
```

## Check

```sh
sudo -u jobshop jobshop ticket create "hello" --pool dev --root /var/lib/jobshop
sudo -u jobshop jobshop session list --root /var/lib/jobshop
```

A session should start within a minute. `jobshop session sandbox <id>`
prints its mounts, and `/var/lib/jobshop/sessions/<id>/host.log` shows
why an agent failed to start.
