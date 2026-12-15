# Evaluation checks for the NixOS module (no VM): `nix flake check` builds
# this, so a failed expectation fails evaluation.
{
  self,
  nixpkgs,
  pkgs,
  home-manager,
}:
let
  lib = nixpkgs.lib;
  # The home-manager module (JOB-22) for the same jobshop settings.
  evalHM =
    jobshop:
    home-manager.lib.homeManagerConfiguration {
      inherit pkgs;
      modules = [
        self.homeManagerModules.jobshop
        {
          home.username = "jobcity";
          home.homeDirectory = "/home/jobcity";
          home.stateVersion = "26.05";
          services.jobshop = {
            enable = true;
            package = pkgs.hello;
          }
          // jobshop;
        }
      ];
    };
  eval =
    jobshop:
    nixpkgs.lib.nixosSystem {
      inherit (pkgs.stdenv.hostPlatform) system;
      modules = [
        self.nixosModules.jobshop
        {
          system.stateVersion = "26.05";
          boot.loader.grub.enable = false;
          fileSystems."/" = {
            device = "none";
            fsType = "tmpfs";
          };
          services.jobshop = {
            enable = true;
            package = pkgs.hello;
          }
          // jobshop;
        }
      ];
    };
  failed = c: map (a: a.message) (lib.filter (a: !a.assertion) c.config.assertions);
  # The generated jobshop.yaml, from its tmpfiles link rule.
  yamlConfig =
    c:
    let
      link = lib.findFirst (r: lib.hasInfix "/jobshop.yaml " r) "" c.config.systemd.tmpfiles.rules;
    in
    lib.last (lib.splitString " " link);

  two = eval {
    workspaces.jobshop = {
      url = "https://github.com/gfx-labs/jobshop.git";
      followInstalled = true;
    };
    workspaces.other = {
      url = "git@github.com:elee1766/other.git";
    };
    settings.pack = "/var/lib/jobshop/workspaces/jobshop/pack.cue";
  };
  # A host that still sets the removed workspace flag (JOB-74).
  oldDeploy = eval {
    workspaces.a = {
      url = "https://github.com/x/a.git";
      selfDeploy = true;
    };
  };
  ident = eval {
    gitIdentity.jobshopIdentities = true;
    identities.elee-agent = {
      kind = "github-app";
      app_id = 1;
      private_key_file = "/run/secrets/k.pem";
      installations.elee1766 = 2;
      repos = [ "elee1766/*" ];
    };
  };
  # The old option, as gasserver sets it.
  legacy = eval {
    workspace = {
      url = "https://github.com/gfx-labs/jobshop.git";
      followInstalled = true;
    };
  };

  # sandbox.enable only puts bubblewrap on PATH: no sandbox config.
  sandboxOn = eval { sandbox.enable = true; };
  # The removed sandbox defaults options fail evaluation with a message.
  sandboxRW = eval {
    sandbox.enable = true;
    sandbox.rw = [ "~/go" ];
  };
  vlLocal = eval { journal.victorialogs.enable = true; };
  vlExternal = eval { journal.victorialogs.url = "http://logs.internal:9428"; };
  # limits.cgroup (JOB-91): only with isolation, derived from cpuQuota.
  cgDefault = eval { isolation.enable = true; };
  cgSet = eval {
    isolation.enable = true;
    cpuQuota = "400%";
    sessionsCpu = "2.5";
    controllerCpuWeight = 5000;
  };
  cgOff = eval { };
  # telemetry.instance (JOB-106): written only when set.
  telInstance = eval { telemetry.instance = "selfdev"; };

  # User-managed jobshop.yaml (#531): the module writes only
  # jobshop.module.yaml and watches the user's file.
  userCfg = eval {
    configFile = "/etc/jobshop/jobshop.yaml";
    identities.elee-agent = {
      kind = "github-token";
      token_file = "/run/secrets/gh";
      repos = [ "elee1766/*" ];
    };
    sandbox.enable = true;
  };
  inPlace = eval { configFile = "/var/lib/jobshop/jobshop.yaml"; };
  # Config repo (#532): jobshop.yaml lives in a workspace checkout.
  repoCfg = eval {
    workspaces.cfg = {
      url = "https://example.com/me/jobshop-config.git";
      config = "jobshop.yaml";
    };
  };
  repoSync = pkgs.writeText "config-repo-sync" (
    lib.replaceStrings
      [
        "${pkgs.systemd}/bin/systemctl"
        "${lib.getExe pkgs.hello} reload"
        "${lib.getExe pkgs.hello} \"$@\""
        "${lib.getExe pkgs.hello}"
        "/var/lib/jobshop"
      ]
      [
        "$T/bin/systemctl"
        "$T/bin/reload"
        "$T/bin/report \"$@\""
        "${lib.getExe self.packages.${pkgs.stdenv.hostPlatform.system}.jobshop}"
        "$T/root"
      ]
      repoCfg.config.systemd.services.jobshop-workspace-cfg-sync.script
  );
  configRepoTest = ''
    export T=$PWD/r HOME=$PWD/r GIT_AUTHOR_NAME=t GIT_AUTHOR_EMAIL=t@t GIT_COMMITTER_NAME=t GIT_COMMITTER_EMAIL=t@t
    export PATH=${pkgs.git}/bin:$PATH
    mkdir -p $T/bin $T/root/workspaces
    printf '#!${pkgs.runtimeShell}\nexit 0\n' > $T/bin/systemctl
    printf '#!${pkgs.runtimeShell}\necho reload >> $T/log\n' > $T/bin/reload
    # The sync's ticket reports (#577), logged as "ticket <args>".
    printf '#!${pkgs.runtimeShell}\necho "ticket $*" >> $T/tickets\n' > $T/bin/report
    chmod +x $T/bin/*
    rfail() { echo "config repo test: $*"; cat $T/log $T/out $T/tickets 2>/dev/null; exit 1; }
    cp ${linkTarget repoCfg "jobshop.module.yaml"} $T/root/jobshop.module.yaml
    ! grep -q 'config_repo_file' $T/root/jobshop.module.yaml || rfail "removed attention key in module file"
    git init -q --bare -b main $T/origin.git
    git clone -q $T/origin.git $T/work 2>/dev/null
    cd $T/work
    printf 'include: [jobshop.module.yaml]\npack: pack.cue\n' > jobshop.yaml
    pool() { printf 'projects: js: {}\nagents: a: command: "x"\npools: dev: {agent: "a", dir: "/w", prompt: "hi", max_sessions: %s}\n' "$1" > pack.cue; }
    push() { git add -A && git commit -qm "$1" && git push -q origin HEAD:main; }
    pool 1; push one
    git clone -q $T/origin.git $T/root/workspaces/cfg
    ln -s $T/root/workspaces/cfg/jobshop.yaml $T/root/jobshop.yaml
    cd $T
    run() { : > $T/log; rc=0; (cd $T && ${pkgs.bash}/bin/bash ${repoSync}) > $T/out 2>&1 || rc=$?; }
    cur() { git -C $T/root/workspaces/cfg rev-parse HEAD; }

    # A push that changes a pool: checked, then reloaded.
    (cd $T/work && pool 2 && push two)
    run
    [ $rc = 0 ] || rfail "good push exit $rc"
    grep -q reload $T/log || rfail "good push not reloaded"
    good=$(cur)
    [ "$(cat $T/root/config-repo.last-good)" = "$good" ] || rfail "last-good not recorded"
    grep -q 'max_sessions: 2' $T/root/workspaces/cfg/pack.cue || rfail "checkout not moved"

    # A broken pack: reset to last good, attention file, no reload.
    (cd $T/work && printf 'pools: [\n' > pack.cue && push broken)
    run
    [ $rc = 1 ] || rfail "broken push exit $rc"
    ! grep -q reload $T/log || rfail "broken push reloaded"
    [ "$(cur)" = "$good" ] || rfail "not reset to last good"
    [ -s $T/root/config-repo.failed ] || rfail "no attention file"
    grep -q pack.cue $T/root/config-repo.failed || rfail "attention file lacks the error"
    grep -q 'ticket upsert --key config-repo:cfg -l needs-human' $T/tickets || rfail "check failure not filed"
    grep -q 'pack.cue' $T/tickets || rfail "filed ticket lacks the error"
    : > $T/tickets
    # The same bad commit is not retried every tick.
    run
    [ $rc = 0 ] || rfail "repeat run exit $rc"
    [ "$(cur)" = "$good" ] || rfail "repeat run moved the checkout"
    [ ! -s $T/tickets ] || rfail "repeat run filed again"

    # The next good push recovers.
    (cd $T/work && pool 3 && push fixed)
    run
    [ $rc = 0 ] || rfail "fix push exit $rc"
    grep -q reload $T/log || rfail "fix not reloaded"
    [ ! -e $T/root/config-repo.failed ] || rfail "attention file not cleared"
    [ "$(cat $T/root/config-repo.last-good)" = "$(cur)" ] || rfail "last-good not advanced"
    grep -q 'ticket upsert --key config-repo:cfg --close' $T/tickets || rfail "report not closed"

    # A checkout moved outside the unit (an operator's git pull) is still
    # checked and reloaded (JOB-90).
    (cd $T/work && pool 5 && push pulled)
    git -C $T/root/workspaces/cfg pull -q --ff-only
    run
    [ $rc = 0 ] || rfail "pulled checkout exit $rc"
    grep -q reload $T/log || rfail "pulled checkout not reloaded"
    [ "$(cat $T/root/config-repo.last-good)" = "$(cur)" ] || rfail "last-good not advanced after pull"
    # And not again on the next tick.
    run
    [ $rc = 0 ] || rfail "idle run exit $rc"
    ! grep -q reload $T/log || rfail "idle run reloaded"

    # A local edit that blocks the fast-forward raises attention.
    echo edit >> $T/root/workspaces/cfg/pack.cue
    git -C $T/root/workspaces/cfg commit -qam local
    (cd $T/work && pool 4 && push four)
    run
    [ $rc = 1 ] || rfail "diverged exit $rc"
    grep -q 'not fast-forwardable' $T/root/config-repo.failed || rfail "diverged checkout not in attention"
    grep -q 'ticket upsert --key config-repo:cfg -l needs-human' $T/tickets && grep -q 'checkout not fast-forwardable' $T/tickets || rfail "diverged checkout not filed"
    cd ..
  '';
  rules = c: c.config.systemd.tmpfiles.rules;
  linkTarget =
    c: name:
    lib.last (lib.splitString " " (lib.findFirst (r: lib.hasInfix "/${name} " r) "" (rules c)));
  # The check-and-reload script with the real jobshop binary and stubs
  # for runuser and systemctl; the root is moved to $T.
  reloadScript = pkgs.writeText "jobshop-config" (
    lib.replaceStrings
      [
        "${pkgs.util-linux}/bin/runuser"
        "${pkgs.systemd}/bin/systemctl"
        "${lib.getExe pkgs.hello}"
        "/var/lib/jobshop/jobshop.yaml"
      ]
      [
        "$T/bin/runuser"
        "$T/bin/systemctl"
        "${lib.getExe self.packages.${pkgs.stdenv.hostPlatform.system}.jobshop}"
        "$T/root/jobshop.yaml"
      ]
      userCfg.config.systemd.services.jobshop-config.script
  );
  userConfigTest = ''
    export T=$PWD/u
    mkdir -p $T/bin $T/root
    printf '#!${pkgs.runtimeShell}\nshift 3; exec "$@"\n' > $T/bin/runuser
    printf '#!${pkgs.runtimeShell}\necho "systemctl $*" >> $T/log\n' > $T/bin/systemctl
    chmod +x $T/bin/*
    cp ${linkTarget userCfg "jobshop.module.yaml"} $T/root/jobshop.module.yaml
    ufail() { echo "user config test: $*"; cat $T/log $T/out 2>/dev/null; exit 1; }
    grep -q 'token_file: /run/secrets/gh' $T/root/jobshop.module.yaml || ufail "identity not in module file"
    ! grep -q 'sandbox' $T/root/jobshop.module.yaml || ufail "module wrote sandbox config"
    printf 'include: [jobshop.module.yaml]\npack: pack.cue\n' > $T/root/jobshop.yaml
    printf 'projects: js: identities: ["elee-agent"]\n' > $T/root/pack.cue
    cp $T/root/jobshop.yaml $T/want
    : > $T/log
    ${pkgs.bash}/bin/bash ${reloadScript} > $T/out 2>&1 || ufail "good edit failed the check"
    grep -q 'systemctl try-reload-or-restart jobshop.service' $T/log || ufail "good edit not reloaded"
    cmp -s $T/root/jobshop.yaml $T/want || ufail "user file changed"
    # js names an identity only the module file defines: without the
    # include the check fails and nothing reloads.
    printf 'pack: pack.cue\n' > $T/root/jobshop.yaml
    : > $T/log
    ! ${pkgs.bash}/bin/bash ${reloadScript} > $T/out 2>&1 || ufail "broken edit passed the check"
    ! grep -q reload $T/log || ufail "broken edit reloaded"
    grep -q 'keeping the running config' $T/out || ufail "no log line for the broken edit"
  '';

  # jobshop-shutdown's ExecStop with stubs: `jobshop shutdown` runs only
  # when the manager is going down, not on a switch or manual stop (JOB-96).
  shutdownStop = sharedHM.config.systemd.user.services.jobshop-shutdown.Service.ExecStop;
  shutdownStopTest = ''
    export S=$PWD/s
    mkdir -p $S/bin
    printf '#!${pkgs.runtimeShell}\necho "$*" >> $S/log\n' > $S/bin/jobshop
    printf '#!${pkgs.runtimeShell}\necho "$STATE"\n' > $S/bin/systemctl
    chmod +x $S/bin/*
    sed -e 's|${pkgs.systemd}/bin/systemctl|$S/bin/systemctl|' \
      -e 's|${lib.getExe pkgs.hello}|$S/bin/jobshop|' ${toString shutdownStop} > $S/stop
    sfail() { echo "shutdown stop test: $*"; cat $S/log 2>/dev/null; exit 1; }
    for st in running degraded; do
      : > $S/log
      STATE=$st ${pkgs.bash}/bin/bash $S/stop > /dev/null || sfail "$st exit"
      ! grep -q shutdown $S/log || sfail "$st ran jobshop shutdown"
    done
    for st in stopping ""; do
      : > $S/log
      STATE=$st ${pkgs.bash}/bin/bash $S/stop > /dev/null || sfail "'$st' exit"
      grep -q '^shutdown$' $S/log || sfail "'$st' skipped jobshop shutdown"
    done
  '';

  units = c: lib.attrNames c.config.systemd.services;
  # Settings both modes take, with the paths pinned so the files can match.
  shared = {
    dataDir = "/srv/jobshop";
    restrictEgress = false;
    workspaces.jobshop = {
      url = "https://github.com/gfx-labs/jobshop.git";
      followInstalled = true;
    };
    identities.elee-agent = {
      kind = "github-token";
      token_file = "/home/jobcity/secrets/gh";
      repos = [ "elee1766/*" ];
    };
    sandbox.enable = true;
    journal.victorialogs.url = "http://127.0.0.1:9428";
    settings.pack = "/srv/jobshop/workspaces/jobshop/pack.cue";
  };
  sharedNixos = eval shared;
  sharedHM = evalHM shared;
  hmUnits = sharedHM.config.systemd.user.services;
  hmEnv = u: lib.concatStringsSep "\n" hmUnits.${u}.Service.Environment;
  hmDefault = evalHM { };
  hmIso = evalHM { isolation.enable = true; };
  hmFailed = c: map (a: a.message) (lib.filter (a: !a.assertion) c.config.assertions);
  hmTmp = c: c.config.systemd.user.tmpfiles.rules;
  hmYaml =
    c: lib.last (lib.splitString " " (lib.findFirst (r: lib.hasInfix "/jobshop.yaml " r) "" (hmTmp c)));
  expect = name: cond: if cond then true else throw "module-test: ${name} failed";
  checks = [
    (expect "agent shell tools on the controller PATH (#780)" (
      let
        p = map lib.getName sharedNixos.config.systemd.services.jobshop.path;
      in
      lib.all (n: lib.elem n p) [
        "gawk"
        "which"
        "procps"
        "util-linux"
      ]
      && lib.all (n: lib.hasInfix "-${n}-" (hmEnv "jobshop")) [
        "gawk"
        "which"
        "procps"
      ]
    ))
    (expect "home-manager: same yaml as NixOS" (
      hmYaml sharedHM == yamlConfig sharedNixos && hmFailed sharedHM == [ ] && failed sharedNixos == [ ]
    ))
    (expect "home-manager: user units, no root" (
      lib.all (u: hmUnits ? ${u}) [
        "jobshop"
        "jobshop-shutdown"
        "jobshop-workspace-jobshop"
        "jobshop-workspace-jobshop-sync"
      ]
      && hmUnits.jobshop.Install.WantedBy == [ "default.target" ]
      && !(hmUnits.jobshop.Service ? User)
      && hmUnits.jobshop.Service.ExecStart == [ "${lib.getExe pkgs.hello} serve" ]
      && lib.hasInfix "JOBSHOP_ROOT=/srv/jobshop" (hmEnv "jobshop")
      && sharedHM.config.systemd.user.slices ? jobshop
    ))
    # A switch that changes the slice limits must not stop the slice and
    # every unit in it (JOB-96); daemon-reload applies them.
    (expect "home-manager: jobshop.slice is kept on switch" (
      let
        s = (evalHM { memoryHigh = "10G"; }).config.systemd.user.slices.jobshop;
      in
      s.Unit.X-SwitchMethod == "keep-old" && s.Slice.MemoryHigh == "10G"
    ))
    (expect "home-manager: XDG defaults and no restrictEgress" (
      hmDefault.config.services.jobshop.dataDir == "/home/jobcity/.local/state/jobshop"
      && hmDefault.config.services.jobshop.user == "jobcity"
      && hmFailed hmDefault == [ ]
      # homeManagerConfiguration may throw on a failed assertion instead.
      && (
        let
          r = builtins.tryEval (
            lib.any (lib.hasInfix "restrictEgress") (
              hmFailed (evalHM {
                restrictEgress = true;
              })
            )
          );
        in
        !r.success || r.value
      )
    ))
    (expect "removed sandbox options fail with a message" (
      lib.any (lib.hasInfix "no longer writes sandbox defaults") (failed sandboxRW)
    ))
    (expect "legacy pack settings fail with migration instructions" (
      lib.all
        (
          value:
          lib.any (lib.hasInfix "settings.packs is removed") (
            failed (eval {
              settings.packs = value;
            })
          )
        )
        [
          [ ]
          [ { path = "/packs/old"; } ]
        ]
      &&
        lib.all
          (
            option:
            lib.all
              (
                path:
                lib.any (lib.hasInfix "${option.name} is removed") (
                  failed (
                    eval (
                      lib.setAttrByPath path {
                        ${option.name} = option.value;
                      }
                    )
                  )
                )
              )
              [
                [ "workspace" ]
                [
                  "workspaces"
                  "config"
                ]
              ]
          )
          [
            {
              name = "livePacks";
              value = [ ];
            }
            {
              name = "livePackVars";
              value = { };
            }
            {
              name = "livePackPrefix";
              value = "";
            }
          ]
    ))
    # JOB-23: the default controller PATH has only what jobshop execs.
    (expect "default PATH has no consumer tools" (
      let
        names = map (p: p.pname or p.name or "") sandboxOn.config.systemd.services.jobshop.path;
        bad = lib.filter (
          n:
          lib.any (t: lib.hasPrefix t n) [
            "go"
            "gcc"
            "mise"
            "gnumake"
            "ripgrep"
          ]
        ) names;
      in
      bad == [ ] && lib.elem "git" names && lib.elem "bubblewrap" names
    ))
    (expect "sandbox.enable writes no sandbox config" (
      let
        env = sandboxOn.config.systemd.services.jobshop.environment;
      in
      !(env ? NIX_LD) && !(env ? MISE_ALL_COMPILE)
    ))
    (expect "defaultPath true warns and adds go" (
      let
        c = eval { defaultPath = true; };
      in
      lib.any (p: (p.pname or "") == "go") c.config.systemd.services.jobshop.path
      && lib.any (lib.hasInfix "defaultPath is deprecated") c.config.warnings
    ))
    (expect "two workspaces pass assertions" (failed two == [ ]))
    (expect "two workspaces have clone units" (
      lib.all (u: lib.elem u (units two)) [
        "jobshop-workspace-jobshop"
        "jobshop-workspace-other"
        "jobshop-workspace-other-sync"
      ]
    ))
    (expect "removed workspace selfDeploy fails with a pointer" (
      lib.any (lib.hasInfix "selfDeploy is removed (JOB-74)") (failed oldDeploy)
    ))
    (expect "legacy workspace maps to workspaces.default" (
      legacy.config.services.jobshop.workspaces.default.dir == "/var/lib/jobshop/src/jobshop"
      && legacy.config.services.jobshop.workspaces.default.followInstalled
      && failed legacy == [ ]
    ))
    # CUE imports can change outside the root file, so reload on any move (#177).
    (expect "sync reloads on any checkout move" (
      let
        s = legacy.config.systemd.services.jobshop-workspace-default-sync.script;
      in
      lib.hasInfix ''if [ "$before" != "$after" ]; then'' s && !(lib.hasInfix "git diff --quiet" s)
    ))
    # A yaml-only change must reload the controller (#210): the unit's
    # X-Reload-Triggers follow the generated file, and the binary does not.
    (expect "yaml-only change reloads the controller" (
      let
        trig = c: c.config.systemd.services.jobshop.reloadTriggers;
        start = c: c.config.systemd.services.jobshop.serviceConfig.ExecStart;
        more = eval {
          settings.pack = "/srv/jobshop/next/pack.cue";
        };
        base = eval {
          settings.pack = "/srv/jobshop/current/pack.cue";
        };
      in
      map toString (trig base) == [ (yamlConfig base) ]
      && map toString (trig base) != map toString (trig more)
      && start base == start more
    ))
    # The sync never moves the checkout past the installed binary, even
    # with the controller down: the commit comes from the package, not
    # /proc/<MainPID>, and an unknown commit stops the sync (#227).
    (expect "sync follows the installed binary" (
      let
        s = builtins.unsafeDiscardStringContext legacy.config.systemd.services.jobshop-workspace-default-sync.script;
      in
      lib.hasInfix "installed=$(${builtins.unsafeDiscardStringContext (lib.getExe legacy.config.services.jobshop.package)} version" s
      && lib.hasInfix "target=$installed" s
      && lib.hasInfix "not moving it" s
      && !(lib.hasInfix "MainPID" s)
    ))
    # #216: identities go to the yaml, git and gh get tokens from jobshop.
    (expect "jobshopIdentities wires git and gh" (
      let
        env = ident.config.systemd.services.jobshop.environment;
        vals = lib.filter (v: v != null) (lib.genList (i: env."GIT_CONFIG_VALUE_${toString i}" or null) 4);
      in
      failed ident == [ ]
      && lib.any (lib.hasSuffix "identity git-credential") vals
      && lib.elem "true" vals
      && (lib.head ident.config.systemd.services.jobshop.path).name == "gh"
    ))
    (expect "jobshopIdentities and credentialHelper conflict" (
      lib.any (lib.hasInfix "not both") (
        failed (eval {
          gitIdentity.jobshopIdentities = true;
          gitIdentity.credentialHelper = "x";
        })
      )
    ))
    (expect "desk passes the proxy user flags" (
      let
        d = eval {
          desk = {
            enable = true;
            userHeader = "Tailscale-User-Login";
            trustedProxies = [ "127.0.0.1" ];
          };
        };
        exec = d.config.systemd.services.jobshop-desk.serviceConfig.ExecStart;
      in
      failed d == [ ]
      && lib.hasInfix "--user-header Tailscale-User-Login --trusted-proxy 127.0.0.1" exec
      && !lib.hasInfix "--allow-remote" exec
    ))
    (expect "desk userHeader needs trustedProxies" (
      lib.any (lib.hasInfix "trustedProxies") (
        failed (eval {
          desk = {
            enable = true;
            userHeader = "X-Forwarded-User";
          };
        })
      )
    ))
    # #516: Desk under a path prefix behind a proxy.
    (expect "desk.basePath and trustedProxies reach jobshop desk" (
      let
        s =
          (eval {
            desk = {
              enable = true;
              basePath = "/desk/";
              trustedProxies = [ "127.0.0.1" ];
            };
          }).config.systemd.services.jobshop-desk.serviceConfig.ExecStart;
      in
      lib.hasInfix "desk --listen 127.0.0.1:7480 --base-path /desk/ --trusted-proxy 127.0.0.1" s
    ))
    (expect "configFile mode links the user file and writes only the module file" (
      failed userCfg == [ ]
      && linkTarget userCfg "jobshop.yaml" == "/etc/jobshop/jobshop.yaml"
      && lib.hasSuffix "jobshop.module.yaml" (linkTarget userCfg "jobshop.module.yaml")
      &&
        userCfg.config.systemd.paths.jobshop-config.pathConfig.PathChanged == [
          "/etc/jobshop/jobshop.yaml"
          "/var/lib/jobshop/jobshop.module.yaml"
        ]
    ))
    (expect "configFile = dataDir/jobshop.yaml leaves it alone" (
      failed inPlace == [ ] && !lib.any (lib.hasInfix "/var/lib/jobshop/jobshop.yaml ") (rules inPlace)
    ))
    (expect "managed mode has no module file or watcher" (
      !lib.any (lib.hasInfix "jobshop.module.yaml") (rules two)
      && !(two.config.systemd.paths ? jobshop-config)
    ))
    (expect "configFile and settings conflict" (
      lib.any (lib.hasInfix "configFile or settings") (
        failed (eval {
          configFile = "/etc/jobshop/jobshop.yaml";
          settings.projects.js = { };
        })
      )
    ))
    (expect "config repo links the checkout file and syncs on a timer" (
      failed repoCfg == [ ]
      && linkTarget repoCfg "jobshop.yaml" == "/var/lib/jobshop/workspaces/cfg/jobshop.yaml"
      && repoCfg.config.systemd.timers ? jobshop-workspace-cfg-sync
      &&
        repoCfg.config.systemd.paths.jobshop-config.pathConfig.PathChanged == [
          "/var/lib/jobshop/jobshop.module.yaml"
        ]
    ))
    (expect "config repo and configFile conflict" (
      lib.any (lib.hasInfix "at most one workspace") (
        failed (eval {
          configFile = "/etc/jobshop/jobshop.yaml";
          workspaces.cfg = {
            url = "https://example.com/c.git";
            config = "jobshop.yaml";
          };
        })
      )
    ))
    (expect "journal.victorialogs.enable runs a local VictoriaLogs" (
      vlLocal.config.services.victorialogs.enable
      && vlLocal.config.services.victorialogs.listenAddress == "127.0.0.1:9428"
      && lib.elem "-retentionPeriod=90d" vlLocal.config.services.victorialogs.extraOptions
    ))
    (expect "an external VictoriaLogs url runs none" (!vlExternal.config.services.victorialogs.enable))
    (expect "per_session ids past subIdCount fail, inside pass" (
      let
        iso = range: {
          isolation.enable = true;
          isolation.subIdCount = 100;
          settings.pools.dev.isolation.user = {
            uid = 1000;
            map_uid = 231072;
            map_gid = 231072;
            groups = [ "jobshop" ];
            per_session.range = range;
          };
        };
      in
      lib.any (lib.hasInfix "pool dev per_session") (failed (eval (iso 101)))
      && !lib.any (lib.hasInfix "per_session") (failed (eval (iso 100)))
    ))
    (expect "per_session ids set by an isolation profile are checked too" (
      let
        iso = range: {
          isolation.enable = true;
          isolation.subIdCount = 100;
          settings.isolation_profiles.mapped.user = {
            uid = 1000;
            map_uid = 231072;
            map_gid = 231072;
            groups = [ "jobshop" ];
            per_session.range = range;
          };
          settings.pools.dev.isolation.profiles = [ "mapped" ];
        };
      in
      lib.any (lib.hasInfix "pool dev per_session") (failed (eval (iso 101)))
      && !lib.any (lib.hasInfix "per_session") (failed (eval (iso 100)))
    ))
    # #1346: a user from a label rule, from a profile the rule names, from
    # defaults or from the agent is checked for the pools it applies to.
    (expect "per_session ids set by a label rule are checked too" (
      let
        user = range: {
          uid = 1000;
          map_uid = 231072;
          map_gid = 231072;
          groups = [ "jobshop" ];
          per_session.range = range;
        };
        base = {
          isolation.enable = true;
          isolation.subIdCount = 100;
          settings.pools.dev.labels = [
            "team:a"
            "kind:iso"
          ];
          settings.pools.other.labels = [ "team:b" ];
        };
        rule =
          range:
          base
          // {
            settings = base.settings // {
              defaults.isolation_by_label = [
                {
                  labels = [ "kind=iso" ];
                  user = user range;
                }
              ];
            };
          };
        viaProfile =
          range:
          base
          // {
            settings = base.settings // {
              isolation_profiles.mapped.user = user range;
              defaults.isolation_by_label = [
                {
                  labels = [ "team:a" ];
                  profiles = [ "mapped" ];
                }
              ];
            };
          };
        msgs = c: failed (eval c);
        over = msgs (rule 101);
      in
      lib.any (lib.hasInfix "pool dev per_session") over
      # The message names the range; a pool without the labels is not named.
      && lib.any (lib.hasInfix "subIdStart + subIdCount (231072 + 100)") over
      && !lib.any (lib.hasInfix "pool other") over
      && !lib.any (lib.hasInfix "per_session") (msgs (rule 100))
      && lib.any (lib.hasInfix "pool dev per_session") (msgs (viaProfile 101))
      && !lib.any (lib.hasInfix "per_session") (msgs (viaProfile 100))
    ))
    (expect "per_session ids from defaults and agents follow the merge order" (
      let
        user = range: {
          uid = 1000;
          map_uid = 231072;
          map_gid = 231072;
          groups = [ "jobshop" ];
          per_session.range = range;
        };
        base = {
          isolation.enable = true;
          isolation.subIdCount = 100;
          settings.pools.dev.agent = "a";
        };
        withSettings = s: base // { settings = base.settings // s; };
        msgs = c: failed (eval c);
      in
      # defaults.isolation applies to every pool in settings.
      lib.any (lib.hasInfix "pool dev per_session") (
        msgs (withSettings {
          defaults.isolation.user = user 101;
        })
      )
      # The agent's user overrides a too-wide default.
      && !lib.any (lib.hasInfix "per_session") (
        msgs (withSettings {
          defaults.isolation.user = user 101;
          agents.a.isolation.user = user 100;
        })
      )
      # The pool's own user overrides a too-wide label rule.
      && !lib.any (lib.hasInfix "per_session") (msgs {
        isolation.enable = true;
        isolation.subIdCount = 100;
        settings.pools.dev.labels = [ "kind:iso" ];
        settings.pools.dev.isolation.user = user 100;
        settings.defaults.isolation_by_label = [
          {
            labels = [ "kind:iso" ];
            user = user 101;
          }
        ];
      })
    ))
    # A restart with live sessions must not need a process in the unit
    # cgroup (JOB-21): systemd starts the controller in <unit>/controller.
    (expect "isolation starts the controller in the controller subgroup" (
      let
        sc = (eval { isolation.enable = true; }).config.systemd.services.jobshop.serviceConfig;
      in
      sc.Delegate == "cpu memory pids" && sc.DelegateSubgroup == "controller"
    ))
    # The systemd cgroup driver (#944), home-manager's default: no Delegate=,
    # session scopes in jobshop-sessions.slice with the sessions cap.
    (expect "home-manager isolation uses the systemd cgroup driver" (
      let
        c = (evalHM { isolation.enable = true; }).config.systemd.user;
      in
      !(c.services.jobshop.Service ? Delegate)
      && c.services.jobshop.Service.CPUWeight == 1000
      && c.slices.jobshop-sessions.Slice.CPUQuota == "500%"
      && c.slices.jobshop-sessions.Slice.CPUWeight == 100
      && c.slices.jobshop-sessions.Unit.X-SwitchMethod == "keep-old"
    ))
    (expect "home-manager cgroupfs keeps Delegate=" (
      let
        s =
          (evalHM {
            isolation.enable = true;
            isolation.cgroupDriver = "cgroupfs";
          }).config.systemd.user;
      in
      s.services.jobshop.Service.DelegateSubgroup == "controller" && !(s.slices ? jobshop-sessions)
    ))
    (expect "NixOS refuses the systemd cgroup driver" (
      lib.any (lib.hasInfix "cgroupDriver") (
        failed (eval {
          isolation.enable = true;
          isolation.cgroupDriver = "systemd";
        })
      )
    ))
  ];
in
# Assertions run at evaluation, so `nix flake check --no-build` covers them;
# the generated configuration is checked when the check builds.
assert lib.all lib.id checks;
pkgs.runCommand "jobshop-module-test" { } ''
  ${userConfigTest}
  ${shutdownStopTest}
  ${configRepoTest}
  grep -q 'pack: /var/lib/jobshop/workspaces/jobshop/pack.cue' ${yamlConfig two}
  grep -q 'private_key_file: /run/secrets/k.pem' ${yamlConfig ident}
  grep -q 'exec .* gh "\$@"' ${lib.head ident.config.systemd.services.jobshop.path}/bin/gh
  ! grep -q '^packs:' ${yamlConfig two}
  ! grep -q -e 'sandbox:' -e 'shared_tools' ${yamlConfig sandboxOn}
  grep -q 'url: http://127.0.0.1:9428' ${yamlConfig vlLocal}
  grep -q 'url: http://logs.internal:9428' ${yamlConfig vlExternal}
  grep -q 'sessions_cpu: .5.$' ${yamlConfig cgDefault}
  grep -q 'sessions_cpu: .2.5.$' ${yamlConfig cgSet}
  grep -q 'controller_cpu_weight: 5000' ${yamlConfig cgSet}
  ! grep -q 'sessions_cpu_weight' ${yamlConfig cgSet}
  ! grep -q 'sessions_cpu' ${yamlConfig cgOff}
  grep -q 'instance: selfdev' ${yamlConfig telInstance}
  ! grep -q 'instance:' ${yamlConfig cgOff}
  grep -q 'cgroup_driver: systemd' ${hmYaml hmIso}
  grep -q 'sessions_slice: jobshop-sessions.slice' ${hmYaml hmIso}
  ! grep -q 'sessions_cpu' ${hmYaml hmIso}
  ! grep -q 'cgroup_driver' ${yamlConfig cgDefault}
  touch $out
''
