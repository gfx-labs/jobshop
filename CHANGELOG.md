# Changelog

## [0.12.23](https://github.com/gfx-labs/jobshop/compare/v0.12.22...v0.12.23) (2026-12-31)


### Performance

* **control:** cut replan reads and idle session dir probes ([#1558](https://github.com/gfx-labs/jobshop/issues/1558)) ([#1559](https://github.com/gfx-labs/jobshop/issues/1559)) ([47c806c](https://github.com/gfx-labs/jobshop/commit/47c806cb9aea16e75cfa672d73ccc9f9e1d175b6))

## [0.12.22](https://github.com/gfx-labs/jobshop/compare/v0.12.21...v0.12.22) (2026-12-31)


### Performance

* **ticketview:** speed up trace, graph and timeline loading (JOB-240) ([#1556](https://github.com/gfx-labs/jobshop/issues/1556)) ([429a7c9](https://github.com/gfx-labs/jobshop/commit/429a7c982af052c63bbe326189b58835a5232e79))

## [0.12.21](https://github.com/gfx-labs/jobshop/compare/v0.12.20...v0.12.21) (2026-12-30)


### Bug fixes

* **session:** keep earlier reply when only whitespace follows a tool call (JOB-239) ([#1554](https://github.com/gfx-labs/jobshop/issues/1554)) ([4cd3705](https://github.com/gfx-labs/jobshop/commit/4cd3705af13615ff89d0efdc8134f044f793a0c4))

## [0.12.20](https://github.com/gfx-labs/jobshop/compare/v0.12.19...v0.12.20) (2026-12-30)


### Bug fixes

* **session:** bound git worktree add error and clean partial worktree ([#1551](https://github.com/gfx-labs/jobshop/issues/1551)) ([#1552](https://github.com/gfx-labs/jobshop/issues/1552)) ([0f666ad](https://github.com/gfx-labs/jobshop/commit/0f666ad40430f9fd54a451b6aba16f789cebb72a))

## [0.12.19](https://github.com/gfx-labs/jobshop/compare/v0.12.18...v0.12.19) (2026-12-29)


### Bug fixes

* **conversation:** close escalation chats once their ticket closes (JOB-238) ([#1549](https://github.com/gfx-labs/jobshop/issues/1549)) ([11a902c](https://github.com/gfx-labs/jobshop/commit/11a902c03c4706a88077b03a5d627e9c0ce27bf7))

## [0.12.18](https://github.com/gfx-labs/jobshop/compare/v0.12.17...v0.12.18) (2026-12-29)


### Bug fixes

* **conversation:** drop narration and recommend trailer from attention summaries (JOB-237) ([#1544](https://github.com/gfx-labs/jobshop/issues/1544)) ([09fb356](https://github.com/gfx-labs/jobshop/commit/09fb3564d12091ee5603b878bbd5c5a1842502bd))

## [0.12.17](https://github.com/gfx-labs/jobshop/compare/v0.12.16...v0.12.17) (2026-12-29)


### Features

* **store:** sample kernel wait, io and host load for slow commits ([#1542](https://github.com/gfx-labs/jobshop/issues/1542)) ([#1543](https://github.com/gfx-labs/jobshop/issues/1543)) ([ec5bb50](https://github.com/gfx-labs/jobshop/commit/ec5bb50b353bd04b875864ab2fd13be0fc165de4))

## [0.12.16](https://github.com/gfx-labs/jobshop/compare/v0.12.15...v0.12.16) (2026-12-29)


### Features

* **store:** sample a slow COMMIT's stack and log scan_sessions hold detail ([#1535](https://github.com/gfx-labs/jobshop/issues/1535)) ([#1536](https://github.com/gfx-labs/jobshop/issues/1536)) ([24090e6](https://github.com/gfx-labs/jobshop/commit/24090e6596fb64b2af52127044d4a114c81ad242))


### Bug fixes

* **control:** persist dead-host marker so the first scan after restart skips closed sessions ([#1540](https://github.com/gfx-labs/jobshop/issues/1540)) ([#1541](https://github.com/gfx-labs/jobshop/issues/1541)) ([2e08f6b](https://github.com/gfx-labs/jobshop/commit/2e08f6b6b5ceff2f6ef01e926b27c10cfe8b0fdd))

## [0.12.15](https://github.com/gfx-labs/jobshop/compare/v0.12.14...v0.12.15) (2026-12-29)


### Features

* **store:** time a WAL fsync and log commit bytes for slow commits ([#1532](https://github.com/gfx-labs/jobshop/issues/1532)) ([#1533](https://github.com/gfx-labs/jobshop/issues/1533)) ([87fdf4d](https://github.com/gfx-labs/jobshop/commit/87fdf4d6f8487247aca8a4b3c878f6ea92433208))

## [0.12.14](https://github.com/gfx-labs/jobshop/compare/v0.12.13...v0.12.14) (2026-12-28)


### Features

* **store:** name the caller of slow-tick reads made outside a step ([#1529](https://github.com/gfx-labs/jobshop/issues/1529)) ([#1530](https://github.com/gfx-labs/jobshop/issues/1530)) ([04f57bb](https://github.com/gfx-labs/jobshop/commit/04f57bb432e6b286733adce3e5cc94a2d33b02f3))

## [0.12.13](https://github.com/gfx-labs/jobshop/compare/v0.12.12...v0.12.13) (2026-12-28)


### Features

* **store:** record WAL restart and truncate of a slow commit ([#1526](https://github.com/gfx-labs/jobshop/issues/1526)) ([#1527](https://github.com/gfx-labs/jobshop/issues/1527)) ([5ec952f](https://github.com/gfx-labs/jobshop/commit/5ec952f544be4a0a790a218947fcd2e2a38b754d))

## [0.12.12](https://github.com/gfx-labs/jobshop/compare/v0.12.11...v0.12.12) (2026-12-28)


### Performance

* **control,store:** read runs and sessions once per pass, count reader queries per step ([#1523](https://github.com/gfx-labs/jobshop/issues/1523)) ([#1524](https://github.com/gfx-labs/jobshop/issues/1524)) ([a4d8569](https://github.com/gfx-labs/jobshop/commit/a4d8569df73a79aa8af6ab6b63ce27f3d76af163))

## [0.12.11](https://github.com/gfx-labs/jobshop/compare/v0.12.10...v0.12.11) (2026-12-28)


### Performance

* **store,triggers:** defer the WAL checkpoint to commits, share trigger reads per tick ([#1520](https://github.com/gfx-labs/jobshop/issues/1520)) ([#1521](https://github.com/gfx-labs/jobshop/issues/1521)) ([ecbb24a](https://github.com/gfx-labs/jobshop/commit/ecbb24a72dc6480601beb7c5ff9ab901bcc2df66))

## [0.12.10](https://github.com/gfx-labs/jobshop/compare/v0.12.9...v0.12.10) (2026-12-27)


### Performance

* **store:** checkpoint the sqlite WAL off the writer connection ([#1517](https://github.com/gfx-labs/jobshop/issues/1517)) ([#1518](https://github.com/gfx-labs/jobshop/issues/1518)) ([a8affd2](https://github.com/gfx-labs/jobshop/commit/a8affd215d6c0224402ac20b0edd16fe33c6aa61))

## [0.12.9](https://github.com/gfx-labs/jobshop/compare/v0.12.8...v0.12.9) (2026-12-27)


### Performance

* **control:** bound store reads in sweep_attention_chats ([#1514](https://github.com/gfx-labs/jobshop/issues/1514)) ([#1515](https://github.com/gfx-labs/jobshop/issues/1515)) ([7e9960f](https://github.com/gfx-labs/jobshop/commit/7e9960fca954eb9b02fd8a40039b9644f8d5de48))

## [0.12.8](https://github.com/gfx-labs/jobshop/compare/v0.12.7...v0.12.8) (2026-12-23)


### Features

* **tracker:** add Azure DevOps Boards work tracker support ([#1511](https://github.com/gfx-labs/jobshop/issues/1511)) ([e389f1c](https://github.com/gfx-labs/jobshop/commit/e389f1cd0a0de1876a39791a5742c3817fc51975))

## [0.12.7](https://github.com/gfx-labs/jobshop/compare/v0.12.6...v0.12.7) (2026-12-22)


### Bug fixes

* **packs/github:** scans return no findings on a GitHub error body ([#1508](https://github.com/gfx-labs/jobshop/issues/1508)) ([#1509](https://github.com/gfx-labs/jobshop/issues/1509)) ([3021c7b](https://github.com/gfx-labs/jobshop/commit/3021c7b8937f747db8f86a5534553be45b5e5e86))

## [0.12.6](https://github.com/gfx-labs/jobshop/compare/v0.12.5...v0.12.6) (2026-12-18)


### Features

* **chat:** multi-identity mapping, rooms, message threads, and passive room notes ([#1500](https://github.com/gfx-labs/jobshop/issues/1500)) ([c1ff5f5](https://github.com/gfx-labs/jobshop/commit/c1ff5f52c89e80fa601e249a2310ec107dab859e))
* **chat:** passive worker room posts, pool-bound chats, and room prompts ([#1501](https://github.com/gfx-labs/jobshop/issues/1501)) ([881e3d5](https://github.com/gfx-labs/jobshop/commit/881e3d5ede49c17fc295001ba2c3c3f4578c0b1b))
* **chat:** restrict room and gateway configuration to admin role ([#1504](https://github.com/gfx-labs/jobshop/issues/1504)) ([e13b2f9](https://github.com/gfx-labs/jobshop/commit/e13b2f9acbd4ba22e8df5c33aa02dc41eb257aa5))
* **chat:** support multi-gateway room bindings and DB-backed gateway state ([#1503](https://github.com/gfx-labs/jobshop/issues/1503)) ([9df5dcc](https://github.com/gfx-labs/jobshop/commit/9df5dccd82bf50726f1fe52c49a188ceb46e7bbc))
* **desk:** add versioned ConnectRPC API (jobshop.desk.v1) and TS SDK ([#1502](https://github.com/gfx-labs/jobshop/issues/1502)) ([83eb7d1](https://github.com/gfx-labs/jobshop/commit/83eb7d1be84a21462f773385f0f9fa5a639bf95b))
* **desk:** limit Desk users to projects ([#1498](https://github.com/gfx-labs/jobshop/issues/1498)) ([b67b9ee](https://github.com/gfx-labs/jobshop/commit/b67b9ee70f12d9b433fecf5e6cb0d719f58a17bf))
* **desk:** user roles and run requesters ([#1496](https://github.com/gfx-labs/jobshop/issues/1496)) ([92bbd72](https://github.com/gfx-labs/jobshop/commit/92bbd72c5aab872594ee51179dabfc43d046fde7))
* **prompts:** match chat prompt rules by sender, role, and user tags ([#1499](https://github.com/gfx-labs/jobshop/issues/1499)) ([796f5d7](https://github.com/gfx-labs/jobshop/commit/796f5d78be415ad31c523843ced0d564d4ad6905))

## [0.12.5](https://github.com/gfx-labs/jobshop/compare/v0.12.4...v0.12.5) (2026-12-16)


### Bug fixes

* **store:** record WAL checkpoint in writer hold commit ([#1489](https://github.com/gfx-labs/jobshop/issues/1489)) ([#1490](https://github.com/gfx-labs/jobshop/issues/1490)) ([c7f4ce6](https://github.com/gfx-labs/jobshop/commit/c7f4ce6ad0516c1d94f7bd66e8a0e676f5ba3b24))

## [0.12.4](https://github.com/gfx-labs/jobshop/compare/v0.12.3...v0.12.4) (2026-12-15)


### Bug fixes

* **control:** wait for hook invocation before snapshot in idle-run test ([#1479](https://github.com/gfx-labs/jobshop/issues/1479)) ([#1480](https://github.com/gfx-labs/jobshop/issues/1480)) ([5d84439](https://github.com/gfx-labs/jobshop/commit/5d84439daa76624025a492f96df6ffe75a3f85c7))

## [0.12.3](https://github.com/gfx-labs/jobshop/compare/v0.12.2...v0.12.3) (2026-12-15)


### Features

* **status:** serve GET /api/status and add jobshop status ([#1461](https://github.com/gfx-labs/jobshop/issues/1461)) ([#1472](https://github.com/gfx-labs/jobshop/issues/1472)) ([c77e7de](https://github.com/gfx-labs/jobshop/commit/c77e7dee85b065a818aaa7629b02d3de59ce7a54))
* **tickprobe:** list writer waits per tick step in slow tick log ([#1468](https://github.com/gfx-labs/jobshop/issues/1468)) ([#1469](https://github.com/gfx-labs/jobshop/issues/1469)) ([4495f19](https://github.com/gfx-labs/jobshop/commit/4495f197aa1e4f00ade5f5f03e9368f606c1c553))

## [0.12.2](https://github.com/gfx-labs/jobshop/compare/v0.12.1...v0.12.2) (2026-12-15)


### Features

* **status:** add status.summary read model ([#1460](https://github.com/gfx-labs/jobshop/issues/1460)) ([#1462](https://github.com/gfx-labs/jobshop/issues/1462)) ([f6df03d](https://github.com/gfx-labs/jobshop/commit/f6df03d3d75158f64ce5e793479f5410d1948aaf))

## [0.12.1](https://github.com/gfx-labs/jobshop/compare/v0.12.0...v0.12.1) (2026-12-15)


### Bug fixes

* **control:** stop TestSessionNewRepo racing pool scale ([#1457](https://github.com/gfx-labs/jobshop/issues/1457)) ([#1458](https://github.com/gfx-labs/jobshop/issues/1458)) ([5fcb618](https://github.com/gfx-labs/jobshop/commit/5fcb618a7bae46aecdaf2703f1dffb7c3825500e))

## [0.12.0](https://github.com/gfx-labs/jobshop/compare/v0.11.0...v0.12.0) (2026-12-15)


### ⚠ BREAKING CHANGES

* use standard cron, provider auth and concurrency libraries ([#1445](https://github.com/gfx-labs/jobshop/issues/1445))

### Refactors

* use standard cron, provider auth and concurrency libraries ([#1445](https://github.com/gfx-labs/jobshop/issues/1445)) ([64506b0](https://github.com/gfx-labs/jobshop/commit/64506b0e7a7dd39e8b925dc22f9f1966ccb542aa))

## [0.11.0](https://github.com/gfx-labs/jobshop/compare/v0.10.74...v0.11.0) (2026-12-15)


### ⚠ BREAKING CHANGES

* **packs:** Convert YAML packs and service packs lists to a CUE root before upgrading. Replace Nix livePacks with a configured root. Keep jobshop.yaml for service settings. See docs/configuration/migration.md.

### Features

* **desk:** move the P9 UI out of the Go build and repository ([#1439](https://github.com/gfx-labs/jobshop/issues/1439)) ([dae3c43](https://github.com/gfx-labs/jobshop/commit/dae3c43dcd773087d896f9f207bb8c2c000369e9))


### Bug fixes

* **docs:** drop link to deleted desk-design.md ([#1443](https://github.com/gfx-labs/jobshop/issues/1443)) ([#1444](https://github.com/gfx-labs/jobshop/issues/1444)) ([47dc7a6](https://github.com/gfx-labs/jobshop/commit/47dc7a68d97ad8a4c8c806c37f53461c12cbe57a))


### Refactors

* **packs:** require CUE for work packs ([#1440](https://github.com/gfx-labs/jobshop/issues/1440)) ([2334ff8](https://github.com/gfx-labs/jobshop/commit/2334ff83a161422dc7e7258467bda31e28a63668))

## [0.10.74](https://github.com/gfx-labs/jobshop/compare/v0.10.73...v0.10.74) (2026-12-08)


### Performance

* **sqlite:** sort closed label history before hydrating tickets ([#1429](https://github.com/gfx-labs/jobshop/issues/1429)) ([bac1b9a](https://github.com/gfx-labs/jobshop/commit/bac1b9a68dd98b0d418bc46d8385372d43eb1ba8))

## [0.10.73](https://github.com/gfx-labs/jobshop/compare/v0.10.72...v0.10.73) (2026-12-08)


### Performance

* **linearsvc:** skip open-run reads for empty intake ([#1427](https://github.com/gfx-labs/jobshop/issues/1427)) ([37ea2e7](https://github.com/gfx-labs/jobshop/commit/37ea2e7f21efa7718fb74d176bafeba4c1e75869))

## [0.10.72](https://github.com/gfx-labs/jobshop/compare/v0.10.71...v0.10.72) (2026-12-08)


### Performance

* **control:** batch callback worker snapshots ([#1426](https://github.com/gfx-labs/jobshop/issues/1426)) ([4702c89](https://github.com/gfx-labs/jobshop/commit/4702c893a7f94684248cb5d09d8be7ab20670193))

## [0.10.71](https://github.com/gfx-labs/jobshop/compare/v0.10.70...v0.10.71) (2026-12-08)


### Performance

* **triggers:** defer workflow reads until scan finds candidates ([#1423](https://github.com/gfx-labs/jobshop/issues/1423)) ([3d595c8](https://github.com/gfx-labs/jobshop/commit/3d595c8a231d1ec36b46bfe65e213417d87e043e))

## [0.10.70](https://github.com/gfx-labs/jobshop/compare/v0.10.69...v0.10.70) (2026-12-08)


### Performance

* **sqlite:** look up labels on in-progress tickets ([#1422](https://github.com/gfx-labs/jobshop/issues/1422)) ([7d5128f](https://github.com/gfx-labs/jobshop/commit/7d5128faa2270e5b22699757fcab1bb0a7a52b7c))

## [0.10.69](https://github.com/gfx-labs/jobshop/compare/v0.10.68...v0.10.69) (2026-12-08)


### Performance

* **triggers:** reduce cached linear intake query costs ([#1416](https://github.com/gfx-labs/jobshop/issues/1416)) ([#1421](https://github.com/gfx-labs/jobshop/issues/1421)) ([411e454](https://github.com/gfx-labs/jobshop/commit/411e4546c4c1841b41eeb6da5b1a708c929247dc))

## [0.10.68](https://github.com/gfx-labs/jobshop/compare/v0.10.67...v0.10.68) (2026-12-08)


### Performance

* **control:** avoid Desk action reads in attention chat sweep ([#1419](https://github.com/gfx-labs/jobshop/issues/1419)) ([34d3525](https://github.com/gfx-labs/jobshop/commit/34d3525d9bf12e2c3a7c4dbbe6ff7252efc01f7c))
* **control:** batch parked-session readiness reads ([#1420](https://github.com/gfx-labs/jobshop/issues/1420)) ([1bda0ed](https://github.com/gfx-labs/jobshop/commit/1bda0ed5f7a8015e9606fb8a6ca2cb635342710e))

## [0.10.67](https://github.com/gfx-labs/jobshop/compare/v0.10.66...v0.10.67) (2026-12-08)


### Performance

* **control:** batch idle run sweep snapshots ([#1418](https://github.com/gfx-labs/jobshop/issues/1418)) ([4a1f024](https://github.com/gfx-labs/jobshop/commit/4a1f024811b71f4b26e6a20d977b3f7cf6fd5893))
* **control:** skip gauge reads when metrics are not served ([#1417](https://github.com/gfx-labs/jobshop/issues/1417)) ([2fa0dd8](https://github.com/gfx-labs/jobshop/commit/2fa0dd8e7dea5a4dfc34b46413245694663883f2))

## [0.10.66](https://github.com/gfx-labs/jobshop/compare/v0.10.65...v0.10.66) (2026-12-08)


### Performance

* **triggers:** profile scan evaluation and drop its history-sized reads ([#1412](https://github.com/gfx-labs/jobshop/issues/1412)) ([#1414](https://github.com/gfx-labs/jobshop/issues/1414)) ([2d53ffb](https://github.com/gfx-labs/jobshop/commit/2d53ffb055bcc7d18750d1ef00658e6a2109fe9c))

## [0.10.65](https://github.com/gfx-labs/jobshop/compare/v0.10.64...v0.10.65) (2026-12-08)


### Performance

* **sqlite:** use holder and queue indexes for ClaimNext ([#1401](https://github.com/gfx-labs/jobshop/issues/1401)) ([d23da93](https://github.com/gfx-labs/jobshop/commit/d23da933eeda90852b913498936724ad277217c9))
* **threads:** query only tickets eligible to follow threads ([#1402](https://github.com/gfx-labs/jobshop/issues/1402)) ([5b81bc2](https://github.com/gfx-labs/jobshop/commit/5b81bc2572c50b7385b5234b8394e889c3044375))
* **triggers:** scope open-record checks to trigger ticket kinds ([#1400](https://github.com/gfx-labs/jobshop/issues/1400)) ([379b0da](https://github.com/gfx-labs/jobshop/commit/379b0da696a211bc8caba04cb9e66133b98b4ae5))
* **triggers:** share the open escalation list across finding holds in evalScan ([#1404](https://github.com/gfx-labs/jobshop/issues/1404)) ([#1411](https://github.com/gfx-labs/jobshop/issues/1411)) ([d704a35](https://github.com/gfx-labs/jobshop/commit/d704a356342f07836325fee65e3b8fd0569cc607))

## [0.10.64](https://github.com/gfx-labs/jobshop/compare/v0.10.63...v0.10.64) (2026-12-08)


### Bug fixes

* **control:** install store counter before runs start in TestSweepRunsReads ([#1410](https://github.com/gfx-labs/jobshop/issues/1410)) ([#1410](https://github.com/gfx-labs/jobshop/issues/1410)) ([cfdd6f9](https://github.com/gfx-labs/jobshop/commit/cfdd6f9ac88663d258ac218136fd229ec1290539))


### Performance

* **triggers:** share step and needs-human reads across scan signals ([#1404](https://github.com/gfx-labs/jobshop/issues/1404)) ([#1407](https://github.com/gfx-labs/jobshop/issues/1407)) ([24fda7f](https://github.com/gfx-labs/jobshop/commit/24fda7f943577799c2367a149adb1d089181275a))

## [0.10.63](https://github.com/gfx-labs/jobshop/compare/v0.10.62...v0.10.63) (2026-12-08)


### Performance

* **control:** read each run and its steps once per sweep_runs pass ([#1403](https://github.com/gfx-labs/jobshop/issues/1403)) ([#1405](https://github.com/gfx-labs/jobshop/issues/1405)) ([70d554d](https://github.com/gfx-labs/jobshop/commit/70d554d8a6dc139a02c70399c25aa9d874ba726a))

## [0.10.62](https://github.com/gfx-labs/jobshop/compare/v0.10.61...v0.10.62) (2026-12-06)


### Features

* **packs:** planner reads direction from a Linear project and posts project updates (JOB-236) ([#1397](https://github.com/gfx-labs/jobshop/issues/1397)) ([4d413be](https://github.com/gfx-labs/jobshop/commit/4d413be8238e211c8b5c82c11fcfdc4f4252fcc3))


### Bug fixes

* **triggers:** ignore a pass's own session in the cooldown backoff (JOB-235) ([#1396](https://github.com/gfx-labs/jobshop/issues/1396)) ([49b4ebd](https://github.com/gfx-labs/jobshop/commit/49b4ebd30b510f6ab2ba6474b44135f91031f3e2))

## [0.10.61](https://github.com/gfx-labs/jobshop/compare/v0.10.60...v0.10.61) (2026-11-26)


### Bug fixes

* **control:** re-read a derived ticket before closing it so a held escalation stays open ([#1392](https://github.com/gfx-labs/jobshop/issues/1392)) ([#1393](https://github.com/gfx-labs/jobshop/issues/1393)) ([2867997](https://github.com/gfx-labs/jobshop/commit/2867997ed7398bd4031ac64edc8fb7154ca0cd4a))

## [0.10.60](https://github.com/gfx-labs/jobshop/compare/v0.10.59...v0.10.60) (2026-11-26)


### Bug fixes

* **notes:** dated follow-up lines resolve a Not done item ([#1386](https://github.com/gfx-labs/jobshop/issues/1386)) ([#1390](https://github.com/gfx-labs/jobshop/issues/1390)) ([23f9604](https://github.com/gfx-labs/jobshop/commit/23f96044c9d6020d41f0bc29020964d4dc130bd8))

## [0.10.59](https://github.com/gfx-labs/jobshop/compare/v0.10.58...v0.10.59) (2026-11-26)


### Bug fixes

* **desk:** render system holders as plain text, not a session link ([#1381](https://github.com/gfx-labs/jobshop/issues/1381)) ([#1384](https://github.com/gfx-labs/jobshop/issues/1384)) ([707749c](https://github.com/gfx-labs/jobshop/commit/707749c6b13886c1037d82179236cb70f7451ee3))
* **hooks:** name the replay error and rerun unfinished reads after a restart ([#1380](https://github.com/gfx-labs/jobshop/issues/1380)) ([#1385](https://github.com/gfx-labs/jobshop/issues/1385)) ([ba01b83](https://github.com/gfx-labs/jobshop/commit/ba01b83927c054cd951cfba3486214d52998c54b))

## [0.10.58](https://github.com/gfx-labs/jobshop/compare/v0.10.57...v0.10.58) (2026-11-26)


### Performance

* **store:** give sqlite readers a 16 MiB page cache so List sorts in memory ([#1372](https://github.com/gfx-labs/jobshop/issues/1372)) ([#1377](https://github.com/gfx-labs/jobshop/issues/1377)) ([b4f1f44](https://github.com/gfx-labs/jobshop/commit/b4f1f447c0104c8cd0cdf162bc00ef84479a1bbd))

## [0.10.57](https://github.com/gfx-labs/jobshop/compare/v0.10.56...v0.10.57) (2026-11-26)


### Performance

* **store:** read List labels with one array parameter ([#1366](https://github.com/gfx-labs/jobshop/issues/1366)) ([#1369](https://github.com/gfx-labs/jobshop/issues/1369)) ([0527178](https://github.com/gfx-labs/jobshop/commit/052717809b6e2e3b4dbad7809081d0f3199f3a7f))

## [0.10.56](https://github.com/gfx-labs/jobshop/compare/v0.10.55...v0.10.56) (2026-11-26)


### Performance

* **control:** read closed sessions as ids and an ended flag in scan_sessions ([#1361](https://github.com/gfx-labs/jobshop/issues/1361)) ([#1367](https://github.com/gfx-labs/jobshop/issues/1367)) ([9ffd3b1](https://github.com/gfx-labs/jobshop/commit/9ffd3b12bc8944c9470f2167ab347af058faa2f0))

## [0.10.55](https://github.com/gfx-labs/jobshop/compare/v0.10.54...v0.10.55) (2026-11-26)


### Features

* **cli:** report notes lists unresolved 'Not done' lines in docs/notes ([#1362](https://github.com/gfx-labs/jobshop/issues/1362)) ([#1364](https://github.com/gfx-labs/jobshop/issues/1364)) ([8f7cc2d](https://github.com/gfx-labs/jobshop/commit/8f7cc2d9566dfcbb9221643f0001fb86614c7238))

## [0.10.54](https://github.com/gfx-labs/jobshop/compare/v0.10.53...v0.10.54) (2026-11-25)


### Features

* **cli:** run list --brief and -s open ([#1353](https://github.com/gfx-labs/jobshop/issues/1353)) ([#1356](https://github.com/gfx-labs/jobshop/issues/1356)) ([4e0ec20](https://github.com/gfx-labs/jobshop/commit/4e0ec202fbad79a1578f5600d82c0da2758657c7))


### Bug fixes

* **flaky:** report the failing test line in ci-failures ([#1352](https://github.com/gfx-labs/jobshop/issues/1352)) ([#1355](https://github.com/gfx-labs/jobshop/issues/1355)) ([f0bc19d](https://github.com/gfx-labs/jobshop/commit/f0bc19df35607395f2d2114e1b68b83ebe23a91b))


### Performance

* **control:** probe session hosts in parallel in the first scan walk ([#1354](https://github.com/gfx-labs/jobshop/issues/1354)) ([#1357](https://github.com/gfx-labs/jobshop/issues/1357)) ([7295179](https://github.com/gfx-labs/jobshop/commit/72951794c5b908861f9520c3c025c97ab8b3d357))

## [0.10.53](https://github.com/gfx-labs/jobshop/compare/v0.10.52...v0.10.53) (2026-11-24)


### Features

* **flaky:** list non-test CI failures and rerun-passed runs in ci-failures ([#1344](https://github.com/gfx-labs/jobshop/issues/1344)) ([#1349](https://github.com/gfx-labs/jobshop/issues/1349)) ([5d4f969](https://github.com/gfx-labs/jobshop/commit/5d4f969afe6baab3d5455857657928cada2cb3fe))
* **nix:** check per_session range for label-rule, defaults and agent isolation ([#1346](https://github.com/gfx-labs/jobshop/issues/1346)) ([#1347](https://github.com/gfx-labs/jobshop/issues/1347)) ([2476c08](https://github.com/gfx-labs/jobshop/commit/2476c085dd15c48400903f925b169e9853a27763))


### Performance

* **control:** read closed session tickets in one batch on the first scan ([#1345](https://github.com/gfx-labs/jobshop/issues/1345)) ([#1348](https://github.com/gfx-labs/jobshop/issues/1348)) ([a5e1634](https://github.com/gfx-labs/jobshop/commit/a5e163487aa4df5d5322a6f768c1c0526c78d153))

## [0.10.52](https://github.com/gfx-labs/jobshop/compare/v0.10.51...v0.10.52) (2026-11-24)


### Features

* **linear:** request signed upload URLs ([#1341](https://github.com/gfx-labs/jobshop/issues/1341)) ([#1342](https://github.com/gfx-labs/jobshop/issues/1342)) ([4e6a44f](https://github.com/gfx-labs/jobshop/commit/4e6a44f87995612d7e06a170e070367495873330))

## [0.10.51](https://github.com/gfx-labs/jobshop/compare/v0.10.50...v0.10.51) (2026-11-24)


### Bug fixes

* **store:** delete FTS documents by rowid and name the collection in writer holds ([#1338](https://github.com/gfx-labs/jobshop/issues/1338)) ([#1339](https://github.com/gfx-labs/jobshop/issues/1339)) ([81d6459](https://github.com/gfx-labs/jobshop/commit/81d64592cbdb6eaf5b25f7140142b81c37eb9f20))

## [0.10.50](https://github.com/gfx-labs/jobshop/compare/v0.10.49...v0.10.50) (2026-11-23)


### Bug fixes

* **desk:** guard SSE writes after the handler returned ([#1334](https://github.com/gfx-labs/jobshop/issues/1334)) ([#1335](https://github.com/gfx-labs/jobshop/issues/1335)) ([d22cf80](https://github.com/gfx-labs/jobshop/commit/d22cf8022d35cfafff02ba06325b1f8fe49030bc))

## [0.10.49](https://github.com/gfx-labs/jobshop/compare/v0.10.48...v0.10.49) (2026-11-23)


### Features

* **control:** opt-in pruning of closed session directories ([#1324](https://github.com/gfx-labs/jobshop/issues/1324)) ([#1328](https://github.com/gfx-labs/jobshop/issues/1328)) ([537ab2f](https://github.com/gfx-labs/jobshop/commit/537ab2fad9e45548c80fee2436ccd2e5db2b6811))

## [0.10.48](https://github.com/gfx-labs/jobshop/compare/v0.10.47...v0.10.48) (2026-11-23)


### Performance

* **store:** read in-progress tickets through tickets_lease, log first ticks ([#1325](https://github.com/gfx-labs/jobshop/issues/1325)) ([#1329](https://github.com/gfx-labs/jobshop/issues/1329)) ([7d643bf](https://github.com/gfx-labs/jobshop/commit/7d643bfca2c839bd6dfea1a47c083fdd09af48fb))

## [0.10.47](https://github.com/gfx-labs/jobshop/compare/v0.10.46...v0.10.47) (2026-11-20)


### Bug fixes

* **control:** log routine session worktree removal at Info ([#1321](https://github.com/gfx-labs/jobshop/issues/1321)) ([#1322](https://github.com/gfx-labs/jobshop/issues/1322)) ([be8511c](https://github.com/gfx-labs/jobshop/commit/be8511c3509f2c79c9b2f224eba7bff2bff141a2))

## [0.10.46](https://github.com/gfx-labs/jobshop/compare/v0.10.45...v0.10.46) (2026-11-19)


### Performance

* **store:** read a trigger's newest and open tickets without its history ([#1314](https://github.com/gfx-labs/jobshop/issues/1314)) ([#1316](https://github.com/gfx-labs/jobshop/issues/1316)) ([b92574c](https://github.com/gfx-labs/jobshop/commit/b92574cbeb99e2edd92f48808a3bf0e5210154dd))

## [0.10.45](https://github.com/gfx-labs/jobshop/compare/v0.10.44...v0.10.45) (2026-11-19)


### Performance

* **control:** skip dead closed session dirs in the orphan walk ([#1311](https://github.com/gfx-labs/jobshop/issues/1311)) ([#1312](https://github.com/gfx-labs/jobshop/issues/1312)) ([eb8b54e](https://github.com/gfx-labs/jobshop/commit/eb8b54ee7a1ecca19d8af741ad85b02baa77b845))

## [0.10.44](https://github.com/gfx-labs/jobshop/compare/v0.10.43...v0.10.44) (2026-11-19)


### Bug fixes

* **desk:** bound closed chats by --chat-history (JOB-233) ([#1309](https://github.com/gfx-labs/jobshop/issues/1309)) ([afeb3bd](https://github.com/gfx-labs/jobshop/commit/afeb3bdfaf4b44adf51cd10f2221dca2bfbaff8c))

## [0.10.43](https://github.com/gfx-labs/jobshop/compare/v0.10.42...v0.10.43) (2026-11-19)


### Bug fixes

* **control:** serialize commentOnce so held-escalation comment is not doubled ([#1307](https://github.com/gfx-labs/jobshop/issues/1307)) ([#1307](https://github.com/gfx-labs/jobshop/issues/1307)) ([6256e54](https://github.com/gfx-labs/jobshop/commit/6256e54fbc561db51d393a75c06ada3d9d57b40e))

## [0.10.42](https://github.com/gfx-labs/jobshop/compare/v0.10.41...v0.10.42) (2026-11-19)


### Performance

* **store:** use tickets_holder for List by holder ([#1293](https://github.com/gfx-labs/jobshop/issues/1293)) ([#1300](https://github.com/gfx-labs/jobshop/issues/1300)) ([9dae819](https://github.com/gfx-labs/jobshop/commit/9dae8196843f23cbf361ab70194f8e7ec7d347e8))
* **triggers:** filter workflowTickets runs by workflow in the store ([#1299](https://github.com/gfx-labs/jobshop/issues/1299)) ([#1301](https://github.com/gfx-labs/jobshop/issues/1301)) ([3295b61](https://github.com/gfx-labs/jobshop/commit/3295b61f05e080115e69822528730c360fd5334e))

## [0.10.41](https://github.com/gfx-labs/jobshop/compare/v0.10.40...v0.10.41) (2026-11-19)


### Features

* **desk:** show PR unavailable apart from no PR yet on in-flight runs ([#1294](https://github.com/gfx-labs/jobshop/issues/1294)) ([#1296](https://github.com/gfx-labs/jobshop/issues/1296)) ([e0da5b1](https://github.com/gfx-labs/jobshop/commit/e0da5b18d3bf5900e0941d44c4d47ed73ce74326))

## [0.10.40](https://github.com/gfx-labs/jobshop/compare/v0.10.39...v0.10.40) (2026-11-19)


### Features

* **control:** agent sessions read system status; per-trigger duration metric ([#1292](https://github.com/gfx-labs/jobshop/issues/1292)) ([#1295](https://github.com/gfx-labs/jobshop/issues/1295)) ([c99a910](https://github.com/gfx-labs/jobshop/commit/c99a910b0cd7b5b0ea9d7887abfc953f0203f199))

## [0.10.39](https://github.com/gfx-labs/jobshop/compare/v0.10.38...v0.10.39) (2026-11-18)


### Features

* **control:** name the slowest trigger in a slow tick, skip repeat hook puts ([#1288](https://github.com/gfx-labs/jobshop/issues/1288)) ([#1289](https://github.com/gfx-labs/jobshop/issues/1289)) ([72348ca](https://github.com/gfx-labs/jobshop/commit/72348ca999e2a301dd2a3a52375ea4faab01f0b9))

## [0.10.38](https://github.com/gfx-labs/jobshop/compare/v0.10.37...v0.10.38) (2026-11-18)


### Features

* **control:** pools_from for YAML packs lists and session new --repo (JOB-232) ([#1284](https://github.com/gfx-labs/jobshop/issues/1284)) ([30c3c43](https://github.com/gfx-labs/jobshop/commit/30c3c43a2605821743d0c66e19e365ae4e428677))
* **triggers:** back off replan after idle passes (JOB-229) ([#1283](https://github.com/gfx-labs/jobshop/issues/1283)) ([25b21bf](https://github.com/gfx-labs/jobshop/commit/25b21bf1b9cb287f2a1a05355a904211fc0024b3))


### Bug fixes

* **telemetry:** use second-based buckets on duration histograms ([#1282](https://github.com/gfx-labs/jobshop/issues/1282)) ([#1286](https://github.com/gfx-labs/jobshop/issues/1286)) ([fcdf820](https://github.com/gfx-labs/jobshop/commit/fcdf820106fbe4bc31ab1ae3acf6dc4e0c3d0b7c))

## [0.10.37](https://github.com/gfx-labs/jobshop/compare/v0.10.36...v0.10.37) (2026-11-18)


### Bug fixes

* **learn:** reject placeholder learning summaries (JOB-230) ([#1280](https://github.com/gfx-labs/jobshop/issues/1280)) ([05ca0c0](https://github.com/gfx-labs/jobshop/commit/05ca0c098d87fff76f587250fa2e2a018dd5f694))

## [0.10.36](https://github.com/gfx-labs/jobshop/compare/v0.10.35...v0.10.36) (2026-11-17)


### Bug fixes

* **control:** record scan finding learnings at run end (JOB-224) ([#1278](https://github.com/gfx-labs/jobshop/issues/1278)) ([ad95318](https://github.com/gfx-labs/jobshop/commit/ad953185d0be64b50bf8d0507931f082b3c3a36f))
* **packs/github:** no_merge ignores release, draft and held PRs (JOB-223) ([#1277](https://github.com/gfx-labs/jobshop/issues/1277)) ([3c5ea28](https://github.com/gfx-labs/jobshop/commit/3c5ea28bb5def8b1e4aa6b5be6a1ad0d34bbe379))

## [0.10.35](https://github.com/gfx-labs/jobshop/compare/v0.10.34...v0.10.35) (2026-11-17)


### Bug fixes

* **control:** skip the writer in an idle lease sweep, name writer holders in slow ticks ([#1273](https://github.com/gfx-labs/jobshop/issues/1273)) ([#1274](https://github.com/gfx-labs/jobshop/issues/1274)) ([ad0b218](https://github.com/gfx-labs/jobshop/commit/ad0b218ffd883c85fce514446c6b33645c6f358e))

## [0.10.34](https://github.com/gfx-labs/jobshop/compare/v0.10.33...v0.10.34) (2026-11-16)


### Features

* **cli:** add system status command (JOB-218) ([#1268](https://github.com/gfx-labs/jobshop/issues/1268)) ([6114fd2](https://github.com/gfx-labs/jobshop/commit/6114fd2ad20d8dcb912c131ac13ce95db1b6f9c1))
* **control:** comment existing PRs on implement steps (JOB-219) ([#1269](https://github.com/gfx-labs/jobshop/issues/1269)) ([7b72f2a](https://github.com/gfx-labs/jobshop/commit/7b72f2a8ae188fe7586028590437ee5a920d2f56))
* **control:** expire old open learnings from housekeeping (JOB-220) ([#1267](https://github.com/gfx-labs/jobshop/issues/1267)) ([63d2770](https://github.com/gfx-labs/jobshop/commit/63d27704fa50f940dc07a9a6798e3ed9cf71f522))

## [0.10.33](https://github.com/gfx-labs/jobshop/compare/v0.10.32...v0.10.33) (2026-11-15)


### Performance

* **control:** move scan_sessions off the tick and time its substeps (JOB-221) ([#1264](https://github.com/gfx-labs/jobshop/issues/1264)) ([82fbf29](https://github.com/gfx-labs/jobshop/commit/82fbf29e30de88e0ddf1c679898a0b7ba7871f35))

## [0.10.32](https://github.com/gfx-labs/jobshop/compare/v0.10.31...v0.10.32) (2026-11-14)


### Features

* **desk:** e2e preflight that runs the specs a UI change touches (JOB-213) ([#1262](https://github.com/gfx-labs/jobshop/issues/1262)) ([61053af](https://github.com/gfx-labs/jobshop/commit/61053afd5ad0013bbf671a54e24d4df15f7c758d))

## [0.10.31](https://github.com/gfx-labs/jobshop/compare/v0.10.30...v0.10.31) (2026-11-14)


### Features

* **control:** scan starts pr-work-linear for eligible Linear intake issues (JOB-211) ([#1259](https://github.com/gfx-labs/jobshop/issues/1259)) ([d0ca1ac](https://github.com/gfx-labs/jobshop/commit/d0ca1ac10eeda792497b0a23fe2c8a49ea737bac))
* **control:** slow tick probe with stall, GC, checkpoint and writer evidence (JOB-212) ([#1260](https://github.com/gfx-labs/jobshop/issues/1260)) ([c357246](https://github.com/gfx-labs/jobshop/commit/c3572461f124b64a8b16b10cf8a22dcbf0b3a443))

## [0.10.30](https://github.com/gfx-labs/jobshop/compare/v0.10.29...v0.10.30) (2026-11-14)


### Bug fixes

* **packs/github:** planner and triage skip issues a ci-repair fix step owns ([#1254](https://github.com/gfx-labs/jobshop/issues/1254)) ([#1255](https://github.com/gfx-labs/jobshop/issues/1255)) ([d168ef5](https://github.com/gfx-labs/jobshop/commit/d168ef5ca5897cf5b99c3898d1dd7f13aee593c0))
* **session:** back off on towa stop kinds network, rate_limit, overload (JOB-215) ([#1256](https://github.com/gfx-labs/jobshop/issues/1256)) ([a9827d1](https://github.com/gfx-labs/jobshop/commit/a9827d1cc0e5f6eca15d7cd302370c2cfe2b0f32))

## [0.10.29](https://github.com/gfx-labs/jobshop/compare/v0.10.28...v0.10.29) (2026-11-14)


### Bug fixes

* **store:** bound postgres test connections under max_connections ([#1251](https://github.com/gfx-labs/jobshop/issues/1251)) ([#1252](https://github.com/gfx-labs/jobshop/issues/1252)) ([68a1989](https://github.com/gfx-labs/jobshop/commit/68a1989cb9459b94a5e4563356de343f4b1963f8))

## [0.10.28](https://github.com/gfx-labs/jobshop/compare/v0.10.27...v0.10.28) (2026-11-13)


### Bug fixes

* **session:** treat -32002 with data.sessionId as an unknown ACP session (JOB-214) ([#1249](https://github.com/gfx-labs/jobshop/issues/1249)) ([14288bf](https://github.com/gfx-labs/jobshop/commit/14288bf670540aef71b3db9d2170fb5c1d0361fd))

## [0.10.27](https://github.com/gfx-labs/jobshop/compare/v0.10.26...v0.10.27) (2026-11-13)


### Bug fixes

* **control:** name hook errors in run escalations and resume finished runs ([#1246](https://github.com/gfx-labs/jobshop/issues/1246)) ([#1247](https://github.com/gfx-labs/jobshop/issues/1247)) ([513417c](https://github.com/gfx-labs/jobshop/commit/513417ce3e2598d86dff19c8189bc1569bd67af3))

## [0.10.26](https://github.com/gfx-labs/jobshop/compare/v0.10.25...v0.10.26) (2026-11-13)


### Bug fixes

* **packs/selfdev:** curator comments the PR on the issue and route step, not a missing implement step ([#1241](https://github.com/gfx-labs/jobshop/issues/1241)) ([#1242](https://github.com/gfx-labs/jobshop/issues/1242)) ([e1b46ce](https://github.com/gfx-labs/jobshop/commit/e1b46ce78c4ff926ffc73abf92276cf3c10e6e07))

## [0.10.25](https://github.com/gfx-labs/jobshop/compare/v0.10.24...v0.10.25) (2026-11-13)


### Features

* **control:** pools keyed by repo and one planner across github packs (JOB-207) ([#1239](https://github.com/gfx-labs/jobshop/issues/1239)) ([ebfcdc1](https://github.com/gfx-labs/jobshop/commit/ebfcdc101554d6bf3dcbcd30f703c66768292630))

## [0.10.24](https://github.com/gfx-labs/jobshop/compare/v0.10.23...v0.10.24) (2026-11-13)


### Bug fixes

* **packs/github:** linear implement reports progress on the step and lists each acceptance item ([#1236](https://github.com/gfx-labs/jobshop/issues/1236)) ([#1237](https://github.com/gfx-labs/jobshop/issues/1237)) ([966f737](https://github.com/gfx-labs/jobshop/commit/966f737c2656dc3a1041ba36ab4a6d1f9cf08cf6))

## [0.10.23](https://github.com/gfx-labs/jobshop/compare/v0.10.22...v0.10.23) (2026-11-12)


### Features

* **control:** provider health checks take failing slots out of the pool (JOB-204) ([#1232](https://github.com/gfx-labs/jobshop/issues/1232)) ([70d6ae5](https://github.com/gfx-labs/jobshop/commit/70d6ae5ae5a784a2660dc557c6a142bddf42c5b2))

## [0.10.22](https://github.com/gfx-labs/jobshop/compare/v0.10.21...v0.10.22) (2026-11-12)


### Features

* **control:** pool interrupt setting allow, queue or refuse (JOB-206) ([#1230](https://github.com/gfx-labs/jobshop/issues/1230)) ([ee54e36](https://github.com/gfx-labs/jobshop/commit/ee54e36a5a3aa0dd27353b94beea58b52c7a9ea1))

## [0.10.21](https://github.com/gfx-labs/jobshop/compare/v0.10.20...v0.10.21) (2026-11-12)


### Performance

* **ci:** run control tests in slices, stop schema reloads on fresh SQLite stores (JOB-187) ([#1226](https://github.com/gfx-labs/jobshop/issues/1226)) ([d485402](https://github.com/gfx-labs/jobshop/commit/d485402d47db6faba172e6ac180951db5579c93f))

## [0.10.20](https://github.com/gfx-labs/jobshop/compare/v0.10.19...v0.10.20) (2026-11-11)


### Performance

* **store:** read ticket meta and label filters through the lookup index (JOB-191) ([#1224](https://github.com/gfx-labs/jobshop/issues/1224)) ([d5fcd8e](https://github.com/gfx-labs/jobshop/commit/d5fcd8ed0c1733cf2fa4c9271cebbb08e5d60556))

## [0.10.19](https://github.com/gfx-labs/jobshop/compare/v0.10.18...v0.10.19) (2026-11-11)


### Bug fixes

* **hooks:** replan counts ready dev work in its own pack instance ([#1221](https://github.com/gfx-labs/jobshop/issues/1221)) ([#1222](https://github.com/gfx-labs/jobshop/issues/1222)) ([6cae8ac](https://github.com/gfx-labs/jobshop/commit/6cae8ac82b02530dbf3b1dfac01c751643d75a82))

## [0.10.18](https://github.com/gfx-labs/jobshop/compare/v0.10.17...v0.10.18) (2026-11-11)


### Features

* **control:** question wait condition (JOB-202) ([#1219](https://github.com/gfx-labs/jobshop/issues/1219)) ([3af722e](https://github.com/gfx-labs/jobshop/commit/3af722e446f32595bd469f5e96c3d92a2f64b0d3))

## [0.10.17](https://github.com/gfx-labs/jobshop/compare/v0.10.16...v0.10.17) (2026-11-10)


### Features

* **desk:** show step activity apart from run state in In flight ([#1185](https://github.com/gfx-labs/jobshop/issues/1185)) ([#1217](https://github.com/gfx-labs/jobshop/issues/1217)) ([d5edc2d](https://github.com/gfx-labs/jobshop/commit/d5edc2d5052b15bc652c952cd14a9930d6c72f59))

## [0.10.16](https://github.com/gfx-labs/jobshop/compare/v0.10.15...v0.10.16) (2026-11-10)


### Bug fixes

* **desk:** label a workflow's working span as running, not in a turn ([#1184](https://github.com/gfx-labs/jobshop/issues/1184)) ([#1215](https://github.com/gfx-labs/jobshop/issues/1215)) ([ff06ab6](https://github.com/gfx-labs/jobshop/commit/ff06ab66107c76240eb1dccf50a6d56e669f05c5))

## [0.10.15](https://github.com/gfx-labs/jobshop/compare/v0.10.14...v0.10.15) (2026-11-10)


### Features

* **cli:** accept the flag and subcommand names agents use (JOB-201) ([#1212](https://github.com/gfx-labs/jobshop/issues/1212)) ([1d618a6](https://github.com/gfx-labs/jobshop/commit/1d618a6f0ff3bc18fdb3ae8d8b73a590dc1fc9cd))

## [0.10.14](https://github.com/gfx-labs/jobshop/compare/v0.10.13...v0.10.14) (2026-11-10)


### Features

* **desk:** make Trace a timeline-first TL page with selection-driven content below ([#1183](https://github.com/gfx-labs/jobshop/issues/1183)) ([#1211](https://github.com/gfx-labs/jobshop/issues/1211)) ([cb98f13](https://github.com/gfx-labs/jobshop/commit/cb98f13c0f302d23b96df6d26439cc36effdbde1))

## [0.10.13](https://github.com/gfx-labs/jobshop/compare/v0.10.12...v0.10.13) (2026-11-10)


### Features

* **wait:** github.checks check= follows one check by name (JOB-200) ([#1209](https://github.com/gfx-labs/jobshop/issues/1209)) ([d0743c1](https://github.com/gfx-labs/jobshop/commit/d0743c1c463fb2b47b3a905fa156f3866d062d07))

## [0.10.12](https://github.com/gfx-labs/jobshop/compare/v0.10.11...v0.10.12) (2026-11-10)


### Features

* **control:** pause pools on host credential outages (JOB-194) ([#1204](https://github.com/gfx-labs/jobshop/issues/1204)) ([aa55c76](https://github.com/gfx-labs/jobshop/commit/aa55c76ae57cb57c30c05406c3beddfe8f33ac55))
* **control:** wake idle sessions on ready work, housekeeping off the pass (JOB-197) ([#1208](https://github.com/gfx-labs/jobshop/issues/1208)) ([29ae6b4](https://github.com/gfx-labs/jobshop/commit/29ae6b4db857a3fbc47e690da968a0b950732a10))
* **desk:** put comments and history events on the timeline ([#1182](https://github.com/gfx-labs/jobshop/issues/1182)) ([#1207](https://github.com/gfx-labs/jobshop/issues/1207)) ([bd7cd95](https://github.com/gfx-labs/jobshop/commit/bd7cd9504bc3433ce6c6bfe55a7c84c445c25d7d))
* **learn:** add duplicate learning status linked to the learning kept (JOB-199) ([#1206](https://github.com/gfx-labs/jobshop/issues/1206)) ([730d593](https://github.com/gfx-labs/jobshop/commit/730d5935e95d84d8246dc8649e6e8d86bef16897))


### Bug fixes

* **control:** keep runner state across a controller restart (JOB-196) ([#1203](https://github.com/gfx-labs/jobshop/issues/1203)) ([05341b8](https://github.com/gfx-labs/jobshop/commit/05341b8c76f8d30980742d5e82dbecaaf8d017ba))

## [0.10.11](https://github.com/gfx-labs/jobshop/compare/v0.10.10...v0.10.11) (2026-11-10)


### Features

* **control:** close derived tickets with their cause (JOB-195) ([#1199](https://github.com/gfx-labs/jobshop/issues/1199)) ([999c76c](https://github.com/gfx-labs/jobshop/commit/999c76c0511fdc0c5ac4530536ec360398dd646b))

## [0.10.10](https://github.com/gfx-labs/jobshop/compare/v0.10.9...v0.10.10) (2026-11-10)


### Features

* **learn:** add expired learning status and learn expire (JOB-198) ([#1200](https://github.com/gfx-labs/jobshop/issues/1200)) ([d5aa6d2](https://github.com/gfx-labs/jobshop/commit/d5aa6d27c1378228050d775a05c1229a512d4446))

## [0.10.9](https://github.com/gfx-labs/jobshop/compare/v0.10.8...v0.10.9) (2026-11-10)


### Bug fixes

* **control:** wake a pass when a callback creates steps or a step finishes (JOB-193) ([#1197](https://github.com/gfx-labs/jobshop/issues/1197)) ([0e69e37](https://github.com/gfx-labs/jobshop/commit/0e69e374e56f4fa703713d7e31cac712f7077f64))

## [0.10.8](https://github.com/gfx-labs/jobshop/compare/v0.10.7...v0.10.8) (2026-11-10)


### Features

* **desk:** swap the trace timeline and details with a button ([#1181](https://github.com/gfx-labs/jobshop/issues/1181)) ([#1195](https://github.com/gfx-labs/jobshop/issues/1195)) ([c99bc10](https://github.com/gfx-labs/jobshop/commit/c99bc103b913f4672bf393b954db3fe20ec526d7))

## [0.10.7](https://github.com/gfx-labs/jobshop/compare/v0.10.6...v0.10.7) (2026-11-10)


### Performance

* **store:** cut quiet tick latency on SQLite (JOB-191) ([#1191](https://github.com/gfx-labs/jobshop/issues/1191)) ([f41689e](https://github.com/gfx-labs/jobshop/commit/f41689ebe96b757103948876b0e945debb3cd329))

## [0.10.6](https://github.com/gfx-labs/jobshop/compare/v0.10.5...v0.10.6) (2026-11-10)


### Bug fixes

* **control:** send the pool prompt and rules once per conversation ([#1189](https://github.com/gfx-labs/jobshop/issues/1189)) ([abe50d0](https://github.com/gfx-labs/jobshop/commit/abe50d068d053cdcf762e87a9c481b722edd7b20))

## [0.10.5](https://github.com/gfx-labs/jobshop/compare/v0.10.4...v0.10.5) (2026-11-10)


### Features

* **desk:** live turn indicator in chat and session viewer (JOB-192) ([#1186](https://github.com/gfx-labs/jobshop/issues/1186)) ([977c3d5](https://github.com/gfx-labs/jobshop/commit/977c3d55267f059fe2a83a49105ef789d5cb40ac))

## [0.10.4](https://github.com/gfx-labs/jobshop/compare/v0.10.3...v0.10.4) (2026-11-10)


### Features

* **control:** pool max_tickets for single-use sessions (JOB-189) ([#1171](https://github.com/gfx-labs/jobshop/issues/1171)) ([efa0ae5](https://github.com/gfx-labs/jobshop/commit/efa0ae5dae2a1606c07a95beef5d2c8ccfbafa1c))


### Bug fixes

* **control:** write a failed callback reason with the run state, and fix a test file race ([#1168](https://github.com/gfx-labs/jobshop/issues/1168)) ([82867bb](https://github.com/gfx-labs/jobshop/commit/82867bb7acb5724b8ee186f26d6034429a56e9ff))

## [0.10.3](https://github.com/gfx-labs/jobshop/compare/v0.10.2...v0.10.3) (2026-11-10)


### Features

* **desk:** trace detail pane with summary, now and tabs (JOB-185) ([#1172](https://github.com/gfx-labs/jobshop/issues/1172)) ([da7690a](https://github.com/gfx-labs/jobshop/commit/da7690ae83952a62fc2ee87192c138a321490f88))

## [0.10.2](https://github.com/gfx-labs/jobshop/compare/v0.10.1...v0.10.2) (2026-11-10)


### Bug fixes

* **desk:** fit graph card content and update live spec for wait edges ([#1166](https://github.com/gfx-labs/jobshop/issues/1166)) ([#1175](https://github.com/gfx-labs/jobshop/issues/1175)) ([509b448](https://github.com/gfx-labs/jobshop/commit/509b448c9ff6aa30db4591bce6ae3ded07437859))

## [0.10.1](https://github.com/gfx-labs/jobshop/compare/v0.10.0...v0.10.1) (2026-11-10)


### Features

* **desk:** trace shows the whole graph with the opened ticket selected (JOB-190) ([#1170](https://github.com/gfx-labs/jobshop/issues/1170)) ([ad3274b](https://github.com/gfx-labs/jobshop/commit/ad3274b34c760271f1ccd03157457087f6ed2692))

## [0.10.0](https://github.com/elee1766/jobshop/compare/v0.9.34...v0.10.0) (2026-11-10)


### ⚠ BREAKING CHANGES

* **automation:** callback workflow runs now follow the live callbacks by default. Set `pin_callbacks: true` on a workflow to keep the old pin and `--repin` behaviour.

### Features

* **automation:** callback runs follow live callbacks, pin_callbacks opts in (JOB-188) ([#1161](https://github.com/elee1766/jobshop/issues/1161)) ([e7c8b5f](https://github.com/elee1766/jobshop/commit/e7c8b5f44e2d2cdd0a2a60f946bb0aff163e0d8d))
* **control:** record turns and show them on the trace timeline (JOB-184) ([#1159](https://github.com/elee1766/jobshop/issues/1159)) ([166d1d2](https://github.com/elee1766/jobshop/commit/166d1d273583a73d278f8a5ec6488f71253decf7))

## [0.9.34](https://github.com/elee1766/jobshop/compare/v0.9.33...v0.9.34) (2026-11-10)


### Performance

* **browse:** compile redact rules lazily, load archcheck graph once (JOB-187) ([#1157](https://github.com/elee1766/jobshop/issues/1157)) ([f219ae9](https://github.com/elee1766/jobshop/commit/f219ae9c9d05d6cf1c4885e4e85ff9eb138a9536))

## [0.9.33](https://github.com/elee1766/jobshop/compare/v0.9.32...v0.9.33) (2026-11-10)


### Features

* **identity:** api_url on Linear identities ([#1153](https://github.com/elee1766/jobshop/issues/1153)) ([9f0f5fa](https://github.com/elee1766/jobshop/commit/9f0f5fa04f44bfee26eef2b577b7bc7a5929b4a7))

## [0.9.32](https://github.com/elee1766/jobshop/compare/v0.9.31...v0.9.32) (2026-11-10)


### Features

* **automation:** return comments from tickets() and runs() with comments=True (JOB-186) ([#1152](https://github.com/elee1766/jobshop/issues/1152)) ([107ec47](https://github.com/elee1766/jobshop/commit/107ec4706d331a92480929694a557e31a62ecf2e))

## [0.9.31](https://github.com/elee1766/jobshop/compare/v0.9.30...v0.9.31) (2026-11-10)


### Features

* **packs/github:** route pr-work in the workflow ([#1149](https://github.com/elee1766/jobshop/issues/1149)) ([9d303a1](https://github.com/elee1766/jobshop/commit/9d303a18c6904bba9873b0caaceacc0f09d380d4))


### Bug fixes

* **desk:** show a controller turn's prompt once ([#1150](https://github.com/elee1766/jobshop/issues/1150)) ([d2b4ab3](https://github.com/elee1766/jobshop/commit/d2b4ab30edb68ed6f4564b7dcaf48d867a0f4bdb))

## [0.9.30](https://github.com/elee1766/jobshop/compare/v0.9.29...v0.9.30) (2026-11-10)


### Features

* **cli:** add --workflow and --key filters to run list (JOB-183) ([#1147](https://github.com/elee1766/jobshop/issues/1147)) ([4004bb4](https://github.com/elee1766/jobshop/commit/4004bb494a0da5e0f3611709843a8e52ba92c026))

## [0.9.29](https://github.com/elee1766/jobshop/compare/v0.9.28...v0.9.29) (2026-11-10)


### Features

* **automation:** start command steps from callbacks ([#1145](https://github.com/elee1766/jobshop/issues/1145)) ([ff14bd6](https://github.com/elee1766/jobshop/commit/ff14bd64f8546cf27c319b1e2ddaed4b86e11fbd))

## [0.9.28](https://github.com/elee1766/jobshop/compare/v0.9.27...v0.9.28) (2026-11-10)


### Features

* **desk:** list a PR or issue's runs under linked work ([#1143](https://github.com/elee1766/jobshop/issues/1143)) ([f99e19b](https://github.com/elee1766/jobshop/commit/f99e19bf1388f886de41328d17a66296d01196f9))

## [0.9.27](https://github.com/elee1766/jobshop/compare/v0.9.26...v0.9.27) (2026-11-09)


### Features

* **automation:** start_step accepts needs_resources, placement, retry_after, review fields (JOB-182) ([#1141](https://github.com/elee1766/jobshop/issues/1141)) ([6811077](https://github.com/elee1766/jobshop/commit/681107736517eb0bd5857f754205ba2951e0c08a))

## [0.9.26](https://github.com/elee1766/jobshop/compare/v0.9.25...v0.9.26) (2026-11-09)


### Features

* **desk:** pool scale and session cordon controls (JOB-178) ([#1139](https://github.com/elee1766/jobshop/issues/1139)) ([d780b1d](https://github.com/elee1766/jobshop/commit/d780b1d5aaaafd607bcb8562193232638104de64))

## [0.9.25](https://github.com/elee1766/jobshop/compare/v0.9.24...v0.9.25) (2026-11-09)


### Features

* **desk:** open traces in the timeline layout by default ([#1136](https://github.com/elee1766/jobshop/issues/1136)) ([#1137](https://github.com/elee1766/jobshop/issues/1137)) ([a1414d9](https://github.com/elee1766/jobshop/commit/a1414d91e3dbdbf087d717a20375e896af2fb4bd))

## [0.9.24](https://github.com/elee1766/jobshop/compare/v0.9.23...v0.9.24) (2026-11-09)


### Bug fixes

* **cli:** serve falls back to the last good config for telemetry ([#1128](https://github.com/elee1766/jobshop/issues/1128)) ([#1130](https://github.com/elee1766/jobshop/issues/1130)) ([427d892](https://github.com/elee1766/jobshop/commit/427d8929e2721c8ed294cd585acfa45340428482))

## [0.9.23](https://github.com/elee1766/jobshop/compare/v0.9.22...v0.9.23) (2026-11-09)


### Features

* **desk:** native Linear and GitHub views (JOB-163) ([#1115](https://github.com/elee1766/jobshop/issues/1115)) ([adf0aff](https://github.com/elee1766/jobshop/commit/adf0aff694facb701ac3ec866a487330796d3afb))

## [0.9.22](https://github.com/elee1766/jobshop/compare/v0.9.21...v0.9.22) (2026-11-09)


### Features

* **tooling:** import-graph boundary check and package ownership map (JOB-165) ([#1112](https://github.com/elee1766/jobshop/issues/1112)) ([c2d0353](https://github.com/elee1766/jobshop/commit/c2d03534c43c873b2be34c106eb7e90bec30989f))

## [0.9.21](https://github.com/elee1766/jobshop/compare/v0.9.20...v0.9.21) (2026-11-09)


### Features

* **desk:** timeline view of a trace with state-shaded bars and blocker arrows ([#1103](https://github.com/elee1766/jobshop/issues/1103)) ([#1110](https://github.com/elee1766/jobshop/issues/1110)) ([d6ef99a](https://github.com/elee1766/jobshop/commit/d6ef99a8e13e6df3b2c30be2fe55750579ee7be4))

## [0.9.20](https://github.com/elee1766/jobshop/compare/v0.9.19...v0.9.20) (2026-11-09)


### Features

* **desk:** add ticket context menu with quick actions and copy id (JOB-136) ([#1105](https://github.com/elee1766/jobshop/issues/1105)) ([8e29dee](https://github.com/elee1766/jobshop/commit/8e29deeb4b12df8c40f53e612bb23b86547d802c))
* **desk:** label human and agent messages with sender headers (JOB-137) ([#1107](https://github.com/elee1766/jobshop/issues/1107)) ([3fc9a94](https://github.com/elee1766/jobshop/commit/3fc9a940f91184b460f9e594580efe9b0e6930fc))

## [0.9.19](https://github.com/elee1766/jobshop/compare/v0.9.18...v0.9.19) (2026-11-09)


### Features

* **desk:** service-configured iframe tabs (JOB-151) ([#1104](https://github.com/elee1766/jobshop/issues/1104)) ([8a5a6ec](https://github.com/elee1766/jobshop/commit/8a5a6ec6f2ff90ea40504d96a7da601dad29e87b))

## [0.9.18](https://github.com/elee1766/jobshop/compare/v0.9.17...v0.9.18) (2026-11-09)


### Features

* **desk:** migrate Desk to React, Jotai, Wouter and Tailwind (JOB-150) ([#1097](https://github.com/elee1766/jobshop/issues/1097)) ([0fea2ef](https://github.com/elee1766/jobshop/commit/0fea2ef1907b056fd076a810572810c91ed14fdb))


### Bug fixes

* **packs/github:** linear slices say Part of and do not mark the issue Done ([#1098](https://github.com/elee1766/jobshop/issues/1098)) ([#1099](https://github.com/elee1766/jobshop/issues/1099)) ([254bf7d](https://github.com/elee1766/jobshop/commit/254bf7d80611f3b58dddf4a5e0677ece5fb7c3aa))

## [0.9.17](https://github.com/elee1766/jobshop/compare/v0.9.16...v0.9.17) (2026-11-09)


### Features

* **desk:** show waits as edges in the trace graph ([#1091](https://github.com/elee1766/jobshop/issues/1091)) ([#1095](https://github.com/elee1766/jobshop/issues/1095)) ([9a1efd3](https://github.com/elee1766/jobshop/commit/9a1efd3d84dcf52f260462c6787cf6971055ed7c))

## [0.9.16](https://github.com/elee1766/jobshop/compare/v0.9.15...v0.9.16) (2026-11-08)


### Performance

* **desk:** gzip static UI assets ([#1088](https://github.com/elee1766/jobshop/issues/1088)) ([#1093](https://github.com/elee1766/jobshop/issues/1093)) ([0957398](https://github.com/elee1766/jobshop/commit/0957398728d88b0eee1d13386b9a23a962e15d61))

## [0.9.15](https://github.com/elee1766/jobshop/compare/v0.9.14...v0.9.15) (2026-11-08)


### Bug fixes

* **redact:** keep numeric ACP usage counters in redacted JSON (JOB-160) ([#1089](https://github.com/elee1766/jobshop/issues/1089)) ([f7d7db4](https://github.com/elee1766/jobshop/commit/f7d7db48f9761f5531ed4dbb0ce3253b708be909))

## [0.9.14](https://github.com/elee1766/jobshop/compare/v0.9.13...v0.9.14) (2026-11-08)


### Bug fixes

* **store:** retry recall when the schema changes under it ([#1069](https://github.com/elee1766/jobshop/issues/1069)) ([#1078](https://github.com/elee1766/jobshop/issues/1078)) ([9843f45](https://github.com/elee1766/jobshop/commit/9843f459f06392d0231ec8c9d688540c4191e760))

## [0.9.13](https://github.com/elee1766/jobshop/compare/v0.9.12...v0.9.13) (2026-11-08)


### Features

* **control:** deliver messages as xml envelopes ([#1073](https://github.com/elee1766/jobshop/issues/1073)) ([#1075](https://github.com/elee1766/jobshop/issues/1075)) ([88bb96d](https://github.com/elee1766/jobshop/commit/88bb96df2fac0c7c37d21c1a166ebf377bc6780a))

## [0.9.12](https://github.com/elee1766/jobshop/compare/v0.9.11...v0.9.12) (2026-11-08)


### Bug fixes

* **control:** do not count cited learnings after the merge as recurrence ([#1061](https://github.com/elee1766/jobshop/issues/1061)) ([#1062](https://github.com/elee1766/jobshop/issues/1062)) ([6b2802d](https://github.com/elee1766/jobshop/commit/6b2802dbaaa1d2fd9e5aca42c888c3241bc50145))

## [0.9.11](https://github.com/elee1766/jobshop/compare/v0.9.10...v0.9.11) (2026-11-08)


### Features

* **desk:** alternate row backgrounds in repeated lists and tables (JOB-128) ([#1033](https://github.com/elee1766/jobshop/issues/1033)) ([74584e3](https://github.com/elee1766/jobshop/commit/74584e370728d99c0c1309ef549b03ddacce92d4))
* **desk:** render Markdown links in ticket and run titles (JOB-135) ([#1044](https://github.com/elee1766/jobshop/issues/1044)) ([73ff669](https://github.com/elee1766/jobshop/commit/73ff669d238f168f9da977db4d461522305408c2))

## [0.9.10](https://github.com/elee1766/jobshop/compare/v0.9.9...v0.9.10) (2026-11-08)


### Features

* **control:** title runs with the source issue or pr title (JOB-133) ([#1046](https://github.com/elee1766/jobshop/issues/1046)) ([a7ac59b](https://github.com/elee1766/jobshop/commit/a7ac59bc96aa676c597d939bbc8007f3329b5144))

## [0.9.9](https://github.com/elee1766/jobshop/compare/v0.9.8...v0.9.9) (2026-11-08)


### Features

* **desk:** reorganize learn into an overview with problem and attempted fix (JOB-127) ([#1036](https://github.com/elee1766/jobshop/issues/1036)) ([b1a99bd](https://github.com/elee1766/jobshop/commit/b1a99bd4a0438a5b2e3793452163391d554ccc34))


### Bug fixes

* **desk:** show issue and pr in labeled columns sized by the table, not the viewport (JOB-129) ([#1038](https://github.com/elee1766/jobshop/issues/1038)) ([471bbbe](https://github.com/elee1766/jobshop/commit/471bbbe671922f9c9ac0e41a81d164339f66b9c3))
* **packs/github:** post-merge ships on a green descendant of a red merge sha ([#1055](https://github.com/elee1766/jobshop/issues/1055)) ([#1056](https://github.com/elee1766/jobshop/issues/1056)) ([bedf14b](https://github.com/elee1766/jobshop/commit/bedf14b2e04046a4bc6cc21b2672acdb70bba068))
* **packs/github:** review-merge checks the fetched pr head merged with master ([#1053](https://github.com/elee1766/jobshop/issues/1053)) ([#1054](https://github.com/elee1766/jobshop/issues/1054)) ([e94072b](https://github.com/elee1766/jobshop/commit/e94072b6e04be4501629cfb5b9d2808d6a53a916))

## [0.9.8](https://github.com/elee1766/jobshop/compare/v0.9.7...v0.9.8) (2026-11-08)


### Features

* **desk:** align trace timeline, compact ticket cards and unify trace bars (JOB-126) ([#1047](https://github.com/elee1766/jobshop/issues/1047)) ([c4f9934](https://github.com/elee1766/jobshop/commit/c4f9934dd238a858a65c126031b32caed14e05a0))

## [0.9.7](https://github.com/elee1766/jobshop/compare/v0.9.6...v0.9.7) (2026-11-08)


### Features

* **desk:** acme-style scroll bars on chat transcripts (JOB-132) ([#1043](https://github.com/elee1766/jobshop/issues/1043)) ([7d04855](https://github.com/elee1766/jobshop/commit/7d04855b64a29a2302d1370a56e7f3289505c674))
* **desk:** keep waiting and in flight as home sections at every width (JOB-130) ([#1042](https://github.com/elee1766/jobshop/issues/1042)) ([af7bed9](https://github.com/elee1766/jobshop/commit/af7bed99fec4ff04cdd5e8abca069fa8e637e58d))


### Bug fixes

* **packs/github:** linear review-merge rechecks conflicts right before merging ([#1048](https://github.com/elee1766/jobshop/issues/1048)) ([#1049](https://github.com/elee1766/jobshop/issues/1049)) ([0481efc](https://github.com/elee1766/jobshop/commit/0481efc25633068d1846545f8e3051eae071f814))

## [0.9.6](https://github.com/elee1766/jobshop/compare/v0.9.5...v0.9.6) (2026-11-08)


### Features

* **desk:** compact labels for github pr and linear issue urls (JOB-125) ([#1030](https://github.com/elee1766/jobshop/issues/1030)) ([3258d3b](https://github.com/elee1766/jobshop/commit/3258d3bb209412f78c80b718bc27b7450ddc8b8b))


### Bug fixes

* **control:** back off a Linear identity that stops answering (JOB-118) ([#1039](https://github.com/elee1766/jobshop/issues/1039)) ([ce34caa](https://github.com/elee1766/jobshop/commit/ce34caa85da1b874ebbae25d13051cbac0c906df))
* **desk:** tighten spacing between consecutive chat tool calls (JOB-134) ([#1035](https://github.com/elee1766/jobshop/issues/1035)) ([a4e83c3](https://github.com/elee1766/jobshop/commit/a4e83c37ef7e67a941916525ab9947af6edce3e3))

## [0.9.5](https://github.com/elee1766/jobshop/compare/v0.9.4...v0.9.5) (2026-11-08)


### Features

* **desk:** link PRs a run's steps record in the in-flight table (JOB-131) ([#1032](https://github.com/elee1766/jobshop/issues/1032)) ([4fb6b43](https://github.com/elee1766/jobshop/commit/4fb6b43bac97abf84e9cc673a3ce9f693f621087))

## [0.9.4](https://github.com/elee1766/jobshop/compare/v0.9.3...v0.9.4) (2026-11-08)


### Bug fixes

* **control:** wait for journal index in TestLoadFallback/nojournal ([#1024](https://github.com/elee1766/jobshop/issues/1024)) ([#1025](https://github.com/elee1766/jobshop/issues/1025)) ([371528c](https://github.com/elee1766/jobshop/commit/371528c94cb6fcfee6e5ed2ca3a573df7783786e))

## [0.9.3](https://github.com/elee1766/jobshop/compare/v0.9.2...v0.9.3) (2026-11-08)


### Features

* **automation:** linear built-in authenticated by identities ([#1018](https://github.com/elee1766/jobshop/issues/1018)) ([0cac324](https://github.com/elee1766/jobshop/commit/0cac324e01baf639f29bc4ed0cd86cbf02439b67))

## [0.9.2](https://github.com/elee1766/jobshop/compare/v0.9.1...v0.9.2) (2026-11-08)


### Bug fixes

* **control:** resume --repin moves a run to the live callback manifest ([#1012](https://github.com/elee1766/jobshop/issues/1012)) ([#1016](https://github.com/elee1766/jobshop/issues/1016)) ([42d99da](https://github.com/elee1766/jobshop/commit/42d99da7a1579e7be3964dede5ecba76f3af2def))

## [0.9.1](https://github.com/elee1766/jobshop/compare/v0.9.0...v0.9.1) (2026-11-08)


### Bug fixes

* **packs/github:** planner checks for a finished run before run start ([#1010](https://github.com/elee1766/jobshop/issues/1010)) ([#1011](https://github.com/elee1766/jobshop/issues/1011)) ([30a4c73](https://github.com/elee1766/jobshop/commit/30a4c73efb11fc646e7f8051401813709fe8c5bf))

## [0.9.0](https://github.com/elee1766/jobshop/compare/v0.8.26...v0.9.0) (2026-11-08)


### ⚠ BREAKING CHANGES

* starlark-only self-dev packs, rename stall to scan ([#1005](https://github.com/elee1766/jobshop/issues/1005))

### Features

* starlark-only self-dev packs, rename stall to scan ([#1005](https://github.com/elee1766/jobshop/issues/1005)) ([91a954c](https://github.com/elee1766/jobshop/commit/91a954cd64e5c03b0d6af9a773b1c6f1af0d746f))


### Bug fixes

* packs test flake and nix vendorHash ([#1007](https://github.com/elee1766/jobshop/issues/1007)) ([c1b4eb3](https://github.com/elee1766/jobshop/commit/c1b4eb3ea3e7afa217bde97a678dbf5eec7671fa))

## [0.8.26](https://github.com/elee1766/jobshop/compare/v0.8.25...v0.8.26) (2026-11-08)


### Features

* native selfdev pack and Starlark script steps (JOB-124) ([#1001](https://github.com/elee1766/jobshop/issues/1001)) ([62dac68](https://github.com/elee1766/jobshop/commit/62dac68bb5aba37a5fd82b2bc5b0b1115b28d08b))

## [0.8.25](https://github.com/elee1766/jobshop/compare/v0.8.24...v0.8.25) (2026-11-07)


### Bug fixes

* **desk:** bootstrap history from invisible journal tails ([#999](https://github.com/elee1766/jobshop/issues/999)) ([5f60129](https://github.com/elee1766/jobshop/commit/5f601291457e10f96fba6e13e11716331757e2b6))

## [0.8.24](https://github.com/elee1766/jobshop/compare/v0.8.23...v0.8.24) (2026-11-07)


### Bug fixes

* **desk:** load history when the visible tail cannot scroll ([#997](https://github.com/elee1766/jobshop/issues/997)) ([6d02baa](https://github.com/elee1766/jobshop/commit/6d02baa094977c4cbb2e369ff89b1e07dbc1ccd9))

## [0.8.23](https://github.com/elee1766/jobshop/compare/v0.8.22...v0.8.23) (2026-11-07)


### Bug fixes

* **desk:** make chat delivery and history responsive ([#995](https://github.com/elee1766/jobshop/issues/995)) ([3783672](https://github.com/elee1766/jobshop/commit/3783672c6ae531de0b53bf441460a0a59ed4c83f))

## [0.8.22](https://github.com/elee1766/jobshop/compare/v0.8.21...v0.8.22) (2026-11-07)


### Features

* **control:** start session hosts in a systemd scope with the systemd driver ([#992](https://github.com/elee1766/jobshop/issues/992)) ([#993](https://github.com/elee1766/jobshop/issues/993)) ([e8e5c5d](https://github.com/elee1766/jobshop/commit/e8e5c5dcc170d1b5af66c1ce4de6c426642eb44f))

## [0.8.21](https://github.com/elee1766/jobshop/compare/v0.8.20...v0.8.21) (2026-11-07)


### Bug fixes

* **desk:** keep run reference links visible on mobile ([#990](https://github.com/elee1766/jobshop/issues/990)) ([861a031](https://github.com/elee1766/jobshop/commit/861a031b78daef9b2abf4b707cf0d1b224a2d73a))

## [0.8.20](https://github.com/elee1766/jobshop/compare/v0.8.19...v0.8.20) (2026-11-07)


### Features

* **desk:** add structured transcripts and live trace workspace ([#988](https://github.com/elee1766/jobshop/issues/988)) ([4897f41](https://github.com/elee1766/jobshop/commit/4897f41fc03a9b7df83bf6dd928ec4d0274d66c2))

## [0.8.19](https://github.com/elee1766/jobshop/compare/v0.8.18...v0.8.19) (2026-11-07)


### Features

* **config:** add CUE packs and Starlark automation ([#986](https://github.com/elee1766/jobshop/issues/986)) ([96726a7](https://github.com/elee1766/jobshop/commit/96726a7501e1609f242ca45689c666382bd7ed7e))

## [0.8.18](https://github.com/elee1766/jobshop/compare/v0.8.17...v0.8.18) (2026-11-07)


### Bug fixes

* **desk:** close and resolve managed chats ([#984](https://github.com/elee1766/jobshop/issues/984)) ([8bb1c9f](https://github.com/elee1766/jobshop/commit/8bb1c9fea562669c21de3369ab08d6f51799aa6b))

## [0.8.17](https://github.com/elee1766/jobshop/compare/v0.8.16...v0.8.17) (2026-11-07)


### Features

* **desk:** search trace tickets and resolve workflow PR references ([#982](https://github.com/elee1766/jobshop/issues/982)) ([b8b12e4](https://github.com/elee1766/jobshop/commit/b8b12e4146bd7d8e4293b9242e7a8ba56231ea4d))

## [0.8.16](https://github.com/elee1766/jobshop/compare/v0.8.15...v0.8.16) (2026-11-07)


### Features

* **config:** separate service settings from a root work pack ([#980](https://github.com/elee1766/jobshop/issues/980)) ([9c93277](https://github.com/elee1766/jobshop/commit/9c93277d5eb38342bafe5edc5b0571c6ed37c0a1))

## [0.8.15](https://github.com/elee1766/jobshop/compare/v0.8.14...v0.8.15) (2026-11-07)


### Bug fixes

* **desk:** keep home ticket identifiers in hover text ([#978](https://github.com/elee1766/jobshop/issues/978)) ([ddd41a7](https://github.com/elee1766/jobshop/commit/ddd41a79ff10e995e7e897104db74269a82f3e55))

## [0.8.14](https://github.com/elee1766/jobshop/compare/v0.8.13...v0.8.14) (2026-11-07)


### Bug fixes

* **desk:** link qualified GitHub PR references ([#976](https://github.com/elee1766/jobshop/issues/976)) ([0ea4841](https://github.com/elee1766/jobshop/commit/0ea48415a79945f20a19c7c3e299c6df681620f3))

## [0.8.13](https://github.com/elee1766/jobshop/compare/v0.8.12...v0.8.13) (2026-11-07)


### Features

* **desk:** improve trace exploration and unify compact controls ([#974](https://github.com/elee1766/jobshop/issues/974)) ([a8ac0cc](https://github.com/elee1766/jobshop/commit/a8ac0cc683c9015b8956478a96e20952e56b8b33))

## [0.8.12](https://github.com/elee1766/jobshop/compare/v0.8.11...v0.8.12) (2026-11-07)


### Bug fixes

* **desk:** align compact attachment actions ([#972](https://github.com/elee1766/jobshop/issues/972)) ([fddc743](https://github.com/elee1766/jobshop/commit/fddc743f859b85f273622984e31a9e08ffb81764))

## [0.8.11](https://github.com/elee1766/jobshop/compare/v0.8.10...v0.8.11) (2026-11-07)


### Bug fixes

* **desk:** simplify chat recipient and composer ([#970](https://github.com/elee1766/jobshop/issues/970)) ([72f5e3a](https://github.com/elee1766/jobshop/commit/72f5e3a63ef9caf0bf30c76735bab3b481bd979c))

## [0.8.10](https://github.com/elee1766/jobshop/compare/v0.8.9...v0.8.10) (2026-11-07)


### Features

* **desk:** send native attachments and render received images ([#968](https://github.com/elee1766/jobshop/issues/968)) ([dd6ce6a](https://github.com/elee1766/jobshop/commit/dd6ce6a72f979f5fc810e5e6a60d04b83a792c52))

## [0.8.9](https://github.com/elee1766/jobshop/compare/v0.8.8...v0.8.9) (2026-11-07)


### Bug fixes

* **desk:** restore ticket graphs and clarify chat navigation ([#966](https://github.com/elee1766/jobshop/issues/966)) ([d625792](https://github.com/elee1766/jobshop/commit/d625792324c798e242d92aa4e85fc37daccdabb8))

## [0.8.8](https://github.com/elee1766/jobshop/compare/v0.8.7...v0.8.8) (2026-11-07)


### Bug fixes

* **desk:** anchor New chat naming below its button ([#964](https://github.com/elee1766/jobshop/issues/964)) ([47ea185](https://github.com/elee1766/jobshop/commit/47ea185c333ef67cfafb6cdbb88a119320cebae3))

## [0.8.7](https://github.com/elee1766/jobshop/compare/v0.8.6...v0.8.7) (2026-11-07)


### Bug fixes

* **desk:** restore clickable ticket traces ([#962](https://github.com/elee1766/jobshop/issues/962)) ([ebcd839](https://github.com/elee1766/jobshop/commit/ebcd8391cda68b086247e29e91ffe904f2a3ed5d))

## [0.8.6](https://github.com/elee1766/jobshop/compare/v0.8.5...v0.8.6) (2026-11-07)


### Bug fixes

* **desk:** use a vertical archive table and hide scrollbar chrome ([#960](https://github.com/elee1766/jobshop/issues/960)) ([092dc13](https://github.com/elee1766/jobshop/commit/092dc13109c6e1b9801725b4347446c88f6d6d92))

## [0.8.5](https://github.com/elee1766/jobshop/compare/v0.8.4...v0.8.5) (2026-11-07)


### Bug fixes

* **control:** include sessions beyond the default store page ([#957](https://github.com/elee1766/jobshop/issues/957)) ([4200aef](https://github.com/elee1766/jobshop/commit/4200aef7686820768c1610c6aeaf93fb72fc111c))

## [0.8.4](https://github.com/elee1766/jobshop/compare/v0.8.3...v0.8.4) (2026-11-07)


### Features

* **desk:** replace plugins with first-party live UI and JS client ([40ca969](https://github.com/elee1766/jobshop/commit/40ca9698312215767e4fff0f401a3309b1dbd18b))

## [0.8.3](https://github.com/elee1766/jobshop/compare/v0.8.2...v0.8.3) (2026-11-07)


### Bug fixes

* **control:** send a resumed step to its pool when the parking session is busy (JOB-120) ([#952](https://github.com/elee1766/jobshop/issues/952)) ([e72eb7e](https://github.com/elee1766/jobshop/commit/e72eb7e2a823601d4ae907c27880b910a6fa4a65))
* **packs/github:** ci-fix searches for an existing fix by failing test name ([#951](https://github.com/elee1766/jobshop/issues/951)) ([#953](https://github.com/elee1766/jobshop/issues/953)) ([a86ad92](https://github.com/elee1766/jobshop/commit/a86ad92f25365866974f2a6f45d7a8f31a96db09))
* **packs/github:** linear implement re-reads the issue before the first push ([#949](https://github.com/elee1766/jobshop/issues/949)) ([#950](https://github.com/elee1766/jobshop/issues/950)) ([dab2da3](https://github.com/elee1766/jobshop/commit/dab2da36d95445d99446a2ff4aa2b11729d317f5))

## [0.8.2](https://github.com/elee1766/jobshop/compare/v0.8.1...v0.8.2) (2026-11-07)


### Features

* **control:** session cgroups as systemd scopes ([#944](https://github.com/elee1766/jobshop/issues/944)) ([#946](https://github.com/elee1766/jobshop/issues/946)) ([5923536](https://github.com/elee1766/jobshop/commit/5923536f38f0dd1c4d9621f43a6a556ca267f6cb))

## [0.8.1](https://github.com/elee1766/jobshop/compare/v0.8.0...v0.8.1) (2026-11-07)


### Features

* **cli:** note when linear create lands outside intake states (JOB-121) ([#945](https://github.com/elee1766/jobshop/issues/945)) ([9e7c209](https://github.com/elee1766/jobshop/commit/9e7c209499e2a83d6091ddd236204dc480ebfbca))

## [0.8.0](https://github.com/elee1766/jobshop/compare/v0.7.7...v0.8.0) (2026-11-06)


### ⚠ BREAKING CHANGES

* **control:** worker questions and run escalations are no longer posted on the Linear issue by default. Instances that want the #293 behavior must set `linear: {ask_on_issue: true}`.

### Features

* **control:** make linear asks on the issue opt-in, off by default (JOB-114) ([#937](https://github.com/elee1766/jobshop/issues/937)) ([b7133df](https://github.com/elee1766/jobshop/commit/b7133df876e353645abeb626ad5a8fced2acf560))

## [0.7.7](https://github.com/elee1766/jobshop/compare/v0.7.6...v0.7.7) (2026-11-06)


### Features

* **cli:** send parsed gh write arguments in the guard event (JOB-113) ([#938](https://github.com/elee1766/jobshop/issues/938)) ([4646273](https://github.com/elee1766/jobshop/commit/4646273d244a1d3ade6941ce1299bf685b2bb406))

## [0.7.6](https://github.com/elee1766/jobshop/compare/v0.7.5...v0.7.6) (2026-11-06)


### Features

* **control:** session close ends a session now and frees its slot (JOB-111) ([#934](https://github.com/elee1766/jobshop/issues/934)) ([9244864](https://github.com/elee1766/jobshop/commit/924486430c96422f654aef70469652f36c6fd88b))

## [0.7.5](https://github.com/elee1766/jobshop/compare/v0.7.4...v0.7.5) (2026-11-06)


### Bug fixes

* **control:** run trigger checks outside the tick (JOB-109) ([#932](https://github.com/elee1766/jobshop/issues/932)) ([e3b5f82](https://github.com/elee1766/jobshop/commit/e3b5f8289b79d206900c87e9ac71b17546994f43))

## [0.7.4](https://github.com/elee1766/jobshop/compare/v0.7.3...v0.7.4) (2026-11-06)


### Bug fixes

* **control:** feed activity from per-resource endpoints for App tokens (JOB-108) ([#930](https://github.com/elee1766/jobshop/issues/930)) ([f7a6e9e](https://github.com/elee1766/jobshop/commit/f7a6e9e88e7a80e8cefb10e2e1761f6eb928d44e))

## [0.7.3](https://github.com/elee1766/jobshop/compare/v0.7.2...v0.7.3) (2026-11-06)


### Bug fixes

* **packs/github:** linear implement carries on after an assign read-back failure ([#926](https://github.com/elee1766/jobshop/issues/926)) ([#927](https://github.com/elee1766/jobshop/issues/927)) ([6ae8658](https://github.com/elee1766/jobshop/commit/6ae86584283c2795080dce2969d84d33fd66ba4f))

## [0.7.2](https://github.com/elee1766/jobshop/compare/v0.7.1...v0.7.2) (2026-11-06)


### Bug fixes

* **control:** wait for the escalation ticket in TestRequestChanges ([#923](https://github.com/elee1766/jobshop/issues/923)) ([#924](https://github.com/elee1766/jobshop/issues/924)) ([cc36b21](https://github.com/elee1766/jobshop/commit/cc36b212de10832c6d411751ea4fb9a435842bf9))

## [0.7.1](https://github.com/elee1766/jobshop/compare/v0.7.0...v0.7.1) (2026-11-06)


### Features

* **telemetry:** set instance and resource attributes on every signal (JOB-106) ([#917](https://github.com/elee1766/jobshop/issues/917)) ([2cc4b5c](https://github.com/elee1766/jobshop/commit/2cc4b5c5ac4e93ba10c4e044fed4a339e75d9278))

## [0.7.0](https://github.com/elee1766/jobshop/compare/v0.6.20...v0.7.0) (2026-11-06)


### ⚠ BREAKING CHANGES

* **control:** `jobshop report <state> -q` now needs `--context` (two or more lines); the CLI refuses a bare question.

### Features

* **control:** questions carry context and suggested options, desk answers in one click (JOB-101) ([#916](https://github.com/elee1766/jobshop/issues/916)) ([feaebb1](https://github.com/elee1766/jobshop/commit/feaebb17c525ad74828cee06f73d3e572beec8e1))

## [0.6.20](https://github.com/elee1766/jobshop/compare/v0.6.19...v0.6.20) (2026-11-06)


### Features

* **telemetry:** child spans for tick steps, outbound http, subprocesses, store and reload ([#914](https://github.com/elee1766/jobshop/issues/914)) ([4657df2](https://github.com/elee1766/jobshop/commit/4657df2f62c7162b93d36f6df310b27790470d19))

## [0.6.19](https://github.com/elee1766/jobshop/compare/v0.6.18...v0.6.19) (2026-11-06)


### Features

* **control:** request_changes step outcome for reviewer to worker handoff (JOB-98) ([#912](https://github.com/elee1766/jobshop/issues/912)) ([38fe76e](https://github.com/elee1766/jobshop/commit/38fe76ef415094321854ec47ecdf425316e790e6))

## [0.6.18](https://github.com/elee1766/jobshop/compare/v0.6.17...v0.6.18) (2026-11-06)


### Bug fixes

* **control:** share and parallelize reload preflight, longer reload deadline (JOB-102) ([#910](https://github.com/elee1766/jobshop/issues/910)) ([bab2a8b](https://github.com/elee1766/jobshop/commit/bab2a8b266522b0a6cdb0d899d7c04f7dd8786fe))

## [0.6.17](https://github.com/elee1766/jobshop/compare/v0.6.16...v0.6.17) (2026-11-06)


### Bug fixes

* **control:** reject free-text resolutions on step tickets (JOB-92) ([#892](https://github.com/elee1766/jobshop/issues/892)) ([f2ef3d1](https://github.com/elee1766/jobshop/commit/f2ef3d1cb122caf580ba6c6553272d7d726f792c))
* **nix:** keep jobshop.slice on home-manager switch (JOB-96) ([#907](https://github.com/elee1766/jobshop/issues/907)) ([98d0eec](https://github.com/elee1766/jobshop/commit/98d0eecc4b7ee476d87bb0f802fdc6e0c5343bd2))

## [0.6.16](https://github.com/elee1766/jobshop/compare/v0.6.15...v0.6.16) (2026-11-06)


### Features

* **control:** configurable run key prefix for stall triggers (JOB-95) ([#903](https://github.com/elee1766/jobshop/issues/903)) ([b33128a](https://github.com/elee1766/jobshop/commit/b33128a24078866e6a73c10726bc42b3a530aca9))

## [0.6.15](https://github.com/elee1766/jobshop/compare/v0.6.14...v0.6.15) (2026-11-06)


### Bug fixes

* **control:** linear_issue_no_run grace defaults to off ([#901](https://github.com/elee1766/jobshop/issues/901)) ([6183309](https://github.com/elee1766/jobshop/commit/61833095f24900c3a366ffc96e0350b6bc70a3de))

## [0.6.14](https://github.com/elee1766/jobshop/compare/v0.6.13...v0.6.14) (2026-11-06)


### Features

* **linear:** answer and close agent sessions; self-assign may land as delegate ([#898](https://github.com/elee1766/jobshop/issues/898)) ([008fed8](https://github.com/elee1766/jobshop/commit/008fed81006b00673b272499377b4e45ed9a8766))

## [0.6.13](https://github.com/elee1766/jobshop/compare/v0.6.12...v0.6.13) (2026-11-06)


### Features

* **control:** reserve cpu for the controller with a sessions cgroup (JOB-91) ([#894](https://github.com/elee1766/jobshop/issues/894)) ([deb0b18](https://github.com/elee1766/jobshop/commit/deb0b180d675372331da2eb64509763b96d707ca))

## [0.6.12](https://github.com/elee1766/jobshop/compare/v0.6.11...v0.6.12) (2026-11-06)


### Features

* **desk:** replaceable nav slot with placements and api.views() (JOB-86) ([#888](https://github.com/elee1766/jobshop/issues/888)) ([60ccf3d](https://github.com/elee1766/jobshop/commit/60ccf3d388348384c71a78c198477383b229ba79))

## [0.6.11](https://github.com/elee1766/jobshop/compare/v0.6.10...v0.6.11) (2026-11-06)


### Features

* **control:** configurable max_open for stall triggers (JOB-93) ([#891](https://github.com/elee1766/jobshop/issues/891)) ([266440b](https://github.com/elee1766/jobshop/commit/266440b1ecaa4b5b0f0a4bbfe7dacd0c30b5bc96))

## [0.6.10](https://github.com/elee1766/jobshop/compare/v0.6.9...v0.6.10) (2026-11-06)


### Features

* **hooks:** url guardrail hooks and configurable retry for url hooks ([#887](https://github.com/elee1766/jobshop/issues/887)) ([30a711a](https://github.com/elee1766/jobshop/commit/30a711aac26f54c8fe400c4af6267a921abb2951))

## [0.6.9](https://github.com/elee1766/jobshop/compare/v0.6.8...v0.6.9) (2026-11-06)


### Bug fixes

* **nix:** config repo sync reloads when HEAD differs from last-good (JOB-90) ([#886](https://github.com/elee1766/jobshop/issues/886)) ([d15d266](https://github.com/elee1766/jobshop/commit/d15d2663fdf7e812967c17177a97f8c5acfd215b))

## [0.6.8](https://github.com/elee1766/jobshop/compare/v0.6.7...v0.6.8) (2026-11-06)


### Features

* **desk:** --favicon replaces the tab icon ([#878](https://github.com/elee1766/jobshop/issues/878)) ([a331035](https://github.com/elee1766/jobshop/commit/a3310350451873e03e966eeab857b993a8c258ab))
* **desk:** app slot so a plugin can replace the whole frame (JOB-85) ([#881](https://github.com/elee1766/jobshop/issues/881)) ([ec1e8e2](https://github.com/elee1766/jobshop/commit/ec1e8e280f9ec567f5d6dc277cf293f744e19bb6))
* **desk:** label tool calls by intent and target; sessions report their agent ([#883](https://github.com/elee1766/jobshop/issues/883)) ([a19a480](https://github.com/elee1766/jobshop/commit/a19a480b34d37271e069b495235a22542d3739dc))
* **desk:** session console with tabs at the bottom; model in the chat footer ([#882](https://github.com/elee1766/jobshop/issues/882)) ([8b4af2c](https://github.com/elee1766/jobshop/commit/8b4af2c25f55a95bb4c0eaedbb8b63cb7017e532))


### Bug fixes

* **desk:** compact session chip; name moves to the tooltip ([#879](https://github.com/elee1766/jobshop/issues/879)) ([91890c9](https://github.com/elee1766/jobshop/commit/91890c99404e56360755f7399d472cf2fe88f300))
* **packs/github:** prefix the dev_pool default per instance ([#880](https://github.com/elee1766/jobshop/issues/880)) ([#885](https://github.com/elee1766/jobshop/issues/885)) ([3c78218](https://github.com/elee1766/jobshop/commit/3c78218d3d8e83a19425184b4c7517d0c300b09b))

## [0.6.7](https://github.com/elee1766/jobshop/compare/v0.6.6...v0.6.7) (2026-11-06)


### Features

* **desk:** plugin-defined slots to extend existing pages (JOB-87) ([#875](https://github.com/elee1766/jobshop/issues/875)) ([9eb3ac3](https://github.com/elee1766/jobshop/commit/9eb3ac3eb7b43efb68061b3a466d450c200498c1))


### Bug fixes

* **identity:** sessions renew a Linear token Linear refused ([#866](https://github.com/elee1766/jobshop/issues/866)) ([#876](https://github.com/elee1766/jobshop/issues/876)) ([d3aa5fd](https://github.com/elee1766/jobshop/commit/d3aa5fd69912f17de801e87d1b442287688b7e33))

## [0.6.6](https://github.com/elee1766/jobshop/compare/v0.6.5...v0.6.6) (2026-11-06)


### Bug fixes

* **control:** match github.checks workflow= case-insensitively and by file stem (JOB-88) ([#873](https://github.com/elee1766/jobshop/issues/873)) ([b48961e](https://github.com/elee1766/jobshop/commit/b48961ec853262dc493ccee927d78fc82f8a44a2))

## [0.6.5](https://github.com/elee1766/jobshop/compare/v0.6.4...v0.6.5) (2026-11-06)


### Bug fixes

* **linear:** renew a revoked app token on 401; me self-assigns instead of delegating ([#871](https://github.com/elee1766/jobshop/issues/871)) ([12b7c57](https://github.com/elee1766/jobshop/commit/12b7c579ae3c19159c8ac3063e4dacc106b65dce))

## [0.6.4](https://github.com/elee1766/jobshop/compare/v0.6.3...v0.6.4) (2026-11-06)


### Bug fixes

* **desk:** hide thinking in chat; a session/load replay is not new output ([#867](https://github.com/elee1766/jobshop/issues/867)) ([6f53661](https://github.com/elee1766/jobshop/commit/6f5366150d039824ab0536d23d06692316da3866))

## [0.6.3](https://github.com/elee1766/jobshop/compare/v0.6.2...v0.6.3) (2026-11-06)


### Features

* **config:** sandbox and isolation profiles by name or label (JOB-83) ([#862](https://github.com/elee1766/jobshop/issues/862)) ([24e0fe9](https://github.com/elee1766/jobshop/commit/24e0fe93ee2312c1cb6a9e6bea56dc46f0621002))

## [0.6.2](https://github.com/elee1766/jobshop/compare/v0.6.1...v0.6.2) (2026-11-06)


### Bug fixes

* **packs/github:** release-merge waits on the ci workflow, dev tickets name the dev pool ([#861](https://github.com/elee1766/jobshop/issues/861)) ([#863](https://github.com/elee1766/jobshop/issues/863)) ([5a181b2](https://github.com/elee1766/jobshop/commit/5a181b2b0ff92581f2fa29a09c695c867f09868d))

## [0.6.1](https://github.com/elee1766/jobshop/compare/v0.6.0...v0.6.1) (2026-11-06)


### Features

* **linear:** linear assign, app tokens take issues as delegate; jobshop help ([#856](https://github.com/elee1766/jobshop/issues/856)) ([1932895](https://github.com/elee1766/jobshop/commit/1932895c69077b528e45f90a89b624932ee5c60f))

## [0.6.0](https://github.com/elee1766/jobshop/compare/v0.5.2...v0.6.0) (2026-11-06)


### ⚠ BREAKING CHANGES

* **nix:** sandbox.enable only puts bubblewrap on PATH ([#853](https://github.com/elee1766/jobshop/issues/853))

### Bug fixes

* **github:** agents file Linear issues in Todo so intake picks them up ([#851](https://github.com/elee1766/jobshop/issues/851)) ([ab587e2](https://github.com/elee1766/jobshop/commit/ab587e266e42c2f9e0fa79758e7e7ef1386523f6))


### Refactors

* **nix:** sandbox.enable only puts bubblewrap on PATH ([#853](https://github.com/elee1766/jobshop/issues/853)) ([a60f495](https://github.com/elee1766/jobshop/commit/a60f4952c14b4333e24d4a41ba0f9c76468ff006))

## [0.5.2](https://github.com/elee1766/jobshop/compare/v0.5.1...v0.5.2) (2026-11-06)


### Features

* **desk:** pool labels and a pools view grouped by instance (JOB-81) ([#850](https://github.com/elee1766/jobshop/issues/850)) ([251ecff](https://github.com/elee1766/jobshop/commit/251ecff296f0144bc89381f57143e08b8b817d53))

## [0.5.1](https://github.com/elee1766/jobshop/compare/v0.5.0...v0.5.1) (2026-11-06)


### Features

* **desk:** remove the built-in artifacts view (JOB-80) ([#848](https://github.com/elee1766/jobshop/issues/848)) ([6a55767](https://github.com/elee1766/jobshop/commit/6a5576730e56bc09659cabb1ba486871d3e381c9))

## [0.5.0](https://github.com/elee1766/jobshop/compare/v0.4.4...v0.5.0) (2026-11-06)


### ⚠ BREAKING CHANGES

* **nix:** hosts that set `services.jobshop.selfDeploy` or `workspaces.<name>.selfDeploy` fail evaluation; deploy from the host config and set `followInstalled = true`.

### Refactors

* **nix:** move self-deploy out of the jobshop module (JOB-74) ([#844](https://github.com/elee1766/jobshop/issues/844)) ([2c288ef](https://github.com/elee1766/jobshop/commit/2c288efe39a7eb63cda85d5e8a144db0b2906e9e))

## [0.4.4](https://github.com/elee1766/jobshop/compare/v0.4.3...v0.4.4) (2026-11-06)


### Features

* **nix:** workspace followInstalled holds live packs at the installed binary ([#840](https://github.com/elee1766/jobshop/issues/840)) ([e3a26e8](https://github.com/elee1766/jobshop/commit/e3a26e8bc23c04fb2d097a84c5e8181e172f729c))

## [0.4.3](https://github.com/elee1766/jobshop/compare/v0.4.2...v0.4.3) (2026-11-06)


### Features

* **control:** workflow= for github.checks waits, cancelled PR checks are not red (JOB-75) ([#841](https://github.com/elee1766/jobshop/issues/841)) ([d606f9f](https://github.com/elee1766/jobshop/commit/d606f9f4790b52aa22046af98cd4ae2c5d474a11))

## [0.4.2](https://github.com/elee1766/jobshop/compare/v0.4.1...v0.4.2) (2026-11-06)


### Features

* **control:** on: and fallback: for stall triggers (JOB-72) ([#839](https://github.com/elee1766/jobshop/issues/839)) ([e7083d2](https://github.com/elee1766/jobshop/commit/e7083d2e7e288213d7c7fb519f829316fd38c775))
* **linear:** agents assign themselves when they take an issue ([#836](https://github.com/elee1766/jobshop/issues/836)) ([d05f2cb](https://github.com/elee1766/jobshop/commit/d05f2cb49942cc929777e28fbc2197debd94163e))


### Bug fixes

* **control:** checks waits on a commit ignore cancelled and skipped runs ([#831](https://github.com/elee1766/jobshop/issues/831)) ([#837](https://github.com/elee1766/jobshop/issues/837)) ([615742a](https://github.com/elee1766/jobshop/commit/615742a583ea9da892c63e01d1aaf48202df124d))

## [0.4.1](https://github.com/elee1766/jobshop/compare/v0.4.0...v0.4.1) (2026-11-06)


### Features

* **deploy:** start self-deploy on ci success event ([#826](https://github.com/elee1766/jobshop/issues/826)) ([#834](https://github.com/elee1766/jobshop/issues/834)) ([ceec294](https://github.com/elee1766/jobshop/commit/ceec2945cd565c7e506d839c6df56f2de2bce7e2))

## [0.4.0](https://github.com/elee1766/jobshop/compare/v0.3.7...v0.4.0) (2026-11-06)


### ⚠ BREAKING CHANGES

* **store:** store timestamps in nanoseconds (JOB-58) ([#821](https://github.com/elee1766/jobshop/issues/821))

### Features

* **control:** event triggers with poll fallback and a command action (JOB-62) ([#828](https://github.com/elee1766/jobshop/issues/828)) ([1374500](https://github.com/elee1766/jobshop/commit/1374500176ab28b6a50b692fa0b090d0f0317092))
* **control:** fall back to a new ACP session on unknown session id (JOB-65) ([#820](https://github.com/elee1766/jobshop/issues/820)) ([bddb7d8](https://github.com/elee1766/jobshop/commit/bddb7d855b9fe15e653d0320ad19be0ed2557a0a))
* **control:** probe the agent shell PATH before spawning a host (JOB-67) ([#819](https://github.com/elee1766/jobshop/issues/819)) ([cc0a5a2](https://github.com/elee1766/jobshop/commit/cc0a5a24b64fdf28eaff42ddd4456b984e9dff69))
* **control:** run hooks, prompt rules, desk exec, triggers and command steps through proc.Start ([#810](https://github.com/elee1766/jobshop/issues/810)) ([#823](https://github.com/elee1766/jobshop/issues/823)) ([2e662ca](https://github.com/elee1766/jobshop/commit/2e662ca3f4dd1c43ca75acf6d83a7544d96ee3c2))
* **control:** run start refuses an ineligible linear issue without --force (JOB-69) ([#816](https://github.com/elee1766/jobshop/issues/816)) ([ee42085](https://github.com/elee1766/jobshop/commit/ee420851ad4ed84403f6752477da2d91866a8cee))
* **desk:** pending state for attention item actions (JOB-60) ([#807](https://github.com/elee1766/jobshop/issues/807)) ([dc25187](https://github.com/elee1766/jobshop/commit/dc25187d6c8779becdef5fbcf72c70c3d96ef37e))
* **ids:** configurable ticket id generators (JOB-57) ([#824](https://github.com/elee1766/jobshop/issues/824)) ([fab3ff1](https://github.com/elee1766/jobshop/commit/fab3ff12145adb87c40087fc77691d8ed93ddf68))
* **packs/github:** route implement steps to dev-sonnet or dev with retry escalation (JOB-59) ([#814](https://github.com/elee1766/jobshop/issues/814)) ([fab4b68](https://github.com/elee1766/jobshop/commit/fab4b683bb3bc1ae132302968666c12e323d306d))
* **packs:** stall pool with stall_model and stall_effort vars ([#785](https://github.com/elee1766/jobshop/issues/785)) ([87f0545](https://github.com/elee1766/jobshop/commit/87f054588bb393a6142fbdd1a4ffa9b0ca54cf2f))
* **store:** store timestamps in nanoseconds (JOB-58) ([#821](https://github.com/elee1766/jobshop/issues/821)) ([a4485de](https://github.com/elee1766/jobshop/commit/a4485de6bd3140b1635ff3b8adf55a550ea14186))


### Bug fixes

* **control:** back off on provider network errors instead of crashing (JOB-66) ([#809](https://github.com/elee1766/jobshop/issues/809)) ([787ae09](https://github.com/elee1766/jobshop/commit/787ae09c63a9668ede931315afd85c77695fd566))
* **control:** keep idle sessions with background jobs, refuse release with unpushed commits (JOB-70) ([#813](https://github.com/elee1766/jobshop/issues/813)) ([bd466ad](https://github.com/elee1766/jobshop/commit/bd466ad3c9e24ada8899303bfe48260b488c51ab))
* **linear:** treat open stated dependencies as intake blockers (JOB-68) ([#815](https://github.com/elee1766/jobshop/issues/815)) ([f6f3372](https://github.com/elee1766/jobshop/commit/f6f3372f6b0dd3ebc0f5983a9f57e848fcd1987f))

## [0.3.7](https://github.com/elee1766/jobshop/compare/v0.3.6...v0.3.7) (2026-11-06)


### Features

* **desk:** link Linear issues on runs, tickets and attention rows ([#784](https://github.com/elee1766/jobshop/issues/784)) ([b3f263c](https://github.com/elee1766/jobshop/commit/b3f263c4de05a7cef97179ddc2338e1938194c2d))


### Bug fixes

* **ingest:** prune finished inbox records in batches, default 7d (JOB-63) ([#806](https://github.com/elee1766/jobshop/issues/806)) ([9c97c50](https://github.com/elee1766/jobshop/commit/9c97c50573541b4f6152f08a08c35efc3d984a74))


### Performance

* **store:** index records by state and created_at for the inbox backlog count (JOB-61) ([#804](https://github.com/elee1766/jobshop/issues/804)) ([7841352](https://github.com/elee1766/jobshop/commit/7841352eea8ab6f0efc3c90be6e7e55b51027660))

## [0.3.6](https://github.com/elee1766/jobshop/compare/v0.3.5...v0.3.6) (2026-11-06)


### Bug fixes

* **control:** check only mount sources under a sandbox, bump acphost to v0.15.0 (JOB-53) ([#801](https://github.com/elee1766/jobshop/issues/801)) ([7ecb4f6](https://github.com/elee1766/jobshop/commit/7ecb4f6f312f7252a0bba4e09e188c4176406972))

## [0.3.5](https://github.com/elee1766/jobshop/compare/v0.3.4...v0.3.5) (2026-11-06)


### Bug fixes

* **rpc:** use acphost sandbox/userns/cgroup packages instead of root aliases ([#793](https://github.com/elee1766/jobshop/issues/793)) ([#794](https://github.com/elee1766/jobshop/issues/794)) ([83e34da](https://github.com/elee1766/jobshop/commit/83e34dadbf27c186247bf75a41001b13b2c21cb0))

## [0.3.4](https://github.com/elee1766/jobshop/compare/v0.3.3...v0.3.4) (2026-11-06)


### Bug fixes

* **control:** isolation tests run on dev machines; oom at startup ends the session ([#789](https://github.com/elee1766/jobshop/issues/789)) ([31e9b74](https://github.com/elee1766/jobshop/commit/31e9b7429022e3a778a52a70dfbec9217408ecdf))
* **control:** wait for escalation ticket in TestAutoStepFailureEscalates ([#786](https://github.com/elee1766/jobshop/issues/786)) ([#787](https://github.com/elee1766/jobshop/issues/787)) ([5955be3](https://github.com/elee1766/jobshop/commit/5955be31f2f3adaa24a96030f289c82f13bc48ab))

## [0.3.3](https://github.com/elee1766/jobshop/compare/v0.3.2...v0.3.3) (2026-11-06)


### Features

* **control:** question chats answer, follow the worker and close when settled (JOB-52) ([#779](https://github.com/elee1766/jobshop/issues/779)) ([b3e772c](https://github.com/elee1766/jobshop/commit/b3e772c3826cf2d7a6cb55f9a4957965a59b31e8))
* **sandbox:** overlay mounts merging layer dirs per target (JOB-55) ([#782](https://github.com/elee1766/jobshop/issues/782)) ([0dbfbcb](https://github.com/elee1766/jobshop/commit/0dbfbcb9675c7efb1affb635501127c14e720c71))


### Bug fixes

* **nix:** put which, awk, ps and friends back on the agent shell PATH ([#780](https://github.com/elee1766/jobshop/issues/780)) ([#781](https://github.com/elee1766/jobshop/issues/781)) ([870ee15](https://github.com/elee1766/jobshop/commit/870ee15255509ebed12ee2d86614e1fdab96e16a))

## [0.3.2](https://github.com/elee1766/jobshop/compare/v0.3.1...v0.3.2) (2026-11-06)


### Features

* **control:** read-only sandbox guidance mounts (JOB-51) ([#773](https://github.com/elee1766/jobshop/issues/773)) ([3599edb](https://github.com/elee1766/jobshop/commit/3599edb8403579875677473407effc0e2886777a))
* **desk:** show the working session on in-progress cards and traces (JOB-54) ([#777](https://github.com/elee1766/jobshop/issues/777)) ([46ceb02](https://github.com/elee1766/jobshop/commit/46ceb029bd7ca36061fa1a28c82e477c144e7676))
* **packs:** refinery_model and refinery_effort vars ([#775](https://github.com/elee1766/jobshop/issues/775)) ([398e866](https://github.com/elee1766/jobshop/commit/398e8668c1e96059d8277c7bcc4a32a6632825b5))


### Bug fixes

* **nix:** self-deploy reconcile writes the full green sha ([#772](https://github.com/elee1766/jobshop/issues/772)) ([15c4670](https://github.com/elee1766/jobshop/commit/15c4670c7e7a8e63e4d27e5a670f355c9aa21ebc))

## [0.3.1](https://github.com/elee1766/jobshop/compare/v0.3.0...v0.3.1) (2026-11-06)


### Features

* **cli:** log level and format flags, context log ids, quiet tests (JOB-49) ([#769](https://github.com/elee1766/jobshop/issues/769)) ([371a8c6](https://github.com/elee1766/jobshop/commit/371a8c6546f5a2e3bd77fa9f13e693f1cac6ee95))

## [0.3.0](https://github.com/elee1766/jobshop/compare/v0.2.5...v0.3.0) (2026-11-06)


### ⚠ BREAKING CHANGES

* **gateway:** remove Matrix and Discord gateways, keep A2A and Desk ([#766](https://github.com/elee1766/jobshop/issues/766))

### Features

* **gateway:** remove Matrix and Discord gateways, keep A2A and Desk ([#766](https://github.com/elee1766/jobshop/issues/766)) ([6146655](https://github.com/elee1766/jobshop/commit/6146655dc9d4310434b04cac9f3b14afc70786e4))

## [0.2.5](https://github.com/elee1766/jobshop/compare/v0.2.4...v0.2.5) (2026-11-06)


### Bug fixes

* **packs/github:** release-merge waits for a running release workflow ([#764](https://github.com/elee1766/jobshop/issues/764)) ([3ee42ce](https://github.com/elee1766/jobshop/commit/3ee42ce1b6b8e6a5ff260659b9b13270e51d911e))

## [0.2.4](https://github.com/elee1766/jobshop/compare/v0.2.3...v0.2.4) (2026-11-06)


### Features

* **packs/github:** hand cross-repo prs to the owning instance's pr-review (JOB-33) ([#760](https://github.com/elee1766/jobshop/issues/760)) ([16efd81](https://github.com/elee1766/jobshop/commit/16efd8111265abf686e22d4c4179a81a0370bb36))


### Bug fixes

* **control:** wait for both step writes in TestAutoStepHTTPRetryAfter ([#757](https://github.com/elee1766/jobshop/issues/757)) ([#758](https://github.com/elee1766/jobshop/issues/758)) ([ed1651f](https://github.com/elee1766/jobshop/commit/ed1651f27f43c0b2c0514828db8e8d72d85bf611))
* **store:** race storetest cases, postgres reads read committed (JOB-38) ([#754](https://github.com/elee1766/jobshop/issues/754)) ([a27348d](https://github.com/elee1766/jobshop/commit/a27348d96b1a4f9e7d5f32ce84ddfe1b82c11c9c))


### Performance

* **control:** list closed sessions from saved state, scan orphans in the pass (JOB-32) ([#747](https://github.com/elee1766/jobshop/issues/747)) ([698a31b](https://github.com/elee1766/jobshop/commit/698a31b81aaa0d501352484815f11fd6577f468e))

## [0.2.3](https://github.com/elee1766/jobshop/compare/v0.2.2...v0.2.3) (2026-11-06)


### Bug fixes

* **control:** clear a wait and add its comment in one transaction (JOB-39) ([#750](https://github.com/elee1766/jobshop/issues/750)) ([4b8cccd](https://github.com/elee1766/jobshop/commit/4b8cccdf1575ce6cb0e781a8984b6cb522f57e41))

## [0.2.2](https://github.com/elee1766/jobshop/compare/v0.2.1...v0.2.2) (2026-11-06)


### Bug fixes

* **control:** stop connect retries on SpawnError, drop journaltail wrapper (acphost[#125](https://github.com/elee1766/jobshop/issues/125)) ([#721](https://github.com/elee1766/jobshop/issues/721)) ([2f40952](https://github.com/elee1766/jobshop/commit/2f40952fd716e418a9fa44ff660389af7068db26))
* **control:** wait for the wait-ended comment in TestWaitWebhookResume ([#745](https://github.com/elee1766/jobshop/issues/745)) ([#746](https://github.com/elee1766/jobshop/issues/746)) ([0f384ab](https://github.com/elee1766/jobshop/commit/0f384ab064e61e9e5270f55648d08df7947fc980))


### Performance

* **control:** load held tickets once in session.list ([#741](https://github.com/elee1766/jobshop/issues/741)) ([39ca616](https://github.com/elee1766/jobshop/commit/39ca616beb8543de08c15e33a1fc732c2a08bbe8))

## [0.2.1](https://github.com/elee1766/jobshop/compare/v0.2.0...v0.2.1) (2026-11-06)


### Bug fixes

* **desk:** question chats offer answer text, not numbered options ([#740](https://github.com/elee1766/jobshop/issues/740)) ([aadb0ca](https://github.com/elee1766/jobshop/commit/aadb0ca7b40185cfda3ae01205b9cce1fd635821))


### Performance

* **store:** serve sqlite reads from a separate reader pool ([#742](https://github.com/elee1766/jobshop/issues/742)) ([41084fa](https://github.com/elee1766/jobshop/commit/41084fae62cac15073602b776c6e8eb2331d1995))

## [0.2.0](https://github.com/elee1766/jobshop/compare/v0.1.9...v0.2.0) (2026-11-05)


### ⚠ BREAKING CHANGES

* **nix:** hosts that relied on the default agent tools must list them in services.jobshop.path (gasserver needs that before deploy). Tested: module eval checks (default PATH has no go/gcc/mise, the warnings fire), nix fmt.

### Features

* **nix:** drop consumer-specific module defaults (JOB-23) ([#720](https://github.com/elee1766/jobshop/issues/720)) ([f725344](https://github.com/elee1766/jobshop/commit/f7253447759aa385c68dac483ec445b76124d0b0))

## [0.1.9](https://github.com/elee1766/jobshop/compare/v0.1.8...v0.1.9) (2026-11-05)


### Features

* **control:** name the spawn error on a pool crash-loop pause (JOB-27) ([#737](https://github.com/elee1766/jobshop/issues/737)) ([e1343b4](https://github.com/elee1766/jobshop/commit/e1343b4a6bcbb7c1c4f54e8bc387a9dfe85b1967))


### Bug fixes

* **control:** delete a per-session home when the session ends (JOB-28) ([#736](https://github.com/elee1766/jobshop/issues/736)) ([75acaf4](https://github.com/elee1766/jobshop/commit/75acaf46f60ec336721a0e2e8fa84f52bc54ea46))
* **control:** skip linear issues with a run started during the stall scan (JOB-26) ([#735](https://github.com/elee1766/jobshop/issues/735)) ([1afa680](https://github.com/elee1766/jobshop/commit/1afa6804fbc19f5ab0f8e1b815b5b4a2c07bfd60))

## [0.1.8](https://github.com/elee1766/jobshop/compare/v0.1.7...v0.1.8) (2026-11-05)


### Features

* **sandbox:** pasta dns, resolv_conf and dns_check settings (JOB-20) ([#733](https://github.com/elee1766/jobshop/issues/733)) ([94fe780](https://github.com/elee1766/jobshop/commit/94fe780b9dd63eb581283d69946c2ecbe4be005f))

## [0.1.7](https://github.com/elee1766/jobshop/compare/v0.1.6...v0.1.7) (2026-11-05)


### Features

* **config:** enabled: false on pools, workflows and triggers (JOB-24) ([#731](https://github.com/elee1766/jobshop/issues/731)) ([8381017](https://github.com/elee1766/jobshop/commit/83810177e41c1c76ddcd54c51b2f8050287e977b))
* **control:** quarantine isolated pools on failed preflight at load ([#728](https://github.com/elee1766/jobshop/issues/728)) ([#730](https://github.com/elee1766/jobshop/issues/730)) ([d61d6bd](https://github.com/elee1766/jobshop/commit/d61d6bdfd8a92844822f005811f373ebf59acab3))
* **nix:** home-manager module for rootless user services (JOB-22) ([#729](https://github.com/elee1766/jobshop/issues/729)) ([74261ce](https://github.com/elee1766/jobshop/commit/74261cef11690c07358dc81d4da198afbb40a575))

## [0.1.6](https://github.com/elee1766/jobshop/compare/v0.1.5...v0.1.6) (2026-11-05)


### Bug fixes

* **control:** wait notes say when a deploy or tag condition is unmet ([#716](https://github.com/elee1766/jobshop/issues/716)) ([#718](https://github.com/elee1766/jobshop/issues/718)) ([dec84fa](https://github.com/elee1766/jobshop/commit/dec84fa71b3dccaef7f7ff73a0514b8d90cf784b))
* **nix:** start the isolated controller in its cgroup subgroup so restarts work (JOB-21) ([#717](https://github.com/elee1766/jobshop/issues/717)) ([83b7ecb](https://github.com/elee1766/jobshop/commit/83b7ecbe81b5f11e317de8b1b45bd3a229326101))

## [0.1.5](https://github.com/elee1766/jobshop/compare/v0.1.4...v0.1.5) (2026-11-05)


### Features

* **control:** mapped user home and credentials for isolated pools (JOB-19) ([#713](https://github.com/elee1766/jobshop/issues/713)) ([3fea2c5](https://github.com/elee1766/jobshop/commit/3fea2c56275ae8acf8c9c4ab4fef74470a9a6d2e))


### Bug fixes

* **control:** seed new conversation from recall index when journal is gone (JOB-14) ([#708](https://github.com/elee1766/jobshop/issues/708)) ([3525821](https://github.com/elee1766/jobshop/commit/35258219d5fe3f48d343b7a743c07d6d630c7044))


### Performance

* **control:** kill admission hook process group on timeout (JOB-16) ([#707](https://github.com/elee1766/jobshop/issues/707)) ([6caf730](https://github.com/elee1766/jobshop/commit/6caf7304e1ea867f22154eaa7a19024c1969cc3e))

## [0.1.4](https://github.com/elee1766/jobshop/compare/v0.1.3...v0.1.4) (2026-11-05)


### Features

* **cli:** report ci-failures groups failed-tests artifacts for the planner (JOB-13) ([#711](https://github.com/elee1766/jobshop/issues/711)) ([a8f77a7](https://github.com/elee1766/jobshop/commit/a8f77a7b29550282e93a37a318d5fd9bd8e2d611))

## [0.1.3](https://github.com/elee1766/jobshop/compare/v0.1.2...v0.1.3) (2026-11-05)


### Bug fixes

* **control:** stall checks per instance, decision approve on linear proposals (JOB-17) ([#709](https://github.com/elee1766/jobshop/issues/709)) ([4e5d3bf](https://github.com/elee1766/jobshop/commit/4e5d3bf496b130f43f3f232311496f7ce366e3d7))

## [0.1.2](https://github.com/elee1766/jobshop/compare/v0.1.1...v0.1.2) (2026-11-05)


### Bug fixes

* **control:** stop stall checks cascading on needs_human checks ([#704](https://github.com/elee1766/jobshop/issues/704)) ([#705](https://github.com/elee1766/jobshop/issues/705)) ([e22c0cb](https://github.com/elee1766/jobshop/commit/e22c0cb71b66dd91d2c03cd8df2b250a14b7f758))

## [0.1.1](https://github.com/elee1766/jobshop/compare/v0.1.0...v0.1.1) (2026-11-05)


### Features

* **packs/github:** route release-please prs to refinery with a trigger ([#698](https://github.com/elee1766/jobshop/issues/698)) ([#699](https://github.com/elee1766/jobshop/issues/699)) ([49734d2](https://github.com/elee1766/jobshop/commit/49734d2c0744cf907ed0fb5bd1ab7b072c0da66d))


### Bug fixes

* **release:** unpin release-as 0.1.0 ([#701](https://github.com/elee1766/jobshop/issues/701)) ([#702](https://github.com/elee1766/jobshop/issues/702)) ([e1b8231](https://github.com/elee1766/jobshop/commit/e1b8231f32856b0c65077fbb277e34ef56e31712))

## 0.1.0 (2026-11-05)


### ⚠ BREAKING CHANGES

* **store:** store.Store drops IndexRecall; RecallQuery drops Kind.
* **store:** setresources, slot and resources replace the slot methods ([#579](https://github.com/elee1766/jobshop/issues/579)) (#692)
* **store:** store.Store loses AddLabel, RemoveLabel, AddComment, Reopen (internal Go interface; no schema or CLI change).
* **store:** apply(graph) replaces create, graph and edge writes ([#579](https://github.com/elee1766/jobshop/issues/579)) (#690)
* **store:** release(outcome) and expire replace handoff, close and sweeps ([#579](https://github.com/elee1766/jobshop/issues/579)) (#689)
* **store:** thread and change pages replace edges, comments, history, lastseq ([#579](https://github.com/elee1766/jobshop/issues/579)) (#685)
* **store:** list(filter) replaces the per-shape ticket reads ([#579](https://github.com/elee1766/jobshop/issues/579)) (#682)
* **store:** inbox on a store collection ([#579](https://github.com/elee1766/jobshop/issues/579)) (#662)

### Features

* **cli:** jobshop linear label, and point prompts at it (JOB-9) ([#674](https://github.com/elee1766/jobshop/issues/674)) ([3932d7e](https://github.com/elee1766/jobshop/commit/3932d7e003ac778c8d80495e400a86e977d63d7f))
* **control:** event wait kinds and a release guard for event timers (JOB-11) ([#676](https://github.com/elee1766/jobshop/issues/676)) ([4b4b785](https://github.com/elee1766/jobshop/commit/4b4b7855a18a602c89e2e777d6650ee4072acda5))
* **ingest:** one durable queue with long-poll consumers and targeted wait wake ([#679](https://github.com/elee1766/jobshop/issues/679)) ([#687](https://github.com/elee1766/jobshop/issues/687)) ([036195b](https://github.com/elee1766/jobshop/commit/036195bc66c9e76acf13d022299cf68a8358241e))
* **journal:** compress closed session journals with zstd (JOB-1) ([#656](https://github.com/elee1766/jobshop/issues/656)) ([1324cb6](https://github.com/elee1766/jobshop/commit/1324cb609acee0a11607c93cc6022c6b5c403601))
* **packs/github:** exit for work that ends without a PR (JOB-10) ([#675](https://github.com/elee1766/jobshop/issues/675)) ([bc963cf](https://github.com/elee1766/jobshop/commit/bc963cfff97ca9088a16a18f9d6cd41334ade96b))
* **packs/github:** take Linear intake next to GitHub issues ([#652](https://github.com/elee1766/jobshop/issues/652)) ([#655](https://github.com/elee1766/jobshop/issues/655)) ([5eadcf7](https://github.com/elee1766/jobshop/commit/5eadcf7189721b7006ef9b29497bb317d3319b63))
* **packs/github:** targets as Linear parent issues with sub-issues (JOB-4) ([#672](https://github.com/elee1766/jobshop/issues/672)) ([73ad21c](https://github.com/elee1766/jobshop/commit/73ad21ca79e72184a3497c5772e3580e04a51665))


### Bug fixes

* **cli:** jobshop gh resolves the repo from GET api paths too ([#686](https://github.com/elee1766/jobshop/issues/686)) ([#688](https://github.com/elee1766/jobshop/issues/688)) ([11d43d0](https://github.com/elee1766/jobshop/commit/11d43d0bdaf3c267b51265b911beabe462c0f54a))
* **control:** command steps find the jobshop binary ([#669](https://github.com/elee1766/jobshop/issues/669)) ([#671](https://github.com/elee1766/jobshop/issues/671)) ([59bb3d4](https://github.com/elee1766/jobshop/commit/59bb3d44220ce2c947915f0aa92c8c44dcf9d9bb))
* **control:** leave deferred held tickets out of the unclosed check ([#664](https://github.com/elee1766/jobshop/issues/664)) ([#667](https://github.com/elee1766/jobshop/issues/667)) ([faf541c](https://github.com/elee1766/jobshop/commit/faf541cb28771a9bbbab144afadcd3037f285faa))
* **linear:** query one catalog kind per request, paged ([#653](https://github.com/elee1766/jobshop/issues/653)) ([#654](https://github.com/elee1766/jobshop/issues/654)) ([f046f71](https://github.com/elee1766/jobshop/commit/f046f7199c2bf3de723a984e2816144a6cc36340))
* **linear:** read team lists one connection per query ([#680](https://github.com/elee1766/jobshop/issues/680)) ([#681](https://github.com/elee1766/jobshop/issues/681)) ([cdccb4b](https://github.com/elee1766/jobshop/commit/cdccb4b4f146e5db62e3e6569f77609b36183890))
* **linear:** read teams by key so name lookups fit the complexity budget ([#683](https://github.com/elee1766/jobshop/issues/683)) ([#684](https://github.com/elee1766/jobshop/issues/684)) ([52f3a16](https://github.com/elee1766/jobshop/commit/52f3a163ef375c4c6e1b8f130da026b0b2d8162e))


### Reverts

* **packs/github:** drop curator edit 395, umbrella issues and close -r rules ([#665](https://github.com/elee1766/jobshop/issues/665)) ([#666](https://github.com/elee1766/jobshop/issues/666)) ([a716c75](https://github.com/elee1766/jobshop/commit/a716c75916bd4b01dcef11ff690066227b8b109d))


### Refactors

* **store:** apply(graph) replaces create, graph and edge writes ([#579](https://github.com/elee1766/jobshop/issues/579)) ([#690](https://github.com/elee1766/jobshop/issues/690)) ([31b18be](https://github.com/elee1766/jobshop/commit/31b18be0f7bd42014bdfffd2194f9ce2e3c691fd))
* **store:** inbox on a store collection ([#579](https://github.com/elee1766/jobshop/issues/579)) ([#662](https://github.com/elee1766/jobshop/issues/662)) ([8e77708](https://github.com/elee1766/jobshop/commit/8e77708924d7e0d36d528daf51977ce24cc8e601))
* **store:** list(filter) replaces the per-shape ticket reads ([#579](https://github.com/elee1766/jobshop/issues/579)) ([#682](https://github.com/elee1766/jobshop/issues/682)) ([754a190](https://github.com/elee1766/jobshop/commit/754a190a7bb5ce4f92f3d0f98490df4c7b24e4f3))
* **store:** release(outcome) and expire replace handoff, close and sweeps ([#579](https://github.com/elee1766/jobshop/issues/579)) ([#689](https://github.com/elee1766/jobshop/issues/689)) ([b611ebf](https://github.com/elee1766/jobshop/commit/b611ebf4c4bd23714e6257073246e89b798f64c4))
* **store:** session journals on a store collection, indexrecall gone ([#579](https://github.com/elee1766/jobshop/issues/579)) ([#693](https://github.com/elee1766/jobshop/issues/693)) ([95c091d](https://github.com/elee1766/jobshop/commit/95c091d08b66b7e99648f6a5943b46f9d1ae0432))
* **store:** setresources, slot and resources replace the slot methods ([#579](https://github.com/elee1766/jobshop/issues/579)) ([#692](https://github.com/elee1766/jobshop/issues/692)) ([e7998ce](https://github.com/elee1766/jobshop/commit/e7998ce3f1e0e4c36c3001d624e2e9b046cff46e))
* **store:** thread and change pages replace edges, comments, history, lastseq ([#579](https://github.com/elee1766/jobshop/issues/579)) ([#685](https://github.com/elee1766/jobshop/issues/685)) ([17744ea](https://github.com/elee1766/jobshop/commit/17744eafcc9b0bcc336fdeab9ca3190fe2490ef2))
* **store:** update carries labels, comment and reopen ([#579](https://github.com/elee1766/jobshop/issues/579)) ([#691](https://github.com/elee1766/jobshop/issues/691)) ([ae0f386](https://github.com/elee1766/jobshop/commit/ae0f38694fe52c9e00c37cd1fc7e647a9dbdc3a9))
