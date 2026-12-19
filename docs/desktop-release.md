# Panoptikon Desktop release operations

The product behavior, changelog format, and release-CI contract for updates are
defined in the [Desktop update system](desktop-updates.md). This document covers
the operational signing, packaging, and clean-state release procedure.

Desktop versions must match the release tag, the Server and Desktop Cargo
package versions, `tauri.conf.json`, and the UI package version. The release
workflow rejects any mismatch or missing platform artifact.

The updater public key is compiled into
`panoptikon-desktop/src-tauri/tauri.conf.json`. Its password-protected private
key is operational secret material: keep an offline recovery copy outside the
repository and provide CI only these GitHub Actions secrets:

- `TAURI_SIGNING_PRIVATE_KEY`
- `TAURI_SIGNING_PRIVATE_KEY_PASSWORD`

Never commit the private key or password, print them in logs, attach them to a
release, or reuse them for Server checksums. Losing the key prevents existing
Desktop installations from accepting future updates; leaking it requires an
incident response and updater key migration.

Before tagging, sync the Nix UI pin: `python3 scripts/sync-nix-ui-pin.py`,
then `--check`, and commit `contrib/package/nix/panoptikon/ui-pin.json` if it
changed (see `contrib/package/nix/README.md`, "Release checklist"). The pin is
allowed to drift between releases but must match the `ui` gitlink at the tag;
the release workflow runs a non-blocking `nix-pin-check` job that flags a
stale pin without gating the binary artifacts. Once that commit is pushed,
refresh `flake.lock` (`gh workflow run nix.yml --ref master -f update=true`,
then merge the PR it opens), run the full Nix matrix
(`gh workflow run nix.yml --ref master`), and wait for it to pass before
tagging. The tag-time Nix job only reports after the tag exists. Also run the
Windows and macOS check (`gh workflow run platforms.yml --ref master`) and
wait for it to pass: the release workflow is the only other place those
targets are built.

For a release, push a canonical `vX.Y.Z` tag. The release workflow also
builds the Nix package matrix (`nix-verify.yml`) from that tag's committed
lock; the job is read-only and does not gate the binary artifacts. CI builds
the UI and bundled Server natively for each target, stages that exact Server as the Tauri sidecar,
extracts the target's PDFium library and redistribution notices from the
hash-pinned wheel in `contrib/pdfium/pdfium-lock.json`, and builds signed
Desktop bundles. PDFium is a Desktop runtime resource, independent of the
managed Python inference environment; `scripts/stage-pdfium.py` must run before
every Tauri build. A plain dev-profile `cargo check`, `clippy` or `test` of
`panoptikon-desktop` needs neither file: it leaves an unstaged sidecar or
PDFium library out of the build with a cargo warning. A release-profile,
`tauri/custom-protocol` or `--config` build (`tauri build`, `tauri dev`, the
Nix package, `cargo build --release`) refuses a missing or zero-byte one and
names it, so placeholder files can no longer stand in for them. On macOS, Tauri installs and signs the dylib under
`Contents/Frameworks`; hardened runtime library validation does not permit
loading the wheel's original resource signature. Verify that the release has
three Server
artifacts, three human-facing Desktop installers, three updater payloads plus
signatures, `latest.json`, and `latest-desktop.json`. Test the direct installer
and an update from the preceding release on every supported platform.

Windows packages are per-user NSIS installers. macOS is ad-hoc signed only and
not notarized. Document the expected unknown-publisher/Gatekeeper prompts; do
not describe these packages as Authenticode- or Developer-ID-signed.

## Windows development installer and clean-state testing

For normal source development, run `scripts/run-desktop-dev.ps1`. It builds the
current standalone UI, embeds it in a debug Server sidecar, stages that sidecar,
and launches the unpackaged Tauri application with the isolated
`app.panoptikon.desktop.dev` profile. It does not build or install an NSIS
package. Pass `-SkipUiBuild` for Desktop-shell-only iterations after a current
standalone UI has already been built.

Quit the dev application before rerunning the script if Server/UI sources have
changed, because Windows cannot replace a running sidecar executable.

Run `scripts/build-desktop-dev.ps1` from the repository to build the standalone
UI, bundled Server sidecar, and an unsigned NSIS installer using the mandatory
`app.panoptikon.desktop.dev` Tauri overlay. The development profile uses gateway
port 16342, UI port 16340, and Relay port 17601; browser-facing URLs use
`localhost` while listeners remain explicitly bound to IPv4 loopback.

After quitting Desktop Dev, run `scripts/reset-desktop-dev.ps1` to remove only
its roaming and local application-data roots. The already-installed app will
repeat extraction, environment preparation, and first-database setup on its
next launch. Use
`-WhatIf` to print the guarded targets and `-Force` to skip the RESET prompt.

## macOS development app, DMG, and clean-state testing

The scripts require a current Rust toolchain, Node.js/npm, and an Xcode command
line environment whose license has already been reviewed and accepted. If the
Xcode check fails, run `sudo xcodebuild -license` in Terminal before building.

For normal source development on macOS, run `scripts/run-desktop-dev.sh`. It
initializes the pinned UI submodule when necessary, builds the current
standalone UI and debug bundled Server sidecar, stages the sidecar under its
host target triple, and launches the unpackaged application with the isolated
`app.panoptikon.desktop.dev` profile. Use `--skip-ui-build` for Desktop-shell
iterations or `--skip-npm-ci` to reuse installed UI dependencies. Normal mode
uses Tauri's source-watching development runner, whose raw executable has no
macOS bundle identity. Use `--bundled-app` when testing Dock icons, activation
policy, Launch Services, or other behavior that requires a real `.app` bundle;
the script builds a debug app and launches it through macOS Launch Services.

Run `scripts/build-desktop-dev.sh` to build the standalone UI, release Server
sidecar, and a `Panoptikon Desktop Dev` app and DMG. The Desktop shell is a
debug build by default; pass `--release-desktop` for a release shell and
`--skip-npm-ci` to reuse `ui/node_modules`, or `--skip-ui-build` to reuse an
already-current standalone UI bundle. The script also downloads,
hash-verifies, and stages the pinned macOS PDFium resource; subsequent builds
reuse the verified wheel under `target/pdfium-cache`. The ad-hoc-signed Dev
bundle alone disables macOS library validation because ad-hoc executables and
dylibs have no common Apple Team ID; production keeps library validation and
signs both with the release identity.

After quitting Desktop Dev, run `scripts/reset-desktop-dev.sh --dry-run` to
inspect the guarded Application Support and Logs targets. Run it without
arguments and type `RESET`, or pass `--force`, to remove only the isolated
development profile so first-time setup runs again.
