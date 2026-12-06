# macOS agent instructions

Some runners load only this file. Read the [repository instructions](../AGENTS.md) too. The FSKit transport, the wire protocol and the packaging rules are in `docs/architecture.md`, "FSKit transport" and "Packaging".

## Rules

- Keep logic in the `MotteFSKit` package. The `Motte` and `MotteFS` targets are thin shells around it.
- Keep the team ID, the signing identity and the app group in `macos/Local.xcconfig`. That file is gitignored. Never put them in a committed file.
- `swift test` in `macos/MotteFSKit` must pass without signing and without an enabled extension.
- Install a build only at `/Applications/Motte.app`. Do not run the module from a build folder.
- Do not toggle the MotteFS switch in System Settings for the user. The user does it.

## Build and install

1. Build: `xcodebuild -project macos/Motte.xcodeproj -scheme Motte -configuration Debug -derivedDataPath <dir> -allowProvisioningUpdates build`.
2. Unregister the build output, so that Launch Services knows one copy only: `lsregister -u <dir>/Build/Products/Debug/Motte.app`. `lsregister` is in `/System/Library/Frameworks/CoreServices.framework/Frameworks/LaunchServices.framework/Support/`.
3. Quit Motte, then copy over the installed app in place: `ditto <dir>/Build/Products/Debug/Motte.app /Applications/Motte.app`. Do not delete `/Applications/Motte.app` first.
4. Check that one copy is registered: `pluginkit -mDAv -i com.majorcontext.motte.fs` lists `/Applications/Motte.app` only.
5. Open Motte. It must show "MotteFS is on" before you mount.

## Common issues

| Symptom | Cause | Fix |
|---|---|---|
| `mount: Unable to invoke task` (exit 69), and the `mount` log has "No extension with fsShortName". Motte shows "MotteFS isn't registered". | `fskit_agent` keeps an old list of modules. Seen after every install and after `lsregister -f`. | Unregister every copy except `/Applications/Motte.app` with `lsregister -u`. Then run `kill -9 $(pgrep -x fskit_agent)`. `launchd` starts it again with a new list. A plain `kill` does nothing. |
| MotteFS is not in System Settings, File System Extensions, but Motte shows it. | System Settings keeps the list from when the app started, also after you close the window. | Quit System Settings (Command-Q) and open the pane again. |
| The MotteFS switch is off after an install. | Deleting `/Applications/Motte.app` removes the module from `~/Library/Group Containers/group.com.apple.fskit.settings/enabledModules.plist`. | Copy over the app in place (step 3). The user turns the switch on again. |
| `mount: Filesystem motte does not support operation mount` (exit 69). | `mount(8)` reads the module attribute for `FSActivateOptionSyntax` before it calls FSKit, and refuses the mount when the attribute is absent. `fskit_agent` keeps the attributes of an earlier build. | Keep `FSActivateOptionSyntax` in `MotteFS/Info.plist`. After an Info.plist change, run `kill -9 $(pgrep -x fskit_agent)`. |
| `mount: Unable to invoke task` for a workspace with no daemon. | The module refuses to load when no socket answers. This is correct. | Start the daemon first. The gated conformance test does this. |
| `launchctl kickstart` of `fskit_agent` fails. | System Integrity Protection protects it. | Use `kill -9`, as above. |
| `log show` fails with "too many arguments" in zsh. | zsh has a `log` builtin. | Run `/usr/bin/log`. |

Read the module log with `/usr/bin/log show --last 3m --style compact --info --debug --predicate 'process == "MotteFS"'`. Read the lookup with the predicate `process == "mount" OR process == "fskitd" OR process == "fskit_agent"`.

## Conformance test on a real mount

Run `MOTTE_TEST_FSKIT_GROUP="$HOME/Library/Group Containers/<group>" MOTTE_TEST_REQUIRE_FSKIT=1 go test -race -count=1 -run TestTransportConformance ./internal/vfs/transport/fskit/`. `<group>` is `MOTTE_APP_GROUP` from `macos/Local.xcconfig`. Motte creates that directory at launch. Check `mount | grep motte` afterwards. The test must leave no mount.
