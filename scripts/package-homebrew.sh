#!/usr/bin/env bash
# Build the Homebrew payload alongside the small, standalone acpee archive.
set -euo pipefail

version=${1:?expected acpee release tag}
target=${2:?expected native Rust target}
case "$target" in
  aarch64-apple-darwin) bun_target=bun-darwin-arm64 ;;
  x86_64-apple-darwin) bun_target=bun-darwin-x64-baseline ;;
  aarch64-unknown-linux-gnu) bun_target=bun-linux-arm64 ;;
  x86_64-unknown-linux-gnu) bun_target=bun-linux-x64-baseline ;;
  *) echo "Unsupported Homebrew target: $target" >&2; exit 1 ;;
esac

repo=$(pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cd "$work"
mkdir -p keg/bin keg/libexec/acpee keg/share/acpee/licenses
install -m 755 "$repo/target/release/acpee" keg/bin/acpee
cp "$repo/LICENSE" keg/share/acpee/licenses/acpee

# The upstream npm tarball contains a bundled JS entry point. Bun is needed
# only here, at release time. The daemon supplies the user's CLI via CODEX_PATH.
adapter_version=2.12.1
curl -fsSL --retry 3 "https://registry.npmjs.org/@agentclientprotocol/codex-acp/-/codex-acp-$adapter_version.tgz" -o codex.tgz
echo 'eb0823ed12856193624dd1aeaf293f4fe63d4d44ef82666a35a4567923986cce  codex.tgz' | shasum -a 256 -c -
tar -xzf codex.tgz
bun build package/dist/index.js --compile --target="$bun_target" --external @openai/codex \
  --no-compile-autoload-dotenv --no-compile-autoload-bunfig --outfile keg/libexec/acpee/codex-acp
test "$(keg/libexec/acpee/codex-acp --version)" = "@agentclientprotocol/codex-acp $adapter_version"
cp package/LICENSE keg/share/acpee/licenses/codex-acp
curl -fsSL --retry 3 https://raw.githubusercontent.com/oven-sh/bun/bun-v1.4.2/LICENSE.md -o keg/share/acpee/licenses/bun
echo 'b9caf52728691b4057e371232c221a132883198be2f3d2ddf92c90404c984b1a  keg/share/acpee/licenses/bun' | shasum -a 256 -c -

# The formula installs the upstream Claude adapter next to this forwarder.
# Its sibling CLI mode sends worker MCP credentials over stdin.
cat > keg/libexec/acpee/claude <<'CLI'
#!/bin/sh
exec "${ACPEE_CLAUDE_CLI:?acpee must supply the installed Claude CLI}" "$@"
CLI
chmod 755 keg/libexec/acpee/claude
mkdir -p "$repo/dist"
tar -czf "$repo/dist/acpee-homebrew-$version-$target.tar.gz" -C keg bin libexec share
