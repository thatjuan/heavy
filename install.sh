#!/usr/bin/env bash
# Installs heavy for the current user, or removes it with --uninstall. Safe to rerun.
#
#   curl -fsSL https://raw.githubusercontent.com/thatjuan/heavy/main/install.sh | bash
#   curl -fsSL https://raw.githubusercontent.com/thatjuan/heavy/main/install.sh | bash -s -- --shims
#
# Options:
#   --shims       also link xcodebuild and swift to heavy, so builds and tests queue themselves
#   --no-service  don't install the broker as a login service (start it with `heavy broker`)
#   --uninstall   stop the broker and remove what install.sh added
# Run from a git checkout, it installs that checkout in place instead of downloading.
set -euo pipefail

REPO_URL=https://github.com/thatjuan/heavy
REF=${HEAVY_REF:-main}
SHARE="${XDG_DATA_HOME:-$HOME/.local/share}/heavy"
BIN="$HOME/.local/bin"
CONFIG="${XDG_CONFIG_HOME:-$HOME/.config}/heavy"
LABEL=com.thatjuan.heavy
PLIST="$HOME/Library/LaunchAgents/$LABEL.plist"
UNIT="${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user/heavy.service"

shims=0 service=1 uninstall=0
for arg in "$@"; do
  case $arg in
    --shims) shims=1 ;;
    --no-service) service=0 ;;
    --uninstall) uninstall=1 ;;
    *) echo "install.sh: unknown option $arg" >&2; exit 64 ;;
  esac
done

say() { printf 'heavy: %s\n' "$*"; }
die() { printf 'heavy: %s\n' "$*" >&2; exit 1; }

# points_to_heavy <path>: true when <path> is a link to a heavy launcher.
points_to_heavy() {
  [ -L "$1" ] && [ "$(basename "$(readlink "$1")")" = heavy ]
}

# stop_service: unloads the broker's login service, if there is one.
stop_service() {
  case $(uname -s) in
    Darwin)
      /bin/launchctl bootout "gui/$UID/$LABEL" 2>/dev/null || true
      # bootout returns before the job is gone; bootstrapping too soon fails.
      for _ in $(seq 1 20); do
        /bin/launchctl print "gui/$UID/$LABEL" >/dev/null 2>&1 || break
        sleep 0.5
      done
      ;;
    Linux)
      ! command -v systemctl >/dev/null || systemctl --user disable --now heavy.service 2>/dev/null || true
      ;;
  esac
}

if [ "$uninstall" = 1 ]; then
  # Only a HOME that holds the service file owns the running service.
  [ ! -f "$PLIST" ] && [ ! -f "$UNIT" ] || stop_service
  rm -f "$PLIST" "$UNIT"
  for name in heavy xcodebuild swift; do
    if points_to_heavy "$BIN/$name"; then rm "$BIN/$name" && say "removed $BIN/$name"; fi
  done
  rm -rf "$SHARE"
  rm -f "$CONFIG/node"
  say "uninstalled. Your settings in $CONFIG and the job log were left in place."
  exit 0
fi

# Node 22.18 runs heavy's TypeScript directly, with no build step or dependencies.
node_path=$(command -v node) || die "Node 22.18 or later is required: install it, then rerun this script"
version=$("$node_path" -p 'process.versions.node')
IFS=. read -r major minor _ <<< "$version"
if (( major < 22 || (major == 22 && minor < 18) )); then
  die "Node $version is too old; install Node 22.18 or later, then rerun this script"
fi

# Use this checkout when run from one; otherwise download the source.
here=$(cd "$(dirname "${BASH_SOURCE[0]:-$0}")" 2>/dev/null && pwd -P || true)
if [ -n "$here" ] && [ -f "$here/src/broker.ts" ] && [ -x "$here/bin/heavy" ]; then
  ROOT=$here
else
  ROOT=$SHARE
  tmp=$(mktemp -d)
  trap 'rm -rf "$tmp"' EXIT
  say "downloading $REPO_URL ($REF)"
  curl -fsSL "$REPO_URL/archive/$REF.tar.gz" | tar -xz -C "$tmp" --strip-components 1
  [ -f "$tmp/src/broker.ts" ] || die "the download from $REPO_URL has no src/broker.ts"
  mkdir -p "$(dirname "$SHARE")"
  rm -rf "$SHARE.old"
  [ ! -e "$SHARE" ] || mv "$SHARE" "$SHARE.old"
  mv "$tmp" "$SHARE"
  rm -rf "$SHARE.old"
  trap - EXIT
fi

# The launcher and the login service use this Node even when it isn't on their PATH.
mkdir -p "$CONFIG" "$BIN"
printf '%s\n' "$node_path" > "$CONFIG/node"

# link <name>: points $BIN/<name> at the launcher, refusing to replace a real file.
link() {
  local path="$BIN/$1"
  if [ -e "$path" ] && ! points_to_heavy "$path"; then
    die "$path already exists and isn't heavy's; move it aside and rerun"
  fi
  ln -sfn "$ROOT/bin/heavy" "$path"
}
link heavy
if [ "$shims" = 1 ]; then
  link xcodebuild
  link swift
fi

if [ "$service" = 1 ]; then
  case $(uname -s) in
    Darwin)
      stop_service
      mkdir -p "$(dirname "$PLIST")" "$HOME/Library/Logs"
      new=$(mktemp "$PLIST.XXXXXX")
      /usr/bin/plutil -create xml1 "$new"
      /usr/bin/plutil -insert Label -string "$LABEL" "$new"
      /usr/bin/plutil -insert ProgramArguments -array "$new"
      /usr/bin/plutil -insert ProgramArguments.0 -string "$ROOT/bin/heavy" "$new"
      /usr/bin/plutil -insert ProgramArguments.1 -string broker "$new"
      /usr/bin/plutil -insert KeepAlive -bool true "$new"
      /usr/bin/plutil -insert RunAtLoad -bool true "$new"
      /usr/bin/plutil -insert ThrottleInterval -integer 10 "$new"
      /usr/bin/plutil -insert StandardErrorPath -string "$HOME/Library/Logs/heavy-broker.log" "$new"
      mv -f "$new" "$PLIST"
      for attempt in 1 2 3 4 5; do
        /bin/launchctl bootstrap "gui/$UID" "$PLIST" 2>/dev/null && break
        [ "$attempt" -lt 5 ] || die "could not start the broker; run: launchctl bootstrap gui/$UID $PLIST"
        sleep 2
      done
      ;;
    Linux)
      command -v systemctl >/dev/null && systemctl --user show-environment >/dev/null 2>&1 ||
        die "systemd user services are unavailable; rerun with --no-service and start \`heavy broker\` yourself"
      mkdir -p "$(dirname "$UNIT")"
      cat > "$UNIT" <<EOF
[Unit]
Description=heavy build queue broker

[Service]
ExecStart=$ROOT/bin/heavy broker
Restart=always
RestartSec=10

[Install]
WantedBy=default.target
EOF
      systemctl --user daemon-reload
      systemctl --user enable heavy.service >/dev/null 2>&1
      systemctl --user restart heavy.service
      ;;
    *)
      die "no login service support for $(uname -s); rerun with --no-service and start \`heavy broker\` yourself"
      ;;
  esac
fi

say "installed from $ROOT"
case ":$PATH:" in
  *":$BIN:"*) ;;
  *) say "add $BIN to your PATH, e.g. echo 'export PATH=\"\$HOME/.local/bin:\$PATH\"' >> ~/.zshrc" ;;
esac
if [ "$shims" = 1 ]; then
  for name in xcodebuild swift; do
    found=$(command -v "$name" || true)
    [ -z "$found" ] || [ "$found" = "$BIN/$name" ] || say "$found comes before $BIN on your PATH, so $name won't queue until $BIN comes first"
  done
fi
if [ "$service" = 1 ]; then
  sleep 1
  "$BIN/heavy" status >/dev/null 2>&1 && say "the broker is running; try: heavy status" ||
    say "the broker hasn't answered yet; check again with: heavy status"
fi
