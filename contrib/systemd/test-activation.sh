#!/bin/sh
# Socket-activation smoke test: starts cpvd the way cpvd.socket does (fd 3, LISTEN_FDS/LISTEN_PID)
# and checks that it answers a `list` request on that socket and keeps its state in --state-dir.
# Usage: test-activation.sh CPVD_BINARY   (needs systemd-socket-activate and socat on PATH)
set -eu
cpvd=$1
work=$(mktemp -d)
pid=
trap 'kill "$pid" 2>/dev/null || true; rm -rf "${work:?}"' EXIT
sock="$work/run/cpv/cpvd.sock"
mkdir -p "$work/run/cpv"
systemd-socket-activate -l "$sock" "$cpvd" --state-dir "$work/state" 2>"$work/log" &
pid=$!
i=0
while [ ! -S "$sock" ]; do
    i=$((i + 1)); [ "$i" -lt 100 ] || { echo "socket never appeared"; exit 1; }
    sleep 0.05
done
reply=$(printf '{"v":1,"req":1,"op":"list","all":true}\n' | socat -t 5 - "UNIX-CONNECT:$sock")
echo "reply: $reply"
case $reply in
    *'"req":1'*'"ok":true'*) ;;
    *) echo "unexpected reply"; cat "$work/log"; exit 1 ;;
esac
grep -q "socket passed by systemd" "$work/log" || { echo "cpvd did not use the passed socket"; cat "$work/log"; exit 1; }
[ -d "$work/state" ] || { echo "no state dir"; exit 1; }
echo "ok"
