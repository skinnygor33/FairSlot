#!/usr/bin/env bash
# Starts one FairSlot back-end node (the real back-end, replacing tools/stub-backend).
#
#   backend/run.sh            # fairslot_a alone: owns every partition (week 1 setup)
#   backend/run.sh a 3        # fairslot_a of a 3-node cluster; run "b 3" and "c 3" in two
#   backend/run.sh b 3        #   more terminals (any order); kill one to see the failover
#   backend/run.sh c 3
#
# Then: cd web && FAIRSLOT_BACKEND=jinterface FAIRSLOT_ERLANG_NODES=fairslot_a@<host> ./mvnw jetty:run
#
# Env: FAIRSLOT_HOST (default: short host name; use "localhost" if your host name does not
# resolve), FAIRSLOT_COOKIE (default fairslot-dev, same default as the web tier).
set -euo pipefail
cd "$(dirname "$0")"
LETTER=${1:-a}
SIZE=${2:-1}
HOST=${FAIRSLOT_HOST:-$(hostname -s)}
rebar3 compile >/dev/null

NODES=""
if [ "$SIZE" -gt 1 ]; then
    for L in a b c d e; do
        [ -n "$NODES" ] && NODES="$NODES,"
        NODES="${NODES}'fairslot_${L}@${HOST}'"
        [ "$L" = "$(printf "\\x$(printf %x $((96 + SIZE)))")" ] && break
    done
    NODES_ARG=(-fairslot nodes "[$NODES]")
else
    NODES_ARG=()
fi

exec erl -sname "fairslot_${LETTER}@${HOST}" -setcookie "${FAIRSLOT_COOKIE:-fairslot-dev}" -noshell \
    -pa _build/default/lib/fairslot/ebin "${NODES_ARG[@]}" \
    -eval '{ok, _} = application:ensure_all_started(fairslot), io:format("fairslot: ~p up, partitions ~p~n", [node(), fairslot_map:local_primaries()]).'
