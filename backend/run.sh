#!/usr/bin/env bash
# Starts one FairSlot back-end node (the real back-end, replacing tools/stub-backend).
#
#   backend/run.sh            # fairslot_a alone: owns every partition
#   backend/run.sh a 3        # fairslot_a of a 3-node cluster on this machine; run "b 3" and
#   backend/run.sh b 3        #   "c 3" in two more terminals (any order); kill one to see the
#   backend/run.sh c 3        #   failover, start it again to see it rejoin
#
# On the VMs, give every node the same list and each its own letter:
#   export FAIRSLOT_NODES=fairslot_a@10.0.0.1,fairslot_b@10.0.0.2,fairslot_c@10.0.0.3
#   export FAIRSLOT_COOKIE=...            # the same secret everywhere, never committed
#   backend/run.sh a                      # on 10.0.0.1, "b" on 10.0.0.2, ...
#
# Env: FAIRSLOT_HOST (default: short host name; use "localhost" if your host name does not
# resolve), FAIRSLOT_COOKIE (default fairslot-dev, same default as the web tier),
# FAIRSLOT_DIST_PORT_MIN / _MAX (default 9100-9110, the ports to open between the VMs),
# FAIRSLOT_NET_TICKTIME (default 8 s: a node that is cut off notices after 6 to 10 s).
set -euo pipefail
cd "$(dirname "$0")"
LETTER=${1:-a}
SIZE=${2:-1}
HOST=${FAIRSLOT_HOST:-$(hostname -s)}

if [ -z "${FAIRSLOT_NODES:-}" ]; then
    if [ "$SIZE" -gt 1 ]; then
        FAIRSLOT_NODES=""
        for L in $(echo a b c d e | cut -d' ' -f"1-$SIZE"); do
            FAIRSLOT_NODES="${FAIRSLOT_NODES:+$FAIRSLOT_NODES,}fairslot_${L}@${HOST}"
        done
    else
        FAIRSLOT_NODES="fairslot_${LETTER}@${HOST}"
    fi
fi
NODE=$(echo "$FAIRSLOT_NODES" | tr ',' '\n' | grep "^fairslot_${LETTER}@") ||
    { echo "no fairslot_${LETTER} in $FAIRSLOT_NODES" >&2; exit 1; }
# A host with dots (IP address or full name) needs long node names.
case "${NODE#*@}" in *.*) NAME=-name ;; *) NAME=-sname ;; esac

[ -n "${FAIRSLOT_SKIP_COMPILE:-}" ] || rebar3 compile >/dev/null

# prevent_overlapping_partitions: by default OTP also cuts healthy links when one link breaks, so
# one isolated node would stop all three. We do not use `global`, and have our own majority rule.
# permanent: if the application gives up, the whole node stops, so that the others take over.
exec erl "$NAME" "$NODE" -setcookie "${FAIRSLOT_COOKIE:-fairslot-dev}" -noinput \
    -kernel inet_dist_listen_min "${FAIRSLOT_DIST_PORT_MIN:-9100}" inet_dist_listen_max "${FAIRSLOT_DIST_PORT_MAX:-9110}" \
    net_ticktime "${FAIRSLOT_NET_TICKTIME:-8}" prevent_overlapping_partitions false \
    -pa _build/default/lib/fairslot/ebin \
    -fairslot nodes "['$(echo "$FAIRSLOT_NODES" | sed "s/,/','/g")']" \
    -eval '{ok, _} = application:ensure_all_started(fairslot, permanent), io:format("fairslot: ~p up, partitions ~p~n", [node(), fairslot_map:local_primaries()]).'
