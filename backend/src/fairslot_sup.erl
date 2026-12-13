%% Top supervisor of a back-end node, in start order: the partition map, this node's copy of
%% the 2PC decision log, the processes of its current roles (fairslot_role_sup), the cluster
%% control that decides those roles, and last the gateway, so requests are accepted only when
%% the rest is up.
%%
%% rest_for_one: if the map process dies, its map is gone, and everything that relied on it
%% starts again as after a node restart.
-module(fairslot_sup).
-behaviour(supervisor).

-export([start_link/0, init/1]).

start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

init([]) ->
    Log = #{replicate => fun fairslot_decision_log:to_replicas/1},
    {ok, {#{strategy => rest_for_one, intensity => 10, period => 10},
          [#{id => fairslot_map, start => {fairslot_map, start_link, []}},
           #{id => fairslot_decision_log, start => {fairslot_decision_log, start_link, [Log]}},
           #{id => fairslot_role_sup, start => {fairslot_role_sup, start_link, []}, type => supervisor},
           #{id => fairslot_failover, start => {fairslot_failover, start_link, []}},
           #{id => fairslot_gateway, start => {fairslot_gateway, start_link, []}}]}}.
