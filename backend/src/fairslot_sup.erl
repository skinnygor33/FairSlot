%% Top supervisor of a back-end node.
%%
%% Children, in start order: the partition map, the gateway (owns the web-node table), one
%% process per partition this node is primary or backup of, the takeover trigger and, on the
%% coordinator node, Roger's decision log and 2PC coordinator.
-module(fairslot_sup).
-behaviour(supervisor).

-export([start_link/0, init/1, router/1]).

start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

init([]) ->
    Map = fairslot_config:initial_map(),
    Local = [P || {P, #{primary := Pr, backup := B}} <- lists:sort(maps:to_list(maps:get(partitions, Map))),
                  Pr =:= node() orelse B =:= node()],
    Partitions = [#{id => {partition, P}, start => {fairslot_partition, start_link, [P]}} || P <- Local],
    Coordinator = case maps:get(coordinator, Map) =:= node() andalso fairslot_config:get(start_coordinator) of
                      true ->
                          [#{id => fairslot_decision_log, start => {fairslot_decision_log, start_link, []}},
                           #{id => fairslot_coordinator,
                             start => {fairslot_coordinator, start_link,
                                       [#{router => fun ?MODULE:router/1, epoch => maps:get(epoch, Map)}]}}];
                      false ->
                          []
                  end,
    Children = [#{id => fairslot_map, start => {fairslot_map, start_link, []}},
                #{id => fairslot_gateway, start => {fairslot_gateway, start_link, []}}]
               ++ Partitions
               ++ [#{id => fairslot_failover, start => {fairslot_failover, start_link, []}}]
               ++ Coordinator,
    {ok, {#{strategy => one_for_one, intensity => 10, period => 10}, Children}}.

%% Router of the 2PC coordinator: each resource to its owner's gateway, quota to the shard's.
router({resource, ResId}) ->
    gateway(maps:get(ResId, maps:get(resources, fairslot_map:get()), undefined));
router({quota, User}) ->
    gateway(fairslot_config:quota_partition(User)).

gateway(Part) ->
    case fairslot_map:owner(Part) of
        undefined -> {fairslot_gateway, node()};     % unknown resource: this node votes not_found
        Node -> {fairslot_gateway, Node}
    end.
