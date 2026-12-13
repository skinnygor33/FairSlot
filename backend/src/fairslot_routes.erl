%% Where the 2PC coordinator finds its participants, read from the current partition map.
-module(fairslot_routes).

-export([router/1, redirect/1]).

%% Each resource to its owner's gateway, quota to the gateway of the user's shard.
router({resource, ResId}) ->
    gateway(maps:get(ResId, maps:get(resources, fairslot_map:get()), undefined));
router({quota, User}) ->
    gateway(fairslot_config:quota_partition(User)).

gateway(Part) ->
    case fairslot_map:owner(Part) of
        undefined -> {fairslot_gateway, node()};     % unknown resource: this node votes not_found
        Node -> {fairslot_gateway, Node}
    end.

%% A participant that has not acked a decision. If its node lost its partitions in a takeover,
%% the prepared holds now live on other nodes: the decision goes to all of them (a node
%% without part in the transaction just acks).
redirect(Dest = {Name, Node}) ->
    #{partitions := Parts} = fairslot_map:get(),
    case lists:any(fun(#{primary := Pr}) -> Pr =:= Node end, maps:values(Parts)) of
        true -> [Dest];
        false -> [{Name, N} || N <- fairslot_map:up_nodes(), N =/= Node]
    end.
