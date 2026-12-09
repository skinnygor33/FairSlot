%% Takeover trigger: when a back-end node goes down, this node promotes the backups it holds
%% for that node's partitions, bumps the epoch and spreads the new map (which makes every node
%% push `partition_moved` to the web tier).
%%
%% Deliberately minimal, so the week 3 gate can be tested on the back-end side: it reacts to
%% Erlang's own `nodedown` and checks a simple majority of the configured nodes before taking
%% over. Ahmad's failure detector, majority rule, election and backup reassignment replace the
%% trigger; the takeover itself stays fairslot_partition:promote/2 + fairslot_map:broadcast/1
%% (see take_over/1). It does not move the coordinator.
-module(fairslot_failover).
-behaviour(gen_server).

-export([start_link/0, take_over/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

%% Promotes this node's backups of DeadNode's partitions. Returns the partitions taken over.
take_over(DeadNode) ->
    gen_server:call(?MODULE, {take_over, DeadNode}).

init([]) ->
    ok = net_kernel:monitor_nodes(true),
    {ok, #{}}.

handle_call({take_over, Dead}, _From, S) ->
    {reply, do_take_over(Dead), S}.

handle_cast(_Msg, S) ->
    {noreply, S}.

handle_info({nodedown, Node}, S) ->
    Map = fairslot_map:get(),
    Cluster = maps:get(nodes, Map),
    case lists:member(Node, Cluster) of
        false ->
            ok;
        true ->
            Up = [N || N <- Cluster, N =:= node() orelse lists:member(N, nodes())],
            case length(Up) * 2 > length(Cluster) of
                true ->
                    _ = do_take_over(Node);
                false ->
                    logger:warning("fairslot: ~p down but no majority (~p of ~p up): not taking over",
                                   [Node, length(Up), length(Cluster)])
            end,
            case maps:get(coordinator, Map) of
                Node -> logger:warning("fairslot: coordinator ~p is down; waiting for a new coordinator", [Node]);
                _ -> ok
            end
    end,
    {noreply, S};
handle_info(_Other, S) ->
    {noreply, S}.

do_take_over(Dead) ->
    Map = #{partitions := Parts, epoch := E} = fairslot_map:get(),
    Mine = [P || {P, #{primary := Pr, backup := B}} <- maps:to_list(Parts), Pr =:= Dead, B =:= node()],
    case Mine of
        [] ->
            [];
        _ ->
            NewEpoch = E + 1,
            [ok = fairslot_partition:promote(P, NewEpoch) || P <- Mine],
            NewParts = lists:foldl(fun(P, Acc) -> Acc#{P := #{primary => node(), backup => none}} end, Parts, Mine),
            ok = fairslot_map:broadcast(Map#{epoch := NewEpoch, partitions := NewParts}),
            Mine
    end.
