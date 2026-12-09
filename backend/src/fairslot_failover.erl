%% Failure detector, coordinator election, and primary-backup takeover.
-module(fairslot_failover).
-behaviour(gen_server).

-export([start_link/0, take_over/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

%% Promotes this node's backups of DeadNode's partitions and elects a new
%% coordinator if DeadNode was the coordinator.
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
            end
    end,
    {noreply, S};
handle_info(_Other, S) ->
    {noreply, S}.

do_take_over(Dead) ->
    Map = #{partitions := Parts, epoch := E, nodes := Cluster} = fairslot_map:get(),
    Up = lists:sort([N || N <- Cluster, N =/= Dead,
                          (N =:= node() orelse lists:member(N, nodes()))]),
    Mine = [P || {P, #{primary := Pr, backup := B}} <- maps:to_list(Parts), Pr =:= Dead, B =:= node()],
    OldCoord = maps:get(coordinator, Map),
    NewCoord = case OldCoord =:= Dead andalso Up =/= [] of
        true -> hd(Up);
        false -> OldCoord
    end,
    NeedCoordStart = (OldCoord =:= Dead) andalso (NewCoord =:= node()),
    case Mine =:= [] andalso not NeedCoordStart of
        true ->
            [];
        false ->
            NewEpoch = E + 1,
            [ok = fairslot_partition:promote(P, NewEpoch) || P <- Mine],
            SurvivingBackup = case [N || N <- Up, N =/= node()] of
                [BNode | _] -> BNode;
                [] -> none
            end,
            NewParts = lists:foldl(
                fun(P, Acc) -> Acc#{P := #{primary => node(), backup => SurvivingBackup}} end,
                Parts, Mine),
            case NeedCoordStart of
                true ->
                    ensure_coordinator_started(NewEpoch),
                    logger:info("fairslot: elected ~p as new coordinator at epoch ~p", [node(), NewEpoch]);
                false ->
                    ok
            end,
            ok = fairslot_map:broadcast(Map#{
                epoch := NewEpoch,
                partitions := NewParts,
                coordinator := NewCoord
            }),
            Mine
    end.

ensure_coordinator_started(Epoch) ->
    LogSpec = #{id => fairslot_decision_log, start => {fairslot_decision_log, start_link, []}},
    CoordSpec = #{id => fairslot_coordinator,
                  start => {fairslot_coordinator, start_link,
                            [#{router => fun fairslot_sup:router/1, epoch => Epoch}]}},
    _ = supervisor:start_child(fairslot_sup, LogSpec),
    _ = supervisor:start_child(fairslot_sup, CoordSpec),
    ok.
