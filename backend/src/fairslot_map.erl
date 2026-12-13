%% This node's copy of the partition map: which node is primary and backup of each
%% partition, who the coordinator is, and the epoch (message contract §4).
%%
%% Reads go straight to an ETS table; updates go through this process. Only the coordinator
%% makes new maps (fairslot_failover). It spreads one with publish/1, which installs it only
%% if a majority of the cluster accepts it, and a node accepts a map only if its epoch is
%% newer than the one it has. So two nodes can never both get a map through for the same
%% epoch, and an isolated node cannot change anything.
%%
%% When a map is installed, this process pushes `partition_moved` to the web tier for every
%% partition whose primary changed (every node does this; the web tier ignores copies) and
%% tells fairslot_failover, which starts and stops this node's partitions and coordinator.
-module(fairslot_map).
-behaviour(gen_server).

-export([start_link/0, get/0, epoch/0, coordinator/0, owner/1, assignment/1,
         local_primaries/0, contract_map/0, up_nodes/0, has_majority/0, is_majority/2,
         update/1, publish/1, statuses/1]).
-export([init/1, handle_call/3, handle_cast/2]).

-define(TAB, fairslot_map_tab).
-define(CALL_TIMEOUT, 1000).

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

%% ------------------------------------------------------------------ reads

get() ->
    [{map, M}] = ets:lookup(?TAB, map),
    M.

epoch() -> maps:get(epoch, ?MODULE:get()).

coordinator() -> maps:get(coordinator, ?MODULE:get()).

owner(Part) ->
    case ?MODULE:get() of
        #{partitions := #{Part := #{primary := N}}} -> N;
        _ -> undefined
    end.

%% This node's role for a partition:
%%   {primary, Backup, Joining, Epoch} | {backup, Epoch} (also while joining) | {none, Epoch}
assignment(Part) ->
    #{epoch := E, partitions := Ps} = ?MODULE:get(),
    case Ps of
        #{Part := #{primary := N, backup := B, joining := J}} when N =:= node() -> {primary, B, J, E};
        #{Part := #{backup := B, joining := J}} when B =:= node(); J =:= node() -> {backup, E};
        _ -> {none, E}
    end.

local_primaries() ->
    [P || {P, #{primary := N}} <- maps:to_list(maps:get(partitions, ?MODULE:get())), N =:= node()].

%% The reply to {partition_map} (message contract §4).
contract_map() ->
    M = ?MODULE:get(),
    #{epoch => maps:get(epoch, M),
      coordinator => maps:get(coordinator, M),
      partitions => maps:map(fun(_P, #{primary := N}) -> N end, maps:get(partitions, M)),
      resources => maps:get(resources, M)}.

%% Back-end nodes this node is connected to, itself included.
up_nodes() ->
    Connected = [node() | nodes()],
    [N || N <- maps:get(nodes, ?MODULE:get()), lists:member(N, Connected)].

%% A node in a minority must not serve (proposal §4): the others may have taken over.
has_majority() ->
    is_majority(length(up_nodes()), ?MODULE:get()).

is_majority(Count, #{nodes := Cluster}) ->
    Count * 2 > length(Cluster).

%% ------------------------------------------------------------------ updates

%% Installs Map here if it is newer. -> ok | {error, {newer, CurrentMap}}
update(Map) ->
    gen_server:call(?MODULE, {accept, Map}).

%% Spreads a new map: first the other nodes accept it, and only with a majority this node too.
%% -> ok | {error, no_majority}
publish(Map) ->
    Others = up_nodes() -- [node()],
    {Replies, _} = gen_server:multi_call(Others, ?MODULE, {accept, Map}, ?CALL_TIMEOUT),
    Oks = length([ok || {_, ok} <- Replies]),
    case is_majority(Oks + 1, Map) of
        true ->
            case update(Map) of
                ok -> ok;
                {error, _} -> {error, no_majority}
            end;
        false ->
            [update(Newer) || {_, {error, {newer, Newer}}} <- Replies],
            {error, no_majority}
    end.

%% [{Node, Map, ClockOffsetMs}] of the nodes in Nodes whose back-end is running.
statuses(Nodes) ->
    T0 = erlang:system_time(millisecond),
    {Replies, _} = gen_server:multi_call(Nodes, ?MODULE, status, ?CALL_TIMEOUT),
    T1 = erlang:system_time(millisecond),
    [{N, Map, offset(T, T0, T1)} || {N, {Map, T}} <- Replies].

%% How far a clock read at some moment in [T0, T1] is outside that interval.
offset(T, T0, _) when T < T0 -> T - T0;
offset(T, _, T1) when T > T1 -> T - T1;
offset(_, _, _) -> 0.

%% ------------------------------------------------------------------ gen_server

init([]) ->
    ets:new(?TAB, [named_table, protected, {read_concurrency, true}]),
    ets:insert(?TAB, {map, fairslot_config:initial_map()}),
    {ok, #{}}.

handle_call({accept, Map}, _From, S) ->
    {reply, install(Map), S};
handle_call(status, _From, S) ->
    {reply, {?MODULE:get(), erlang:system_time(millisecond)}, S}.

handle_cast({update, Map}, S) ->
    _ = install(Map),
    {noreply, S}.

install(New = #{epoch := E, partitions := NewParts}) ->
    Old = #{partitions := OldParts} = ?MODULE:get(),
    case E > maps:get(epoch, Old) of
        false ->
            {error, {newer, Old}};
        true ->
            ets:insert(?TAB, {map, New}),
            [fairslot_events:push(partition_moved, #{epoch => E, partition => P, node => N})
             || {P, #{primary := N}} <- maps:to_list(NewParts),
                N =/= maps:get(primary, maps:get(P, OldParts, #{}), undefined)],
            case whereis(fairslot_failover) of
                undefined -> ok;
                Pid -> Pid ! map_installed
            end,
            ok
    end.
