%% This node's copy of the partition map: which node is primary and backup of each
%% partition, who the coordinator is, and the epoch (message contract §4).
%%
%% Reads go straight to an ETS table; updates go through this process. update/1 installs a
%% map only if its epoch is newer, and then:
%%   - pushes `partition_moved` to the web tier for every partition whose primary changed
%%     (every node does this; the web tier ignores events that are not newer than its map),
%%   - gives the coordinator the new epoch, if it runs here,
%%   - tells local primaries about a changed backup.
%% broadcast/1 installs the map here and sends it to every other back-end node.
%%
%% Failure detection, election and backup reassignment (Ahmad, week 3) build the new maps;
%% this module only stores and spreads them.
-module(fairslot_map).
-behaviour(gen_server).

-export([start_link/0, get/0, epoch/0, coordinator/0, owner/1, backup/1,
         local_primaries/0, contract_map/0, update/1, broadcast/1]).
-export([init/1, handle_call/3, handle_cast/2]).

-define(TAB, fairslot_map_tab).

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

get() ->
    [{map, M}] = ets:lookup(?TAB, map),
    M.

epoch() -> maps:get(epoch, ?MODULE:get()).

coordinator() -> maps:get(coordinator, ?MODULE:get()).

owner(undefined) -> undefined;
owner(Part) ->
    case maps:find(Part, maps:get(partitions, ?MODULE:get())) of
        {ok, #{primary := N}} -> N;
        error -> undefined
    end.

backup(Part) ->
    case maps:find(Part, maps:get(partitions, ?MODULE:get())) of
        {ok, #{backup := N}} -> N;
        error -> none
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

update(Map) ->
    gen_server:call(?MODULE, {update, Map}).

broadcast(Map) ->
    ok = update(Map),
    [gen_server:cast({?MODULE, N}, {update, Map}) || N <- maps:get(nodes, Map), N =/= node()],
    ok.

%% ------------------------------------------------------------------ gen_server

init([]) ->
    ets:new(?TAB, [named_table, protected, {read_concurrency, true}]),
    ets:insert(?TAB, {map, fairslot_config:initial_map()}),
    {ok, #{}}.

handle_call({update, Map}, _From, S) ->
    install(Map),
    {reply, ok, S}.

handle_cast({update, Map}, S) ->
    install(Map),
    {noreply, S}.

install(New = #{epoch := E}) ->
    Old = ?MODULE:get(),
    case E > maps:get(epoch, Old) of
        false ->
            ok;
        true ->
            ets:insert(?TAB, {map, New}),
            OldParts = maps:get(partitions, Old),
            maps:foreach(
              fun(P, #{primary := N, backup := B}) ->
                      case maps:get(P, OldParts, undefined) of
                          #{primary := N, backup := B} -> ok;
                          #{primary := N} when N =:= node() -> quietly(fun() -> fairslot_partition:set_backup(P, B) end);
                          #{primary := N} -> ok;
                          _ -> fairslot_events:push(partition_moved, #{epoch => E, partition => P, node => N})
                      end
              end, maps:get(partitions, New)),
            case whereis(fairslot_coordinator) of
                undefined -> ok;
                _ -> quietly(fun() -> fairslot_coordinator:set_epoch(E) end)
            end,
            ok
    end.

quietly(F) ->
    try F() catch _:_ -> ok end.
