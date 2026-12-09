%% Partition state as named tables of key/value pairs, recording every write.
%%
%% The logic modules (fairslot_resources, fairslot_quota) change state only through put/4
%% and del/3. The partition process then takes the recorded writes with take_writes/1 and
%% ships exactly those to the backup (primary-backup replication), which replays them with
%% apply_writes/2. Because timers, quota reservations and request IDs are all plain data in
%% these tables, replicating the writes replicates them too.
-module(fairslot_store).

-export([new/0, get/3, get/4, put/4, del/3, table/2, take_writes/1,
         apply_writes/2, tables/1, from_tables/1]).

-type write() :: {put, atom(), term(), term()} | {del, atom(), term()}.
-type store() :: #{tables := #{atom() => map()}, writes := [write()]}.
-export_type([store/0, write/0]).

new() ->
    #{tables => #{}, writes => []}.

get(T, K, S) ->
    get(T, K, undefined, S).

get(T, K, Default, #{tables := Ts}) ->
    maps:get(K, maps:get(T, Ts, #{}), Default).

put(T, K, V, S = #{tables := Ts, writes := W}) ->
    S#{tables := Ts#{T => (maps:get(T, Ts, #{}))#{K => V}}, writes := [{put, T, K, V} | W]}.

del(T, K, S = #{tables := Ts, writes := W}) ->
    S#{tables := Ts#{T => maps:remove(K, maps:get(T, Ts, #{}))}, writes := [{del, T, K} | W]}.

table(T, #{tables := Ts}) ->
    maps:get(T, Ts, #{}).

%% Writes since the last call, oldest first.
-spec take_writes(store()) -> {[write()], store()}.
take_writes(S = #{writes := W}) ->
    {lists:reverse(W), S#{writes := []}}.

apply_writes(Writes, S) ->
    {_, S2} = take_writes(lists:foldl(fun({put, T, K, V}, Acc) -> put(T, K, V, Acc);
                                         ({del, T, K}, Acc) -> del(T, K, Acc)
                                      end, S, Writes)),
    S2.

tables(#{tables := Ts}) -> Ts.

from_tables(Ts) -> #{tables => Ts, writes => []}.
