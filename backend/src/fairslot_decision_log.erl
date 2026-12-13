%% Decision log of the 2PC coordinator (docs/2pc-protocol.md §4).
%%
%% Owner: Roger. Keeps, per unfinished bundle transaction, whether it has only begun
%% (participants known, no decision: presumed abort) or has a commit decision.
%% append/1 returns only after the entry has also gone through the `replicate` hook, so a
%% decision is replicated before the coordinator sends it.
%%
%% Every back-end node runs this process. On the coordinator's node it is the log; on the
%% others it is a replica that stores what the coordinator sends (to_replicas/1, the hook of
%% the real system: a majority must have the entry). A replica refuses entries with an epoch
%% older than its partition map, so a deposed coordinator cannot decide anything any more. A
%% new coordinator merges all the reachable copies with collect/0 before it starts.
%%
%% The outcome `commit` is remembered for a while after the transaction is done (outcome/1):
%% a participant that took over a prepared hold may still ask.
-module(fairslot_decision_log).
-behaviour(gen_server).

-export([start_link/0, start_link/1, stop/0,
         append/1, lookup/1, outcome/1, pending/0, install/1, to_replicas/1, collect/0]).
-export([init/1, handle_call/3, handle_cast/2]).

-type tx_id() :: binary().
-type participant() :: {atom(), node()}.
-type entry() :: {'begin', tx_id(), [participant()]}
               | {commit, tx_id()}
               | {done, tx_id()}.
-type tx_state() :: {'begin' | commit, [participant()]}.
-export_type([entry/0, tx_state/0]).

-define(REPLICA_TIMEOUT, 1000).
-define(REMEMBER_MS, 3600000).

%% ------------------------------------------------------------------ API

start_link() ->
    start_link(#{}).

%% Opts: #{replicate => fun((entry()) -> ok | {error, term()})}
start_link(Opts) ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, Opts, []).

stop() ->
    gen_server:stop(?MODULE).

-spec append(entry()) -> ok | {error, term()}.
append(Entry) ->
    gen_server:call(?MODULE, {append, Entry}).

-spec lookup(tx_id()) -> {ok, tx_state()} | none.
lookup(TxId) ->
    gen_server:call(?MODULE, {lookup, TxId}).

%% What is known about a transaction, finished ones included.
-spec outcome(tx_id()) -> 'begin' | commit | none.
outcome(TxId) ->
    gen_server:call(?MODULE, {outcome, TxId}).

%% The `replicate` hook of the real system.
to_replicas(Entry) ->
    Others = fairslot_map:up_nodes() -- [node()],
    {Replies, _} = gen_server:multi_call(Others, ?MODULE, {replica, fairslot_map:epoch(), Entry}, ?REPLICA_TIMEOUT),
    case fairslot_map:is_majority(1 + length([ok || {_, ok} <- Replies]), fairslot_map:get()) of
        true -> ok;
        false -> {error, no_majority}
    end.

%% New coordinator: merges the copies of all reachable nodes into this one, and spreads the
%% result, so that another failover finds it complete.
collect() ->
    Others = fairslot_map:up_nodes() -- [node()],
    {Copies, _} = gen_server:multi_call(Others, ?MODULE, dump, ?REPLICA_TIMEOUT),
    [ok = gen_server:call(?MODULE, {merge, Copy}) || {_, Copy} <- Copies],
    _ = gen_server:multi_call(Others, ?MODULE, {merge, gen_server:call(?MODULE, dump)}, ?REPLICA_TIMEOUT),
    ok.

%% Unfinished transactions, for recovery.
-spec pending() -> [{tx_id(), tx_state()}].
pending() ->
    gen_server:call(?MODULE, pending).

%% Replaces the log with a replicated copy (state transfer to a new coordinator).
-spec install(#{tx_id() => tx_state()}) -> ok.
install(Txs) ->
    gen_server:call(?MODULE, {install, Txs}).

%% ------------------------------------------------------------------ gen_server

init(Opts) ->
    {ok, #{txs => #{},
           committed => #{},      % TxId => when it was done
           replicate => maps:get(replicate, Opts, fun(_) -> ok end)}}.

handle_call({append, Entry}, _From, S = #{replicate := Replicate}) ->
    case Replicate(Entry) of
        ok -> {reply, ok, store(Entry, S)};
        {error, _} = Error -> {reply, Error, S}
    end;
handle_call({replica, Epoch, Entry}, _From, S) ->
    case Epoch < fairslot_map:epoch() of
        true -> {reply, {error, stale_epoch}, S};
        false -> {reply, ok, store(Entry, S)}
    end;
handle_call(dump, _From, S) ->
    {reply, maps:with([txs, committed], S), S};
handle_call({merge, #{txs := Txs2, committed := Done2}}, _From, S = #{txs := Txs, committed := Done1}) ->
    Done = maps:merge(Done1, Done2),
    Merged = maps:merge_with(fun(_, {commit, _} = C, _) -> C; (_, _, Other) -> Other end, Txs, Txs2),
    {reply, ok, S#{txs := maps:without(maps:keys(Done), Merged), committed := Done}};
handle_call({outcome, TxId}, _From, S = #{txs := Txs, committed := Done}) ->
    {reply, case {maps:is_key(TxId, Done), Txs} of
                {true, _} -> commit;
                {false, #{TxId := {State, _}}} -> State;
                _ -> none
            end, S};
handle_call({lookup, TxId}, _From, S = #{txs := Txs}) ->
    Reply = case maps:find(TxId, Txs) of
                {ok, State} -> {ok, State};
                error -> none
            end,
    {reply, Reply, S};
handle_call(pending, _From, S = #{txs := Txs}) ->
    {reply, maps:to_list(Txs), S};
handle_call({install, Txs}, _From, S) ->
    {reply, ok, S#{txs := Txs}}.

handle_cast(_Msg, S) ->
    {noreply, S}.

store(Entry = {done, TxId}, S = #{txs := Txs, committed := Done}) ->
    Now = erlang:system_time(millisecond),
    Recent = maps:filter(fun(_, At) -> At > Now - ?REMEMBER_MS end, Done),
    S#{txs := apply_entry(Entry, Txs),
       committed := case Txs of
                        #{TxId := {commit, _}} -> Recent#{TxId => Now};
                        _ -> Recent
                    end};
store(Entry, S = #{txs := Txs}) ->
    S#{txs := apply_entry(Entry, Txs)}.

apply_entry({'begin', TxId, Participants}, Txs) ->
    Txs#{TxId => {'begin', Participants}};
apply_entry({commit, TxId}, Txs) ->
    {_, Participants} = maps:get(TxId, Txs, {'begin', []}),
    Txs#{TxId => {commit, Participants}};
apply_entry({done, TxId}, Txs) ->
    maps:remove(TxId, Txs).
