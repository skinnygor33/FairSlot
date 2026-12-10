%% One partition (a building's rooms, the equipment pool, or a quota shard) on one node,
%% as primary or as backup.
%%
%% Primary: serves the web tier's requests for the partition one at a time (so a slot can
%% never be given twice), answers a repeated request ID with the stored result, and before
%% replying sends the writes of the operation to the backup and waits for its ack. A
%% confirmed booking is therefore always on two nodes, unless the backup is down.
%%
%% Backup: applies the primary's writes in order (`repl`), or a whole snapshot when it has
%% fallen behind. On promote/2 it becomes the primary for a new epoch and re-arms every timer
%% from the replicated state (takeover + timer restart).
%%
%% Replication messages (gen_server calls to the partition's registered name on the backup):
%%   {repl, Epoch, Seq, Writes}       -> ok | {error, need_snapshot} | {error, stale_epoch}
%%   {snapshot, Epoch, Seq, Tables}   -> ok | {error, stale_epoch}
%%   get_snapshot                     -> {Seq, Tables}   (a restarted primary recovers from its backup)
%%
%% Booking history (async history to SQL): the booking rules queue a record in the replicated
%% `history` table with every status change. The primary sends the queue every
%% history_flush_ms to the mailbox `history` on the web node(s):
%%   {history, WebNode} ! {fs_history, self(), [Record#{key => Key}]}
%% and deletes the records the web tier acks, after writing them to SQL:
%%   PartitionPid ! {fs_history_ack, [Key]}
%% Unacked records are resent after history_retry_ms, also by a backup that took over; the
%% web tier writes idempotently, so a record sent twice does no harm.
-module(fairslot_partition).
-behaviour(gen_server).

-export([start_link/1, name/1, promote/2, set_backup/2, info/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-define(READ_OPS, [availability, quota]).
-define(TRANSIENT, [unavailable, stale_epoch]).   % not stored: a resend runs the op again

%% ------------------------------------------------------------------ API

start_link(Part) ->
    gen_server:start_link({local, name(Part)}, ?MODULE, Part, []).

name(Part) ->
    binary_to_atom(<<"fairslot_p_", Part/binary>>).

%% Takeover: this node's backup becomes the primary from Epoch on.
promote(Part, Epoch) ->
    gen_server:call(name(Part), {promote, Epoch}).

%% Backup reassignment (none | node()); the new backup gets a snapshot on the next write.
set_backup(Part, Node) ->
    gen_server:call(name(Part), {set_backup, Node}).

%% For tests and debugging.
info(Part) ->
    gen_server:call(name(Part), info).

%% ------------------------------------------------------------------ gen_server

init(Part) ->
    Map = fairslot_map:get(),
    #{primary := Primary, backup := Backup} = maps:get(Part, maps:get(partitions, Map)),
    Role = if Primary =:= node() -> primary; true -> backup end,
    Kind = fairslot_config:kind(Part),
    S0 = #{part => Part,
           kind => Kind,
           mod => case Kind of resources -> fairslot_resources; quota -> fairslot_quota end,
           known => [R || {R, P} <- maps:to_list(maps:get(resources, Map)), P =:= Part],
           role => Role,
           epoch => maps:get(epoch, Map),
           backup => if Role =:= primary -> Backup; true -> none end,
           store => fairslot_store:new(),
           seq => 0,
           timers => #{},
           hist_sent => #{}},     % history key => when it was last sent (not replicated)
    S1 = case Role of
             primary -> recover_from_backup(S0);
             backup -> S0
         end,
    {ok, start_serving(S1)}.

%% A primary that restarts (crash of this process, not of the node) reloads the state its
%% backup still has, instead of starting empty.
recover_from_backup(S = #{backup := none}) ->
    S;
recover_from_backup(S = #{backup := B, part := P}) ->
    try gen_server:call({name(P), B}, get_snapshot, 1000) of
        {Seq, Tables} when Seq > 0 -> S#{store := fairslot_store:from_tables(Tables), seq := Seq};
        _ -> S
    catch
        exit:_ -> S
    end.

%% Arms every timer the state implies and resends unconfirmed quota refunds.
start_serving(S = #{role := primary, mod := Mod, store := St}) ->
    S1 = lists:foldl(fun({timer, Key, At}, Acc) -> arm(Key, At, Acc) end, S, Mod:timers(ctx(S), St)),
    resend_refunds(S1),
    erlang:send_after(fairslot_config:get(refund_retry_ms), self(), retry_refunds),
    erlang:send_after(fairslot_config:get(history_flush_ms), self(), flush_history),
    S1;
start_serving(S) ->
    S.

%% ---- replication, backup side

handle_call({repl, Epoch, _Seq, _Writes}, _From, S = #{epoch := E}) when Epoch < E ->
    {reply, {error, stale_epoch}, S};
handle_call({repl, _Epoch, Seq, Writes}, _From, S = #{role := backup, seq := Cur, store := St})
  when Seq =:= Cur + 1 ->
    {reply, ok, S#{store := fairslot_store:apply_writes(Writes, St), seq := Seq}};
handle_call({repl, _Epoch, _Seq, _Writes}, _From, S = #{role := backup}) ->
    {reply, {error, need_snapshot}, S};
handle_call({snapshot, Epoch, _Seq, _Tables}, _From, S = #{epoch := E}) when Epoch < E ->
    {reply, {error, stale_epoch}, S};
handle_call({snapshot, _Epoch, Seq, Tables}, _From, S = #{role := backup}) ->
    {reply, ok, S#{store := fairslot_store:from_tables(Tables), seq := Seq}};
handle_call({R, _, _, _}, _From, S = #{role := primary}) when R =:= repl; R =:= snapshot ->
    {reply, {error, not_backup}, S};
handle_call(get_snapshot, _From, S = #{seq := Seq, store := St}) ->
    {reply, {Seq, fairslot_store:tables(St)}, S};

%% ---- takeover and reassignment

handle_call({promote, Epoch}, _From, S = #{role := primary}) ->
    {reply, ok, S#{epoch := max(Epoch, maps:get(epoch, S))}};
handle_call({promote, Epoch}, _From, S) ->
    logger:notice("fairslot: ~ts taking over as primary on ~p (epoch ~p)", [maps:get(part, S), node(), Epoch]),
    {reply, ok, start_serving(S#{role := primary, epoch := Epoch, backup := none})};
handle_call({set_backup, Node}, _From, S = #{role := primary}) ->
    {reply, ok, S#{backup := Node}};
handle_call({set_backup, _Node}, _From, S) ->
    {reply, {error, not_primary}, S};
handle_call(info, _From, S = #{store := St}) ->
    {reply, (maps:with([part, kind, role, epoch, backup, seq], S))#{tables => fairslot_store:tables(St)}, S};

%% ---- quota shard: reservations from resource partitions

handle_call({reserve, _Id, _User, _Hours}, _From, S = #{role := backup}) ->
    {reply, {error, not_primary}, S};
handle_call({reserve, Id, User, Hours}, _From, S = #{kind := quota, store := St}) ->
    {Reply, St1} = fairslot_quota:reserve(Id, User, Hours, ctx(S), St),
    {reply, Reply, commit(St1, [], S)};

%% ---- 2PC participant (the gateway calls each local partition)

handle_call({prepare, _Epoch, _TxId, _User, _Items}, _From, S = #{role := backup}) ->
    {reply, {no, {wrong_owner, fairslot_map:epoch()}}, S};
handle_call({prepare, Epoch, _TxId, _User, _Items}, _From, S = #{epoch := E}) when Epoch < E ->
    {reply, {no, stale_epoch}, S};
handle_call({prepare, _Epoch, TxId, User, Items}, _From, S = #{mod := Mod, store := St, known := Known, kind := Kind}) ->
    case Kind =:= resources andalso [R || {R, _} <- Items, not lists:member(R, Known)] of
        [Unknown | _] ->
            {reply, {no, {not_found, Unknown}}, S};
        _ ->
            {Vote, St1, Fx} = Mod:prepare(TxId, User, Items, ctx(S), St),
            {reply, Vote, commit(St1, Fx, S)}
    end;
handle_call({decide, _Decision, _TxId}, _From, S = #{role := backup}) ->
    {reply, {error, not_primary}, S};
handle_call({decide, Decision, TxId}, _From, S) ->
    {Ids, S1} = decide(Decision, TxId, S),
    {reply, {ok, Ids}, S1}.

handle_cast(_Msg, S) ->
    {noreply, S}.

%% ---- requests from the web tier (through the gateway)

handle_info({fs_req, ReqId, _Epoch, From, _User, _Op}, S = #{role := backup}) ->
    reply(From, ReqId, {error, {wrong_owner, fairslot_map:epoch()}}),
    {noreply, S};
handle_info({fs_req, ReqId, Epoch, From, _User, _Op}, S = #{epoch := E}) when Epoch < E ->
    reply(From, ReqId, {error, stale_epoch}),
    {noreply, S};
handle_info({fs_req, ReqId, _Epoch, From, User, Op}, S = #{store := St}) ->
    Name = element(1, Op),
    case lists:member(Name, ?READ_OPS) of
        true ->
            reply(From, ReqId, read(User, Op, S)),
            {noreply, S};
        false ->
            case fairslot_store:get(done, ReqId, St) of
                {Result, _At} ->
                    reply(From, ReqId, Result),           % duplicate: stored result, not applied again
                    {noreply, S};
                undefined ->
                    {Result, St1, Fx} = execute(ReqId, User, Op, S),
                    St2 = case Result of
                              {error, R} when is_atom(R) -> maybe_store(lists:member(R, ?TRANSIENT), ReqId, Result, St1, S);
                              _ -> maybe_store(false, ReqId, Result, St1, S)
                          end,
                    S1 = commit(St2, [], S),               % replicated before the reply
                    reply(From, ReqId, Result),
                    {noreply, effects(Fx, S1)}
            end
    end;

%% ---- quota refunds

handle_info({quota_release, Id, Token, ReplyTo}, S = #{kind := quota, role := primary, store := St}) ->
    S1 = commit(fairslot_quota:release(Id, Token, St), [], S),
    ReplyTo ! {quota_released, Id, Token},
    {noreply, S1};
handle_info({quota_released, Id, Token}, S = #{role := primary, store := St}) ->
    case fairslot_store:get(refund, {Id, Token}, St) of
        undefined -> {noreply, S};
        _ -> {noreply, commit(fairslot_store:del(refund, {Id, Token}, St), [], S)}
    end;
handle_info(retry_refunds, S = #{role := primary}) ->
    resend_refunds(S),
    erlang:send_after(fairslot_config:get(refund_retry_ms), self(), retry_refunds),
    {noreply, S};

%% ---- booking history to SQL (through the web tier)

handle_info(flush_history, S = #{role := primary}) ->
    erlang:send_after(fairslot_config:get(history_flush_ms), self(), flush_history),
    {noreply, flush_history(S)};
handle_info({fs_history_ack, Keys}, S = #{role := primary, store := St, hist_sent := Sent}) when is_list(Keys) ->
    St1 = lists:foldl(fun(K, Acc) ->
                              case fairslot_store:get(history, K, Acc) of
                                  undefined -> Acc;
                                  _ -> fairslot_store:del(history, K, Acc)
                              end
                      end, St, Keys),
    {noreply, commit(St1, [], S#{hist_sent := maps:without(Keys, Sent)})};

%% ---- timers

handle_info({timer, Key, At}, S = #{role := primary, timers := Ts}) ->
    case maps:find(Key, Ts) of
        {ok, {At, _Ref}} -> {noreply, fire(Key, S#{timers := maps:remove(Key, Ts)})};
        _ -> {noreply, S}                                 % replaced by a newer timer
    end;

%% ---- 2PC: the coordinator answered our query about a prepared transaction

handle_info({fs_2pc, decision, TxId, Decision}, S = #{role := primary}) ->
    {_Ids, S1} = decide(Decision, TxId, S),
    {noreply, S1};

handle_info(_Other, S) ->
    {noreply, S}.

%% ------------------------------------------------------------------ operations

read(User, {availability, ResId, DayStart}, S = #{known := Known, store := St}) when is_integer(DayStart) ->
    case lists:member(ResId, Known) of
        true -> fairslot_resources:availability(User, ResId, DayStart, ctx(S), St);
        false -> {error, not_found}
    end;
read(User, {quota}, S = #{kind := quota, store := St}) ->
    fairslot_quota:usage(User, ctx(S), St);
read(_User, Op, _S) ->
    bad_op(Op).

execute(ReqId, User, {hold, ResId, Start}, S = #{known := Known, store := St}) when is_integer(Start) ->
    Ctx = ctx(S),
    case lists:member(ResId, Known) of
        false ->
            {{error, not_found}, St, []};
        true ->
            case fairslot_resources:check_hold(User, ResId, Start, Ctx, St) of
                {error, R} -> {{error, R}, St, []};
                ok ->
                    %% quota first, then the slot (proposal §4); the reservation is keyed by
                    %% the request ID, so a resend after a failover does not count twice
                    case reserve_quota(ReqId, User, S) of
                        ok -> fairslot_resources:hold(User, ResId, Start, ReqId, Ctx, St);
                        {error, R} -> {{error, R}, St, []}
                    end
            end
    end;
execute(_ReqId, User, {release, Id}, S = #{store := St}) ->
    fairslot_resources:release(User, Id, ctx(S), St);
execute(_ReqId, User, {confirm, Id}, S = #{store := St}) ->
    fairslot_resources:confirm(User, Id, ctx(S), St);
execute(_ReqId, User, {cancel, Id}, S = #{store := St}) ->
    fairslot_resources:cancel(User, Id, ctx(S), St);
execute(_ReqId, User, {check_in, Id}, S = #{store := St}) ->
    fairslot_resources:check_in(User, Id, ctx(S), St);
execute(_ReqId, User, {join_waitlist, ResId, Start}, S = #{known := Known, store := St}) when is_integer(Start) ->
    case lists:member(ResId, Known) of
        true -> fairslot_resources:join_waitlist(User, ResId, Start, ctx(S), St);
        false -> {{error, not_found}, St, []}
    end;
execute(ReqId, User, {accept_offer, Id}, S = #{store := St}) ->
    Ctx = ctx(S),
    case fairslot_resources:check_accept(User, Id, Ctx, St) of
        {error, R} -> {{error, R}, St, []};
        ok ->
            case reserve_quota(ReqId, User, S) of
                ok -> fairslot_resources:accept_offer(User, Id, ReqId, Ctx, St);
                {error, R} -> {{error, R}, St, []}
            end
    end;
execute(_ReqId, User, {decline_offer, Id}, S = #{store := St}) ->
    fairslot_resources:decline_offer(User, Id, ctx(S), St);
execute(_ReqId, _User, Op, #{store := St}) ->
    {bad_op(Op), St, []}.

bad_op(Op) ->
    {error, {bad_request, iolist_to_binary(io_lib:format("unsupported op ~0p", [Op]))}}.

%% Asks the user's quota shard (possibly on another node) to reserve one hour.
reserve_quota(ResvId, User, _S) ->
    Q = fairslot_config:quota_partition(User),
    case fairslot_map:owner(Q) of
        undefined ->
            {error, unavailable};
        Node ->
            try gen_server:call({name(Q), Node}, {reserve, ResvId, User, 1}, fairslot_config:get(quota_timeout)) of
                ok -> ok;
                {error, quota_exceeded} -> {error, quota_exceeded};
                {error, _} -> {error, unavailable}
            catch
                exit:_ -> {error, unavailable}
            end
    end.

maybe_store(true, _ReqId, _Result, St, _S) ->
    St;
maybe_store(false, ReqId, Result, St, S) ->
    fairslot_store:put(done, ReqId, {Result, now_ms(S)}, St).

decide(Decision, TxId, S = #{mod := Mod, store := St}) ->
    {Ids, St1, Fx} = case Decision of
                         commit -> Mod:commit(TxId, ctx(S), St);
                         abort -> Mod:abort(TxId, ctx(S), St)
                     end,
    S1 = commit(St1, [], S),
    {Ids, effects(Fx, S1)}.

fire({tx_query, TxId}, S = #{mod := Mod, store := St, epoch := E}) ->
    case Mod:tx_prepared(TxId, St) of
        true ->
            %% prepared for too long: ask the current coordinator, and keep asking
            {fairslot_coordinator, fairslot_map:coordinator()} ! {fs_2pc, query, E, TxId, self()},
            arm({tx_query, TxId}, now_ms(S) + fairslot_config:get(query_after_ms), S);
        false ->
            S
    end;
fire(Key, S = #{kind := resources, store := St}) ->
    {St1, Fx} = fairslot_resources:timeout(Key, ctx(S), St),
    effects(Fx, commit(St1, [], S)).

%% ------------------------------------------------------------------ replication, primary side

%% Takes the store's writes, ships them to the backup and waits for its ack. A backup that
%% cannot be reached is dropped (the partition keeps serving alone) until it is reassigned.
commit(St0, Fx, S) ->
    {Writes, St} = fairslot_store:take_writes(St0),
    S1 = case Writes of
             [] -> S#{store := St};
             _ -> replicate(Writes, S#{store := St})
         end,
    effects(Fx, S1).

replicate(_Writes, S = #{backup := none, seq := Seq}) ->
    S#{seq := Seq + 1};
replicate(Writes, S = #{backup := B, part := P, epoch := E, seq := Seq, store := St}) ->
    Timeout = fairslot_config:get(repl_timeout),
    Next = Seq + 1,
    try gen_server:call({name(P), B}, {repl, E, Next, Writes}, Timeout) of
        ok ->
            S#{seq := Next};
        {error, need_snapshot} ->
            ok = gen_server:call({name(P), B}, {snapshot, E, Next, fairslot_store:tables(St)}, Timeout),
            S#{seq := Next};
        {error, Reason} ->
            logger:warning("fairslot: backup ~p of ~ts refused replication: ~p", [B, P, Reason]),
            S#{seq := Next, backup := none}
    catch
        exit:{noproc, _} ->
            %% backup node up but its partition not started yet: it gets a snapshot next time
            S#{seq := Next};
        exit:Reason ->
            logger:warning("fairslot: backup ~p of ~ts unreachable (~0p), serving without it", [B, P, Reason]),
            S#{seq := Next, backup := none}
    end.

%% ------------------------------------------------------------------ effects

effects(Fx, S) ->
    lists:foldl(fun effect/2, S, Fx).

effect({event, Type, Data}, S) ->
    fairslot_events:push(Type, Data),
    S;
effect({timer, Key, At}, S) ->
    arm(Key, At, S);
effect({refund, Id, Token, User}, S) ->
    send_refund(Id, Token, User),
    S.

arm(Key, At, S = #{timers := Ts}) ->
    case maps:find(Key, Ts) of
        {ok, {_, OldRef}} -> erlang:cancel_timer(OldRef);
        error -> ok
    end,
    Ref = erlang:send_after(max(0, At - now_ms(S)), self(), {timer, Key, At}),
    S#{timers := Ts#{Key => {At, Ref}}}.

send_refund(Id, Token, User) ->
    Q = fairslot_config:quota_partition(User),
    case fairslot_map:owner(Q) of
        undefined -> ok;
        Node -> {name(Q), Node} ! {quota_release, Id, Token, self()}
    end.

%% Sends the queued history records not sent in the last history_retry_ms.
flush_history(S = #{store := St, hist_sent := Sent}) ->
    Now = now_ms(S),
    Retry = fairslot_config:get(history_retry_ms),
    Due = [{K, R} || {K, R} <- lists:sort(maps:to_list(fairslot_store:table(history, St))),
                     Now - maps:get(K, Sent, Now - Retry) >= Retry],
    case lists:sublist(Due, fairslot_config:get(history_batch)) of
        [] ->
            S;
        Batch ->
            Msg = {fs_history, self(), [R#{key => K} || {K, R} <- Batch]},
            case fairslot_events:send_to_web(history, Msg) of
                0 -> S;                                   % no web node known yet: try later
                _ -> S#{hist_sent := maps:merge(Sent, maps:from_list([{K, Now} || {K, _} <- Batch]))}
            end
    end.

resend_refunds(#{store := St}) ->
    maps:foreach(fun({Id, Token}, User) -> send_refund(Id, Token, User) end,
                 fairslot_store:table(refund, St)).

%% ------------------------------------------------------------------ helpers

reply(From, ReqId, Result) ->
    From ! {fs_reply, ReqId, Result},
    ok.

ctx(#{part := P} = S) ->
    #{now => now_ms(S), partition => P, cfg => fun fairslot_config:get/1}.

now_ms(_S) ->
    erlang:system_time(millisecond).
