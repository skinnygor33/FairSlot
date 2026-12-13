%% One partition (a building's rooms, the equipment pool, or a quota shard) on one node,
%% as primary or as backup.
%%
%% Primary: serves the web tier's requests for the partition one at a time (so a slot can
%% never be given twice), answers a repeated request ID with the stored result, and before
%% replying sends the writes of the operation to the backup and waits for its ack. Without
%% that ack the operation did not happen: its writes are dropped and the answer is
%% `unavailable`. So a confirmed booking is always on two nodes, and an isolated primary
%% cannot accept anything. If the backup is really down, the coordinator names another one
%% within moments (fairslot_failover) and the primary goes on with that.
%%
%% Backup: applies the primary's writes in order (`repl`), or a whole snapshot when it has
%% fallen behind or is new. A node that is `joining` (fairslot_failover) works the same way,
%% and becomes the backup once it has everything.
%%
%% The role comes from the partition map: every message is handled after looking at the map
%% (sync_role/1), so there is no moment in which a process acts on an old role. A backup that
%% becomes primary re-arms every timer from the replicated state. A process that starts empty
%% (`loaded` is false) and is primary first looks for a copy of the state on the other nodes,
%% and serves only then (`ready`).
%%
%% Replication messages (gen_server calls to the partition's registered name on the backup):
%%   {repl, Epoch, Seq, Writes}       -> ok | {error, need_snapshot | stale_epoch | not_backup}
%%   {snapshot, Epoch, Seq, Tables}   -> ok | {error, stale_epoch | not_backup}
%%   get_snapshot                     -> {Role, Loaded, Seq, Tables}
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

-export([start_link/1, name/1, refresh/1, is_synced/3, info/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-define(READ_OPS, [availability, quota]).
-define(TRANSIENT, [unavailable, stale_epoch]).   % not stored: a resend runs the op again
-define(CALL_MS, 500).                            % one try to reach the backup
-define(RETRY_MS, 100).                           % reload / state transfer that did not work

%% ------------------------------------------------------------------ API

start_link(Part) ->
    gen_server:start_link({local, name(Part)}, ?MODULE, Part, []).

name(Part) ->
    binary_to_atom(<<"fairslot_p_", Part/binary>>).

%% The partition map changed: look at it now instead of at the next message.
refresh(Part) ->
    name(Part) ! refresh,
    ok.

%% Does Node hold everything the primary of Part (on Primary) has? Once the primary has said
%% yes, it acknowledges nothing any more that Node does not have.
is_synced(Part, Primary, Node) ->
    try gen_server:call({name(Part), Primary}, {is_synced, Node}, ?CALL_MS)
    catch exit:_ -> false
    end.

%% For tests and debugging.
info(Part) ->
    gen_server:call(name(Part), info).

%% ------------------------------------------------------------------ gen_server

init(Part) ->
    Kind = fairslot_config:kind(Part),
    Resources = maps:get(resources, fairslot_map:get()),
    {ok, sync_role(#{part => Part,
                     kind => Kind,
                     mod => case Kind of resources -> fairslot_resources; quota -> fairslot_quota end,
                     known => [R || {R, P} <- maps:to_list(Resources), P =:= Part],
                     role => starting,   % starting | primary | backup | none
                     ready => false,     % primary only: has its state and may serve
                     epoch => 0,         % of the map this process last looked at
                     since => 0,         % epoch at which it became primary (older requests are refused)
                     loaded => false,    % the store is a real copy, not just empty
                     synced => [],       % nodes that have everything up to seq
                     store => fairslot_store:new(),
                     seq => 0,
                     timers => #{},
                     retry => none,      % timer of the next retry_sync
                     hist_sent => #{}})}.     % history key => when it was last sent (not replicated)

%% Takes over the role the current map gives this node.
sync_role(S = #{part := P, epoch := E0, role := Role0, loaded := Loaded}) ->
    case fairslot_map:assignment(P) of
        {primary, _, _, E0} ->
            S;
        {primary, _, _, E} when Role0 =:= primary ->
            push_state(S#{epoch := E});
        {primary, _, _, E} when Loaded, Role0 =:= backup ->
            logger:notice("fairslot: ~ts taking over as primary on ~p (epoch ~p)", [P, node(), E]),
            push_state(start_serving(S#{role := primary, epoch := E, since := E}));
        {primary, _, _, E} ->
            reload(S#{role := primary, epoch := E, since := E});
        {_, E0} ->
            S;
        {Role, E} ->                                      % backup | none
            S1 = stop_serving(S),
            S1#{role := Role, epoch := E, loaded := Loaded andalso Role =:= backup}
    end.

%% A primary that starts empty (its process or its node restarted) gets the state from a node
%% that still has it. It must not serve before: the others may know bookings.
reload(S = #{part := P}) ->
    case fairslot_map:assignment(P) of
        {primary, B, J, E} -> reload(B, J, E, S);
        _ -> retry(S)                      % the map has changed since: sync_role/1 will see it
    end.

reload(B, J, E, S = #{part := P}) ->
    Others = fairslot_map:up_nodes() -- [node()],
    {Copies, _} = gen_server:multi_call(Others, name(P), get_snapshot, ?CALL_MS),
    Loaded = [{Seq, Tables} || {_, {backup, true, Seq, Tables}} <- Copies],
    %% the backup has answered (or the coordinator has given it up, and another node joins)
    Asked = B =:= none orelse lists:keymember(B, 1, Copies) orelse (J =/= none andalso not lists:member(B, Others)),
    case [N || {N, {primary, _, _, _}} <- Copies] of
        [] when Loaded =/= [] ->
            {Seq, Tables} = lists:last(lists:keysort(1, Loaded)),
            push_state(start_serving(S#{seq := Seq, store := fairslot_store:from_tables(Tables)}));
        [] when Asked ->
            E > 1 andalso logger:warning("fairslot: no copy of ~ts found, starting empty (epoch ~p)", [P, E]),
            push_state(start_serving(S));
        _ ->
            retry(S)                       % no backup yet, or our map is older than another primary
    end.

%% State transfer: the backup and the joining node get the state at once, not with the next
%% booking. It tries until they have it: their link may come up a little after the map.
push_state(S = #{ready := false}) ->
    S;
push_state(S = #{part := P}) ->
    case fairslot_map:assignment(P) of
        {primary, B, J, E} -> push_state(B, J, E, S);
        _ -> S                             % deposed meanwhile
    end.

push_state(B, J, E, S = #{part := P, synced := Synced}) ->
    Keep = [N || N <- Synced, N =:= B orelse N =:= J],
    Missing = lists:usort([B, J]) -- [none | Keep],
    New = [N || N <- Missing, call_copy(N, snapshot_msg(E, S), ?CALL_MS, S) =:= ok],
    lists:member(J, New) andalso ({fairslot_failover, fairslot_map:coordinator()} ! {joined, P}),
    S1 = S#{synced := New ++ Keep},
    case New of
        Missing -> S1;
        _ -> retry(S1)
    end.

snapshot_msg(E, #{seq := Seq, store := St}) ->
    {snapshot, E, Seq, fairslot_store:tables(St)}.

retry(S = #{retry := Old}) ->
    is_reference(Old) andalso erlang:cancel_timer(Old),
    S#{retry := erlang:send_after(?RETRY_MS, self(), retry_sync)}.

%% Arms every timer the state implies and resends unconfirmed quota refunds.
start_serving(S0 = #{role := primary, mod := Mod, store := St}) ->
    S = S0#{ready := true, loaded := true, synced := []},
    S1 = lists:foldl(fun({timer, Key, At}, Acc) -> arm(Key, At, Acc) end, S, Mod:timers(ctx(S), St)),
    resend_to_quota(S1),
    every(quota_retry, refund_retry_ms, every(flush_history, history_flush_ms, S1)).

%% Not primary any more: the new one has the timers (and the state, if this is now its backup).
stop_serving(S = #{timers := Ts}) ->
    [erlang:cancel_timer(Ref) || {_At, Ref} <- maps:values(Ts)],
    S#{ready := false, synced := [], timers := #{}, hist_sent := #{}}.

%% A periodic job is a timer like the others, so losing the role stops it.
every(Job, IntervalKey, S) ->
    arm({every, Job}, now_ms() + fairslot_config:get(IntervalKey), S).

handle_call(Msg, From, S) -> call(Msg, From, sync_role(S)).

handle_info(Msg, S) -> info(Msg, sync_role(S)).

handle_cast(_Msg, S) ->
    {noreply, S}.

%% ---- replication, backup side

call({R, Epoch, _, _}, _From, S = #{epoch := E}) when Epoch < E, R =:= repl orelse R =:= snapshot ->
    {reply, {error, stale_epoch}, S};
call({R, _, _, _}, _From, S = #{role := Role}) when Role =/= backup, R =:= repl orelse R =:= snapshot ->
    {reply, {error, not_backup}, S};
call({repl, _Epoch, Seq, Writes}, _From, S = #{loaded := true, seq := Cur, store := St}) when Seq =:= Cur + 1 ->
    {reply, ok, S#{store := fairslot_store:apply_writes(Writes, St), seq := Seq}};
call({repl, _Epoch, _Seq, _Writes}, _From, S) ->
    {reply, {error, need_snapshot}, S};
call({snapshot, _Epoch, Seq, Tables}, _From, S) ->
    {reply, ok, S#{store := fairslot_store:from_tables(Tables), seq := Seq, loaded := true}};
call(get_snapshot, _From, S = #{role := Role, loaded := Loaded, seq := Seq, store := St}) ->
    {reply, {Role, Loaded, Seq, fairslot_store:tables(St)}, S};

call({is_synced, Node}, _From, S = #{role := Role, ready := Ready, synced := Synced}) ->
    {reply, Role =:= primary andalso Ready andalso lists:member(Node, Synced), S};
call(info, _From, S = #{store := St}) ->
    {reply, (maps:with([part, kind, role, ready, loaded, epoch, synced, seq], S))#{tables => fairslot_store:tables(St)}, S};

%% ---- primary that has not reloaded its state yet

call(_Msg, _From, S = #{role := primary, ready := false}) ->
    {reply, {error, unavailable}, S};

%% ---- quota shard: reservations from resource partitions

call({reserve, _Id, _User, _Hours}, _From, S = #{role := Role}) when Role =/= primary ->
    {reply, {error, not_primary}, S};
call({reserve, Id, User, Hours}, _From, S = #{kind := quota, store := St}) ->
    {Reply, St1} = fairslot_quota:reserve(Id, User, Hours, ctx(S), St),
    reply_after_commit(Reply, {error, unavailable}, St1, [], S);

%% ---- 2PC participant (the gateway calls each local partition)

call({prepare, _Epoch, _TxId, _User, _Items}, _From, S = #{role := Role}) when Role =/= primary ->
    {reply, {no, {wrong_owner, fairslot_map:epoch()}}, S};
call({prepare, Epoch, _TxId, _User, _Items}, _From, S = #{since := E}) when Epoch < E ->
    {reply, {no, stale_epoch}, S};
call({prepare, _Epoch, TxId, User, Items}, _From, S = #{mod := Mod, store := St, known := Known, kind := Kind}) ->
    case Kind =:= resources andalso [R || {R, _} <- Items, not lists:member(R, Known)] of
        [Unknown | _] ->
            {reply, {no, {not_found, Unknown}}, S};
        _ ->
            {Vote, St1, Fx} = Mod:prepare(TxId, User, Items, ctx(S), St),
            reply_after_commit(Vote, {no, unavailable}, St1, Fx, S)
    end;
call({decide, _Decision, _TxId}, _From, S = #{role := Role}) when Role =/= primary ->
    {reply, {error, not_primary}, S};
call({decide, Decision, TxId}, _From, S) ->
    case decide(Decision, TxId, S) of
        {ok, Ids, S1} -> {reply, {ok, Ids}, S1};
        {error, _} = E -> {reply, E, S}
    end.

reply_after_commit(Reply, Failed, St1, Fx, S) ->
    case commit(St1, Fx, S) of
        {ok, S1} -> {reply, Reply, S1};
        {error, _} -> {reply, Failed, S}
    end.

%% ---- role changes and state transfer

info(refresh, S) ->
    {noreply, S};                                          % sync_role did it
info(retry_sync, S = #{role := primary, ready := false}) ->
    {noreply, reload(S)};
info(retry_sync, S = #{role := primary}) ->
    {noreply, push_state(S)};

%% ---- requests from the web tier (through the gateway)

info({fs_req, ReqId, _Epoch, From, _User, _Op}, S = #{role := Role}) when Role =/= primary ->
    reply(From, ReqId, {error, {wrong_owner, fairslot_map:epoch()}}),
    {noreply, S};
info({fs_req, ReqId, _Epoch, From, _User, _Op}, S = #{ready := false}) ->
    reply(From, ReqId, {error, unavailable}),
    {noreply, S};
info({fs_req, ReqId, Epoch, From, _User, _Op}, S = #{since := E}) when Epoch < E ->
    reply(From, ReqId, {error, stale_epoch}),
    {noreply, S};
info({fs_req, ReqId, _Epoch, From, User, Op}, S = #{store := St}) ->
    case lists:member(element(1, Op), ?READ_OPS) of
        true ->
            reply(From, ReqId, read(User, Op, S)),
            {noreply, S};
        false ->
            case fairslot_store:get(done, ReqId, St) of
                {Result, _At} ->
                    %% duplicate: stored result, not applied again. After a takeover the result may
                    %% be one the old primary never got acknowledged: only once it is on two nodes
                    reply(From, ReqId, case is_replicated(S) of true -> Result; false -> {error, unavailable} end),
                    {noreply, S};
                undefined ->
                    {Result, St1, Fx} = execute(ReqId, User, Op, S),
                    case commit(store_result(ReqId, Result, St1), Fx, S) of
                        {ok, S1} ->                        % replicated before the reply
                            reply(From, ReqId, Result),
                            {noreply, S1};
                        {error, _} ->
                            reply(From, ReqId, {error, unavailable}),
                            {noreply, S}
                    end
            end
    end;

%% ---- quota shard: hours given back and no-shows, resent by the resource partition until acked

info({quota_release, Id, Token, ReplyTo}, S = #{kind := quota, role := primary, ready := true, store := St}) ->
    ack_after_commit(ReplyTo, {quota_acked, refund, {Id, Token}}, fairslot_quota:release(Id, Token, St), S);
info({quota_no_show, BookingId, User, At, ReplyTo}, S = #{kind := quota, role := primary, ready := true, store := St}) ->
    ack_after_commit(ReplyTo, {quota_acked, strike, BookingId},
                     fairslot_quota:no_show(BookingId, User, At, ctx(S), St), S);
info({quota_acked, Table, Key}, S = #{role := primary, ready := true}) ->
    {noreply, forget(Table, [Key], S)};

%% ---- booking history to SQL (through the web tier)

info({fs_history_ack, Keys}, S = #{role := primary, ready := true, hist_sent := Sent}) when is_list(Keys) ->
    {noreply, forget(history, Keys, S#{hist_sent := maps:without(Keys, Sent)})};

%% ---- timers

info({timer, Key, At}, S = #{role := primary, ready := true, timers := Ts}) ->
    case maps:find(Key, Ts) of
        {ok, {At, _Ref}} -> {noreply, fire(Key, S#{timers := maps:remove(Key, Ts)})};
        _ -> {noreply, S}                                 % replaced by a newer timer
    end;

%% ---- 2PC: the coordinator answered our query about a prepared transaction

info({fs_2pc, decision, TxId, Decision}, S = #{role := primary, ready := true}) ->
    case decide(Decision, TxId, S) of
        {ok, _Ids, S1} -> {noreply, S1};
        {error, _} -> {noreply, S}                        % asked again by the tx_query timer
    end;

info(_Other, S) ->
    {noreply, S}.

ack_after_commit(To, Ack, St1, S) ->
    case commit(St1, [], S) of
        {ok, S1} -> To ! Ack, {noreply, S1};
        {error, _} -> {noreply, S}                        % no ack: it will be resent
    end.

%% Deletes outbox records the receiver has confirmed.
forget(Table, Keys, S = #{store := St}) ->
    Known = [K || K <- Keys, fairslot_store:get(Table, K, St) =/= undefined],
    case commit(lists:foldl(fun(K, Acc) -> fairslot_store:del(Table, K, Acc) end, St, Known), [], S) of
        {ok, S1} -> S1;
        {error, _} -> S                                   % sent and acked again later
    end.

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

%% Every outcome is stored under its request ID, errors too, except the transient ones.
store_result(ReqId, Result, St) ->
    case Result of
        {error, R} when is_atom(R) ->
            case lists:member(R, ?TRANSIENT) of
                true -> St;
                false -> fairslot_store:put(done, ReqId, {Result, now_ms()}, St)
            end;
        _ ->
            fairslot_store:put(done, ReqId, {Result, now_ms()}, St)
    end.

decide(Decision, TxId, S = #{mod := Mod, store := St}) ->
    {Ids, St1, Fx} = case Decision of
                         commit -> Mod:commit(TxId, ctx(S), St);
                         abort -> Mod:abort(TxId, ctx(S), St)
                     end,
    case commit(St1, Fx, S) of
        {ok, S1} -> {ok, Ids, S1};
        {error, _} = E -> E
    end.

fire({every, quota_retry}, S) ->
    resend_to_quota(S),
    every(quota_retry, refund_retry_ms, S);
fire({every, flush_history}, S) ->
    every(flush_history, history_flush_ms, flush_history(S));
fire({tx_query, TxId}, S = #{mod := Mod, store := St, epoch := E}) ->
    case Mod:tx_prepared(TxId, St) of
        true ->
            %% prepared for too long: ask the current coordinator, and keep asking
            {fairslot_coordinator, fairslot_map:coordinator()} ! {fs_2pc, query, E, TxId, self()},
            arm({tx_query, TxId}, now_ms() + fairslot_config:get(query_after_ms), S);
        false ->
            S
    end;
fire(Key, S = #{kind := resources, store := St}) ->
    {St1, Fx} = fairslot_resources:timeout(Key, ctx(S), St),
    case commit(St1, Fx, S) of
        {ok, S1} -> S1;
        {error, _} -> arm(Key, now_ms() + ?CALL_MS, S)    % no backup right now: try again
    end.

%% ------------------------------------------------------------------ replication, primary side

%% Takes the store's writes, gets them acked by the backup, and only then carries out the
%% effects. On an error nothing has changed: the caller keeps its old state.
commit(St0, Fx, S) ->
    case fairslot_store:take_writes(St0) of
        {[], St} ->
            {ok, effects(Fx, S#{store := St})};
        {Writes, St} ->
            case ship(Writes, S#{store := St}, now_ms() + fairslot_config:get(repl_timeout)) of
                {ok, S1} -> {ok, effects(Fx, S1)};
                {error, _} = E -> E
            end
    end.

%% A write needs the ack of the backup, and of the joining node once that one is synced (it
%% may be made backup at any moment). The map is read again before every try: if the backup
%% died, the coordinator replaces it while we wait, and if this node was deposed, the map
%% says so.
ship(Writes, S, Deadline) ->
    ship(Writes, S, [], Deadline).

%% Acked: nodes that already have this write.
ship(Writes, S = #{part := P, seq := Seq, synced := Synced}, Acked0, Deadline) ->
    case fairslot_map:assignment(P) of
        {primary, B, J, E} ->
            After = S#{seq := Seq + 1},
            Send = fun(N) ->
                           Repl = case lists:member(N, Synced) of
                                      true -> call_copy(N, {repl, E, Seq + 1, Writes}, ?CALL_MS, S);
                                      false -> {error, need_snapshot}
                                  end,
                           case Repl of
                               {error, need_snapshot} -> call_copy(N, snapshot_msg(E, After), ?CALL_MS, S);
                               _ -> Repl
                           end =:= ok
                   end,
            Acked = [N || N <- lists:usort([B, J]), N =/= none, lists:member(N, Acked0) orelse Send(N)],
            Needed = [B || B =/= none] ++ [J || lists:member(J, Synced)],
            Alone = length(fairslot_config:backend_nodes()) =:= 1,
            lists:member(J, Acked -- (Synced ++ Acked0))
                andalso ({fairslot_failover, fairslot_map:coordinator()} ! {joined, P}),
            case (Alone orelse B =/= none) andalso Needed -- Acked =:= [] of
                true ->
                    {ok, After#{synced := Acked}};
                false ->
                    case now_ms() < Deadline of
                        true ->
                            lists:member(B, nodes()) orelse tell_coordinator(Acked),
                            timer:sleep(20),
                            ship(Writes, S, Acked, Deadline);
                        false ->
                            logger:warning("fairslot: ~ts: no ack from ~p, refusing the write", [P, Needed -- Acked]),
                            {error, unavailable}
                    end
            end;
        _ ->
            {error, deposed}
    end.

%% The backup is down and this write waits for the coordinator to name a new one, which first
%% asks is_synced/3. Answer it here: it would find this process busy waiting, and never do it.
tell_coordinator(Acked) ->
    receive
        {'$gen_call', From, {is_synced, Node}} -> gen_server:reply(From, lists:member(Node, Acked))
    after 0 ->
        ok
    end.

is_replicated(#{part := P, synced := Synced}) ->
    case fairslot_map:assignment(P) of
        {primary, B, _, _} -> B =:= none orelse lists:member(B, Synced);
        _ -> false
    end.

%% Calls this partition's process on Node, without waiting for a connection to a dead node.
call_copy(Node, Msg, Timeout, #{part := P}) ->
    case lists:member(Node, nodes()) of
        true ->
            try gen_server:call({name(P), Node}, Msg, Timeout)
            catch exit:Reason -> {error, Reason}
            end;
        false ->
            {error, down}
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
    to_quota(User, {quota_release, Id, Token, self()}),
    S;
effect({strike, BookingId, User, At}, S) ->
    to_quota(User, {quota_no_show, BookingId, User, At, self()}),
    S.

arm(Key, At, S = #{timers := Ts}) ->
    case maps:find(Key, Ts) of
        {ok, {_, OldRef}} -> erlang:cancel_timer(OldRef);
        error -> ok
    end,
    Ref = erlang:send_after(max(0, At - now_ms()), self(), {timer, Key, At}),
    S#{timers := Ts#{Key => {At, Ref}}}.

to_quota(User, Msg) ->
    Q = fairslot_config:quota_partition(User),
    case fairslot_map:owner(Q) of
        undefined -> ok;
        Node -> {name(Q), Node} ! Msg, ok
    end.

%% Sends the queued history records not sent in the last history_retry_ms.
flush_history(S = #{store := St, hist_sent := Sent}) ->
    Now = now_ms(),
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

%% Refunds and no-shows wait in replicated tables until the quota shard confirms them.
resend_to_quota(#{store := St}) ->
    maps:foreach(fun({Id, Token}, User) -> to_quota(User, {quota_release, Id, Token, self()}) end,
                 fairslot_store:table(refund, St)),
    maps:foreach(fun(BookingId, {User, At}) -> to_quota(User, {quota_no_show, BookingId, User, At, self()}) end,
                 fairslot_store:table(strike, St)).

%% ------------------------------------------------------------------ helpers

reply(From, ReqId, Result) ->
    From ! {fs_reply, ReqId, Result},
    ok.

ctx(#{part := P}) ->
    #{now => now_ms(), partition => P, cfg => fun fairslot_config:get/1}.

now_ms() ->
    erlang:system_time(millisecond).
