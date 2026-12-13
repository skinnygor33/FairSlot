%% 2PC coordinator for bundle bookings (docs/2pc-protocol.md).
%%
%% Owner: Roger. Each bundle runs in its own transaction process, so a slow participant
%% never blocks other bundles. Presumed abort: only `begin` and `commit` are logged, and
%% the commit decision is logged (and replicated, see fairslot_decision_log) before any
%% participant is told to commit.
%%
%% Routing is given at start-up, so the protocol code does not depend on the partition map
%% (fairslot_routes is the real one):
%%   router({resource, ResId}) -> {fairslot_gateway, OwnerNode}
%%   router({quota, User})     -> {fairslot_gateway, QuotaShardNode}
%%   redirect(Participant)     -> [Participant]   who gets a decision this one did not ack
%%
%% Failover: fairslot_failover starts this process on the new coordinator's node after
%% merging the replicated decision log, and calls recover/0. A bundle request the web tier
%% resends is then answered from the log if it was committed; if it was undecided, it is
%% aborted and tried again under a new transaction ID, because participants remember aborted
%% ones and refuse them.
-module(fairslot_coordinator).
-behaviour(gen_server).

-export([start_link/1, stop/0, book_bundle/4, recover/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-define(DEFAULTS, #{epoch => 0,
                    vote_timeout => 5000,      % no vote by then = abort
                    resend_interval => 1000,   % resend the decision to participants that did not ack
                    ack_wait => 3000,          % how long the web tier waits for commit acks
                    abort_wait => 2000,        % best-effort wait for abort acks (presumed abort)
                    redirect => fun(Dest) -> [Dest] end,
                    log => fairslot_decision_log}).

%% Failures of the cluster, not of the booking: not stored, so a resend tries again.
-define(TRANSIENT, [unavailable, stale_epoch, wrong_owner, participant_unavailable, coordinator_failure]).

%% ------------------------------------------------------------------ API

%% Opts: #{router := fun(), redirect, epoch (integer or fun/0), vote_timeout, resend_interval,
%%         ack_wait, abort_wait, log}
start_link(Opts) ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, Opts, []).

stop() ->
    gen_server:stop(?MODULE).

%% Called by the gateway for {fs_req, ReqId, Epoch, From, User, {book_bundle, Items}}.
%% Returns at once; the result goes to From as {fs_reply, ReqId, Result}.
-spec book_bundle(binary(), binary(), [{binary(), integer()}], pid()) -> ok.
book_bundle(ReqId, User, Items, From) ->
    gen_server:cast(?MODULE, {book_bundle, ReqId, User, Items, From}).

%% Finishes the transactions left in the decision log by a previous coordinator.
recover() ->
    gen_server:call(?MODULE, recover).

%% ------------------------------------------------------------------ gen_server

init(Opts) ->
    process_flag(trap_exit, true),       % transactions are linked: they end with the coordinator
    Cfg = maps:merge(?DEFAULTS, Opts),
    true = is_function(maps:get(router, Cfg), 1),
    {ok, #{cfg => Cfg,
           running => #{},     % TxId => {Pid, [From]}
           results => #{}}}.   % TxId => Result, to answer resent requests

handle_call(recover, _From, S = #{cfg := Cfg}) ->
    Log = maps:get(log, Cfg),
    Pending = Log:pending(),
    lists:foreach(fun({TxId, {State, Parts}}) ->
                          spawn_link(fun() -> complete(TxId, State, Parts, Cfg) end)
                  end, Pending),
    {reply, {ok, length(Pending)}, S}.

handle_cast({book_bundle, TxId, User, Items, From}, S = #{running := Running, results := Results}) ->
    case {maps:find(TxId, Results), maps:find(TxId, Running)} of
        {{ok, Result}, _} ->
            From ! {fs_reply, TxId, Result},
            {noreply, S};
        {error, {ok, {Pid, Waiters}}} ->
            {noreply, S#{running := Running#{TxId := {Pid, [From | Waiters]}}}};
        {error, error} ->
            case valid_items(Items) of
                true ->
                    Self = self(),
                    Cfg = maps:get(cfg, S),
                    {Pid, _Ref} = spawn_opt(fun() -> run_request(Self, TxId, User, Items, Cfg) end, [link, monitor]),
                    {noreply, S#{running := Running#{TxId => {Pid, [From]}}}};
                false ->
                    From ! {fs_reply, TxId, {error, {bad_request, <<"a bundle is a list of {ResId, SlotStart}">>}}},
                    {noreply, S}
            end
    end.

handle_info({tx_result, TxId, Result}, S) ->
    {noreply, finish_request(TxId, Result, S)};
handle_info({'DOWN', _Ref, process, Pid, Reason}, S = #{running := Running, cfg := Cfg}) when Reason =/= normal ->
    %% The transaction process crashed before answering: let the log decide, as after a failover.
    case [TxId || {TxId, {P, _}} <- maps:to_list(Running), P =:= Pid] of
        [TxId] ->
            Log = maps:get(log, Cfg),
            case Log:lookup(TxId) of
                {ok, {State, Parts}} -> spawn_link(fun() -> complete(TxId, State, Parts, Cfg) end);
                none -> ok
            end,
            {noreply, finish_request(TxId, {error, coordinator_failure}, S)};
        [] ->
            {noreply, S}
    end;
handle_info({fs_2pc, query, _Epoch, TxId, From}, S = #{cfg := Cfg}) ->
    Log = maps:get(log, Cfg),
    case Log:outcome(TxId) of
        commit -> From ! {fs_2pc, decision, TxId, commit};
        'begin' -> ok;                                   % being decided (or recovered): it asks again
        none -> From ! {fs_2pc, decision, TxId, abort}   % presumed abort
    end,
    {noreply, S};
handle_info(_Other, S) ->
    {noreply, S}.

finish_request(TxId, Result, S = #{running := Running, results := Results}) ->
    case maps:take(TxId, Running) of
        {{_Pid, Waiters}, Rest} ->
            [W ! {fs_reply, TxId, Result} || W <- Waiters],
            S#{running := Rest,
               results := case is_transient(Result) of
                              true -> Results;
                              false -> Results#{TxId => Result}
                          end};
        error ->
            S
    end.

is_transient({error, Reason}) ->
    lists:member(case Reason of {R, _} -> R; R -> R end, ?TRANSIENT);
is_transient(_) ->
    false.

%% ------------------------------------------------------------------ one request

%% Normally one transaction with the request's ID. A request that an earlier attempt (under
%% this or the previous coordinator) left committed, undecided or aborted needs more care.
run_request(Parent, ReqId, User, Items, Cfg = #{log := Log}) ->
    Reply = fun(Result) -> Parent ! {tx_result, ReqId, Result} end,
    case Log:outcome(ReqId) of
        commit ->
            Parts = maps:keys(group(Items, User, maps:get(router, Cfg))),
            commit_and_reply(Reply, ReqId, Parts, Items, Cfg);
        'begin' ->
            _ = decide(abort, ReqId, maps:keys(group(Items, User, maps:get(router, Cfg))), Cfg, maps:get(abort_wait, Cfg)),
            run_tx(Reply, retry_id(ReqId, Cfg), User, Items, Cfg);
        none ->
            run_tx(fun({error, aborted}) -> run_tx(Reply, retry_id(ReqId, Cfg), User, Items, Cfg);
                      (Result) -> Reply(Result)
                   end, ReqId, User, Items, Cfg)
    end.

retry_id(ReqId, Cfg) ->
    iolist_to_binary(io_lib:format("~s+~p.~p", [ReqId, epoch(Cfg), erlang:unique_integer([positive])])).

%% Reply is called once with the result, possibly before the transaction is finished.
run_tx(Reply, TxId, User, Items, Cfg = #{log := Log}) ->
    Groups = group(Items, User, maps:get(router, Cfg)),
    Parts = maps:keys(Groups),
    case Log:append({'begin', TxId, Parts}) of
        ok ->
            %% The deadline starts before sending: `!` to a node that is down blocks while Erlang
            %% tries to connect, and that time must count against the vote timeout.
            Vote = prepare(lists:sort(maps:to_list(Groups)), TxId, User, now_ms() + maps:get(vote_timeout, Cfg), Cfg),
            case Vote of
                yes ->
                    log_commit(TxId, Cfg),
                    commit_and_reply(Reply, TxId, Parts, Items, Cfg);
                {no, Reason} ->
                    Reply({error, Reason}),
                    _ = decide(abort, TxId, Parts, Cfg, maps:get(abort_wait, Cfg)),
                    _ = Log:append({done, TxId})
            end;
        {error, _} ->
            Reply({error, unavailable})           % nothing was prepared
    end.

%% The decision must be on a majority before anybody hears it. If it cannot be written now,
%% some replica may still have it, so aborting is not allowed either: keep trying. A deposed
%% coordinator never gets through; its process is stopped and the new one decides.
log_commit(TxId, Cfg = #{log := Log}) ->
    case Log:append({commit, TxId}) of
        ok -> ok;
        {error, _} -> timer:sleep(maps:get(resend_interval, Cfg)), log_commit(TxId, Cfg)
    end.

commit_and_reply(Reply, TxId, Parts, Items, Cfg = #{log := Log}) ->
    {Ids, Missing} = decide(commit, TxId, Parts, Cfg, maps:get(ack_wait, Cfg)),
    BookingIds = [maps:get(ResId, Ids, <<"pending">>) || {ResId, _} <- Items],
    Reply({ok, #{bundle_id => TxId, booking_ids => BookingIds}}),
    %% Committed is final: keep telling the slow participants until they ack.
    _ = decide(commit, TxId, Missing, Cfg, infinity),
    _ = Log:append({done, TxId}),
    ok.

%% Finishes a transaction found in the log (recovery or a crashed transaction process).
complete(TxId, commit, Parts, Cfg = #{log := Log}) ->
    _ = decide(commit, TxId, Parts, Cfg, infinity),
    _ = Log:append({done, TxId});
complete(TxId, 'begin', Parts, Cfg = #{log := Log}) ->
    _ = decide(abort, TxId, Parts, Cfg, maps:get(abort_wait, Cfg)),
    _ = Log:append({done, TxId}).

%% Asks the participants one after the other, in the same order for every transaction. If they
%% were asked all at once, two bundles for the same room and projector could each get one of
%% them and both abort, with nobody served. This way whoever gets the first one gets the rest.
prepare([], _TxId, _User, _Deadline, _Cfg) ->
    yes;
prepare([{Dest = {_, Node}, Items} | Rest], TxId, User, Deadline, Cfg) ->
    erlang:monitor_node(Node, true),
    Dest ! {fs_2pc, prepare, epoch(Cfg), TxId, self(), User, Items},
    Vote = wait_vote(TxId, Dest, Deadline),
    erlang:monitor_node(Node, false),
    case Vote of
        yes -> prepare(Rest, TxId, User, Deadline, Cfg);
        No -> No
    end.

wait_vote(TxId, Dest = {_, Node}, Deadline) ->
    receive
        {fs_2pc, vote, TxId, Dest, Vote} -> Vote;         % yes | {no, Reason}
        {nodedown, Node} -> {no, {participant_unavailable, Node}}
    after max(0, Deadline - now_ms()) ->
        {no, {participant_unavailable, Node}}
    end.

%% Sends the decision to Parts and collects acks, resending to the silent ones every
%% resend_interval (or to whoever took over from them), until all acked or Wait ms passed.
%% Returns {BookingIds, NotAcked}.
decide(_Decision, _TxId, [], _Cfg, _Wait) ->
    {#{}, []};
decide(Decision, TxId, Parts, Cfg = #{redirect := Redirect}, Wait) ->
    Send = fun(Dests0) ->
                   Dests = lists:usort(lists:flatmap(Redirect, Dests0)),
                   [D ! {fs_2pc, Decision, epoch(Cfg), TxId, self()} || D <- Dests],
                   Dests
           end,
    Until = case Wait of infinity -> infinity; _ -> now_ms() + Wait end,
    wait_acks(TxId, Send(Parts), #{}, Send, maps:get(resend_interval, Cfg), Until).

wait_acks(_TxId, [], Ids, _Send, _Interval, _Until) ->
    {Ids, []};
wait_acks(TxId, Missing, Ids, Send, Interval, Until) ->
    Left = case Until of infinity -> Interval; _ -> min(Interval, Until - now_ms()) end,
    if
        Left =< 0 ->
            {Ids, Missing};
        true ->
            receive
                {fs_2pc, ack, TxId, From, BookingIds} ->
                    wait_acks(TxId, lists:delete(From, Missing), maps:merge(Ids, BookingIds), Send, Interval, Until)
            after Left ->
                wait_acks(TxId, Send(Missing), Ids, Send, Interval, Until)
            end
    end.

epoch(#{epoch := E}) when is_function(E) -> E();
epoch(#{epoch := E}) -> E.

%% #{Participant => Items}: each resource to its owner, plus {quota, Hours} to the user's shard.
group(Items, User, Router) ->
    ByOwner = lists:foldl(fun(Item = {ResId, _Start}, Acc) ->
                                  maps:update_with(Router({resource, ResId}), fun(L) -> L ++ [Item] end, [Item], Acc)
                          end, #{}, Items),
    Quota = {quota, length(Items)},
    maps:update_with(Router({quota, User}), fun(L) -> L ++ [Quota] end, [Quota], ByOwner).

valid_items(Items) when is_list(Items), Items =/= [] ->
    lists:all(fun({R, S}) -> is_binary(R) andalso is_integer(S); (_) -> false end, Items);
valid_items(_) ->
    false.

now_ms() ->
    erlang:monotonic_time(millisecond).
