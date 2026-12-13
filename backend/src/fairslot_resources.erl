%% Booking policies of one resource partition: holds, bookings, waitlists with timed offers,
%% check-in / no-show, and the participant side of bundle 2PC (docs/2pc-protocol.md).
%%
%% Pure functions over a fairslot_store. Each operation returns `{Reply, Store, Effects}`;
%% the partition process (fairslot_partition) replicates the store's writes to the backup
%% before it replies, and only then carries out the effects:
%%   {event, Type, Map}           push to the web tier (message contract §5)
%%   {timer, Key, At}             arm a timer for wall-clock time At (ms)
%%   {refund, ResvId, Token, User}  give an hour back to the user's quota shard
%%   {strike, BookingId, User, At}  tell the user's quota shard about a no-show
%%
%% Timers are data: every deadline lives in the slot record, so a backup that takes over
%% re-arms them all from timers/2 (takeover + timer restart). Deadlines are compared with a
%% tolerance of clock_skew_ms, so a new primary whose clock is a little ahead does not expire
%% something early (proposal §4).
%%
%% Tables:
%%   slot    {ResId, Start} => #{state := held | booked | offered | prepared, user, id,
%%                               expires_at, checkin_by, checked_in, resv, waitlist := [User]}
%%           (a free slot has no entry)
%%   ids     HoldId | BookingId | OfferId => {ResId, Start}
%%   expired HoldId | OfferId => hold_expired | offer_expired
%%   tx      TxId => #{status := prepared | committed | aborted, user, items, at, ids}
%%   refund  {ResvId, Token} => User       quota hours still to give back
%%   strike  BookingId => {User, At}       no-shows the quota shard has not confirmed yet
%%   meta    next => integer()             ID counter (replicated, so IDs stay unique after failover)
%%   history {BookingId, Status} => Record  booking history not yet written to SQL (outbox,
%%           replicated; the partition flushes it to the web tier, see fairslot_partition)
-module(fairslot_resources).

-export([availability/5, check_hold/5, hold/6, release/4, confirm/4, cancel/4, check_in/4,
         join_waitlist/5, check_accept/4, accept_offer/5, decline_offer/4,
         prepare/5, commit/3, abort/3, tx_prepared/2,
         timeout/3, timers/2]).

-define(HOUR, 3600000).

%% Ctx :: #{now := integer(), partition := binary(), cfg := fun((atom()) -> term())}

%% ------------------------------------------------------------------ reads

availability(User, ResId, DayStart, Ctx, S) ->
    Cfg = cfg(Ctx),
    Slots = [view(User, T, fairslot_store:get(slot, {ResId, T}, S))
             || H <- lists:seq(Cfg(first_hour), Cfg(last_hour) - 1), T <- [DayStart + H * ?HOUR]],
    {ok, #{slots => Slots}}.

view(_User, T, undefined) ->
    #{start => T, state => free};
view(User, T, #{user := User} = Slot) ->
    maps:merge(#{start => T, state => mine}, own_ids(Slot));
view(_User, T, #{state := booked}) ->
    #{start => T, state => booked};
view(_User, T, _Taken) ->
    #{start => T, state => held}.

own_ids(#{state := held, id := Id, expires_at := E}) -> #{hold_id => Id, expires_at => E};
own_ids(#{state := booked, id := Id}) -> #{booking_id => Id};
own_ids(#{state := offered, id := Id, expires_at := E}) -> #{offer_id => Id, expires_at => E};
own_ids(_Prepared) -> #{}.

%% ------------------------------------------------------------------ holds and bookings

%% Checked before the quota shard is asked, so a taken slot costs no remote call.
check_hold(_User, _ResId, Start, _Ctx, _S) when Start rem ?HOUR =/= 0 ->
    {error, {bad_request, <<"slot start must be on the hour">>}};
check_hold(_User, ResId, Start, #{now := Now}, S) ->
    if
        Start + ?HOUR =< Now -> {error, {bad_request, <<"slot is over">>}};
        true ->
            case fairslot_store:get(slot, {ResId, Start}, S) of
                undefined -> ok;
                _ -> {error, slot_taken}
            end
    end.

%% The user's quota shard has already reserved the hour under ResvId (quota-then-slot).
hold(User, ResId, Start, Resv, Ctx = #{now := Now}, S0) ->
    Cfg = cfg(Ctx),
    {HoldId, S1} = new_id(<<"h">>, Ctx, S0),
    Expires = Now + Cfg(hold_ms),
    Held = #{state => held, user => User, id => HoldId, expires_at => Expires, resv => Resv, waitlist => []},
    S2 = fairslot_store:put(slot, {ResId, Start}, Held, S1),
    S3 = fairslot_store:put(ids, HoldId, {ResId, Start}, S2),
    {{ok, #{hold_id => HoldId, expires_at => Expires}}, S3,
     [{event, slot_taken, #{resource_id => ResId, slot_start => Start}} | hold_timers(Held, Cfg)]}.

release(User, HoldId, Ctx, S) ->
    case lookup(HoldId, held, S) of
        not_found -> {{error, not_found}, S, []};
        {_Key, #{user := U}} when U =/= User -> {{error, not_holder}, S, []};
        {Key, Slot} ->
            {S1, Fx1} = refund(Key, Slot, S),
            {S2, Fx2} = free_slot(Key, Slot, Ctx, S1),
            {{ok, #{}}, S2, Fx1 ++ Fx2}
    end.

confirm(User, HoldId, Ctx = #{now := Now}, S) ->
    case lookup(HoldId, held, S) of
        not_found ->
            {{error, expired_or(HoldId, not_found, S)}, S, []};
        {_Key, #{user := U}} when U =/= User ->
            {{error, not_holder}, S, []};
        {Key, Slot = #{expires_at := E}} ->
            case Now >= E + skew(Ctx) of
                true ->
                    %% the expiry timer has not fired yet (e.g. just after a takeover): expire it now
                    {S1, Fx} = expire_hold(Key, Slot, Ctx, S),
                    {{error, hold_expired}, S1, Fx};
                false ->
                    {BookingId, S1, Fx} = book(Key, Slot, Ctx, fairslot_store:del(ids, HoldId, S)),
                    {{ok, #{booking_id => BookingId}}, S1, Fx}
            end
    end.

cancel(User, BookingId, Ctx = #{now := Now}, S) ->
    case lookup(BookingId, booked, S) of
        not_found -> {{error, not_found}, S, []};
        {_Key, #{user := U}} when U =/= User -> {{error, not_holder}, S, []};
        {Key = {_, Start}, Slot} ->
            %% an hour that already started stays counted
            {S1, Fx1} = case Start > Now of
                            true -> refund(Key, Slot, S);
                            false -> {S, []}
                        end,
            {S2, Fx2} = free_slot(Key, Slot, Ctx, history(Key, Slot, cancelled, Ctx, S1)),
            {{ok, #{}}, S2, Fx1 ++ Fx2}
    end.

check_in(User, BookingId, Ctx = #{now := Now}, S) ->
    Window = (cfg(Ctx))(checkin_window_ms),
    Skew = skew(Ctx),
    case lookup(BookingId, booked, S) of
        not_found -> {{error, not_found}, S, []};
        {_Key, #{user := U}} when U =/= User -> {{error, not_holder}, S, []};
        {{_, Start}, _} when Now < Start - Window - Skew -> {{error, too_early}, S, []};
        {_Key, #{checkin_by := By}} when Now > By + Skew -> {{error, too_late}, S, []};
        {_Key, #{checked_in := true}} -> {{ok, #{}}, S, []};
        {Key, Slot} ->
            S1 = fairslot_store:put(slot, Key, Slot#{checked_in := true}, S),
            {{ok, #{}}, history(Key, Slot, checked_in, Ctx, S1), []}
    end.

%% ------------------------------------------------------------------ waitlist and offers

join_waitlist(_User, _ResId, Start, _Ctx, S) when Start rem ?HOUR =/= 0 ->
    {{error, {bad_request, <<"slot start must be on the hour">>}}, S, []};
join_waitlist(User, ResId, Start, _Ctx, S) ->
    case fairslot_store:get(slot, {ResId, Start}, S) of
        undefined ->
            {{error, slot_free}, S, []};
        #{user := User} ->
            {{error, already_waiting}, S, []};
        Slot = #{waitlist := W} ->
            case lists:member(User, W) of
                true -> {{error, already_waiting}, S, []};
                false ->
                    W2 = W ++ [User],
                    {{ok, #{position => length(W2)}},
                     fairslot_store:put(slot, {ResId, Start}, Slot#{waitlist := W2}, S), []}
            end
    end.

%% Checked before the quota shard is asked.
check_accept(User, OfferId, Ctx = #{now := Now}, S) ->
    Skew = skew(Ctx),
    case lookup(OfferId, offered, S) of
        not_found -> {error, expired_or(OfferId, not_found, S)};
        {_Key, #{user := U}} when U =/= User -> {error, not_holder};
        {_Key, #{expires_at := E}} when Now >= E + Skew -> {error, offer_expired};
        {_Key, _Slot} -> ok
    end.

accept_offer(User, OfferId, Resv, Ctx, S) ->
    case check_accept(User, OfferId, Ctx, S) of
        {error, R} ->
            {{error, R}, S, []};
        ok ->
            {Key, Slot} = lookup(OfferId, offered, S),
            {BookingId, S1, Fx} = book(Key, Slot#{resv => Resv}, Ctx, fairslot_store:del(ids, OfferId, S)),
            {{ok, #{booking_id => BookingId}}, S1, Fx}
    end.

decline_offer(User, OfferId, Ctx, S) ->
    case lookup(OfferId, offered, S) of
        not_found -> {{error, not_found}, S, []};
        {_Key, #{user := U}} when U =/= User -> {{error, not_holder}, S, []};
        {Key, Slot} ->
            {S1, Fx} = free_slot(Key, Slot, Ctx, S),
            {{ok, #{}}, S1, Fx}
    end.

%% ------------------------------------------------------------------ 2PC participant

%% Items :: [{ResId, Start}], all owned by this partition and known to exist.
%% Places a prepared hold on every item, or on none. A prepared hold never expires.
prepare(TxId, User, Items, Ctx = #{now := Now}, S) ->
    case fairslot_store:get(tx, TxId, S) of
        #{status := aborted} -> {{no, aborted}, S, []};
        #{} -> {yes, S, []};                                       % repeated prepare
        undefined ->
            case first_unavailable(Items, Now, S) of
                none ->
                    S1 = lists:foldl(fun(Key, Acc) ->
                                             fairslot_store:put(slot, Key, #{state => prepared, user => User,
                                                                             id => TxId, waitlist => []}, Acc)
                                     end, S, Items),
                    S2 = fairslot_store:put(tx, TxId, #{status => prepared, user => User, items => Items,
                                                        at => Now}, S1),
                    Taken = [{event, slot_taken, #{resource_id => R, slot_start => T}} || {R, T} <- Items],
                    {yes, S2, [{timer, {tx_query, TxId}, Now + (cfg(Ctx))(query_after_ms)} | Taken]};
                Reason ->
                    {{no, Reason}, S, []}
            end
    end.

first_unavailable(Items, Now, S) ->
    case length(lists:usort(Items)) =:= length(Items) of
        false -> {bad_request, <<"the same slot twice in one bundle">>};
        true -> first_unavailable1(Items, Now, S)
    end.

first_unavailable1([], _Now, _S) -> none;
first_unavailable1([{R, T} | _], _Now, _S) when T rem ?HOUR =/= 0 ->
    {bad_request, <<"slot start must be on the hour: ", R/binary>>};
first_unavailable1([{R, T} | Rest], Now, S) ->
    case fairslot_store:get(slot, {R, T}, S) of
        _ when T + ?HOUR =< Now -> {bad_request, <<"slot is over: ", R/binary>>};
        undefined -> first_unavailable1(Rest, Now, S);
        _ -> {slot_taken, R}
    end.

%% Returns {BookingIds :: #{ResId => BookingId}, Store, Effects}. Idempotent; a transaction
%% this partition never prepared gets #{} (the gateway asks every local partition).
commit(TxId, Ctx, S) ->
    case fairslot_store:get(tx, TxId, S) of
        #{status := committed, ids := Ids} ->
            {Ids, S, []};
        #{status := prepared, user := User, items := Items} = Tx ->
            {Ids, S1, Fx} =
                lists:foldl(fun(Key = {R, _}, {IdAcc, SAcc, FxAcc}) ->
                                    Slot = fairslot_store:get(slot, Key, SAcc),
                                    {Bid, SAcc2, Fx2} = book(Key, Slot#{user := User, resv => TxId}, Ctx, SAcc),
                                    {IdAcc#{R => Bid}, SAcc2, FxAcc ++ Fx2}
                            end, {#{}, S, []}, Items),
            {Ids, fairslot_store:put(tx, TxId, Tx#{status := committed, ids => Ids}, S1), Fx};
        _AbortedOrUnknown ->
            {#{}, S, []}
    end.

abort(TxId, Ctx, S) ->
    case fairslot_store:get(tx, TxId, S) of
        #{status := prepared, items := Items} = Tx ->
            {S1, Fx} = lists:foldl(fun(Key, {SAcc, FxAcc}) ->
                                           Slot = fairslot_store:get(slot, Key, SAcc),
                                           {SAcc2, Fx2} = free_slot(Key, Slot, Ctx, SAcc),
                                           {SAcc2, FxAcc ++ Fx2}
                                   end, {S, []}, Items),
            {#{}, fairslot_store:put(tx, TxId, Tx#{status := aborted}, S1), Fx};
        undefined ->
            %% remember it: a `prepare` that arrives after its `abort` must not hold anything
            {#{}, fairslot_store:put(tx, TxId, #{status => aborted}, S), []};
        _ ->
            {#{}, S, []}
    end.

tx_prepared(TxId, S) ->
    case fairslot_store:get(tx, TxId, S) of
        #{status := prepared} -> true;
        _ -> false
    end.

%% ------------------------------------------------------------------ timers

%% A timer fired. Stale timers (the slot moved on) do nothing. Returns {Store, Effects}.
timeout({tx_query, _TxId}, _Ctx, S) ->
    {S, []};   % handled by the partition process, which talks to the coordinator
timeout(Key = {Kind, Id}, Ctx = #{now := Now}, S) ->
    State = case Kind of
                hold_warn -> held;
                hold_expire -> held;
                offer_expire -> offered;
                checkin -> booked
            end,
    case lookup(Id, State, S) of
        not_found ->
            {S, []};
        {SlotKey, Slot} ->
            At = deadline(Key, Slot, cfg(Ctx)),
            if
                Now < At -> {S, [{timer, Key, At}]};    % fired early (clock adjustments): re-arm
                true -> fire(Kind, SlotKey, Slot, Ctx, S)
            end
    end.

fire(hold_warn, _Key, #{user := U, id := Id, expires_at := E}, _Ctx, S) ->
    {S, [{event, hold_expiring, #{user => U, hold_id => Id, expires_at => E}}]};
fire(hold_expire, Key, Slot, Ctx, S) ->
    expire_hold(Key, Slot, Ctx, S);
fire(offer_expire, Key, Slot = #{user := U, id := Id}, Ctx, S) ->
    S1 = fairslot_store:put(expired, Id, offer_expired, S),
    {S2, Fx} = free_slot(Key, Slot, Ctx, S1),     % passes to the next user in the waitlist
    {S2, [{event, offer_expired, #{user => U, offer_id => Id}} | Fx]};
fire(checkin, _Key, #{checked_in := true}, _Ctx, S) ->
    {S, []};
fire(checkin, Key, Slot = #{user := U, id := Id}, Ctx, S) ->
    %% no-show: the hour stays counted on the quota; the slot goes to the waitlist
    Now = maps:get(now, Ctx),
    S1 = fairslot_store:put(strike, Id, {U, Now}, history(Key, Slot, no_show, Ctx, S)),
    {S2, Fx} = free_slot(Key, Slot, Ctx, S1),
    {S2, [{event, checkin_missed, #{user => U, booking_id => Id}}, {strike, Id, U, Now} | Fx]}.

%% When a timer acts: the deadline plus the clock tolerance, except the warning.
deadline({hold_warn, _}, #{expires_at := E}, Cfg) -> E - Cfg(hold_warn_ms);
deadline({hold_expire, _}, #{expires_at := E}, Cfg) -> E + Cfg(clock_skew_ms);
deadline({offer_expire, _}, #{expires_at := E}, Cfg) -> E + Cfg(clock_skew_ms);
deadline({checkin, _}, #{checkin_by := By}, Cfg) -> By + Cfg(clock_skew_ms) + 1.   % check-in allowed up to By

timer(Key, Slot, Cfg) -> {timer, Key, deadline(Key, Slot, Cfg)}.

%% Every timer the state implies, for a backup that just took over.
timers(Ctx, S) ->
    Cfg = cfg(Ctx),
    FromSlots = maps:fold(
                  fun(_Key, #{state := held} = Slot, Acc) -> hold_timers(Slot, Cfg) ++ Acc;
                     (_Key, #{state := offered, id := Id} = Slot, Acc) -> [timer({offer_expire, Id}, Slot, Cfg) | Acc];
                     (_Key, #{state := booked, checked_in := false, id := Id} = Slot, Acc) ->
                          [timer({checkin, Id}, Slot, Cfg) | Acc];
                     (_Key, _Slot, Acc) -> Acc
                  end, [], fairslot_store:table(slot, S)),
    FromTx = [{timer, {tx_query, TxId}, At + Cfg(query_after_ms)}
              || {TxId, #{status := prepared, at := At}} <- maps:to_list(fairslot_store:table(tx, S))],
    FromSlots ++ FromTx.

%% ------------------------------------------------------------------ helpers

hold_timers(Slot = #{id := Id}, Cfg) ->
    [timer({hold_warn, Id}, Slot, Cfg), timer({hold_expire, Id}, Slot, Cfg)].

%% Check-in closes 15 min after the start, or 15 min after booking for a slot that already
%% started (e.g. taken over from a no-show through the waitlist).
book(Key = {_R, Start}, Slot, Ctx = #{now := Now}, S0) ->
    {BookingId, S1} = new_id(<<"b">>, Ctx, S0),
    CheckinBy = max(Start, Now) + (cfg(Ctx))(checkin_window_ms),
    Booked = maps:without([expires_at], Slot#{state => booked, id => BookingId,
                                              checkin_by => CheckinBy, checked_in => false}),
    S2 = fairslot_store:put(slot, Key, Booked, S1),
    S3 = fairslot_store:put(ids, BookingId, Key, S2),
    S4 = history(Key, Booked, booked, Ctx, S3),
    {BookingId, S4, [timer({checkin, BookingId}, Booked, cfg(Ctx))]}.

%% Queues a booking history record (async history to SQL, week 4). Written in the same
%% replicated batch as the change itself, so a record is never lost in a failover; the
%% partition sends the queue to the web tier, which writes booking_history.
history({R, Start}, #{id := BookingId, user := User}, Status, #{now := Now}, S) ->
    fairslot_store:put(history, {BookingId, Status},
                       #{booking_id => BookingId, user => User, resource_id => R,
                         slot_start => Start, status => Status, at => Now}, S).

expire_hold(Key, Slot = #{user := U, id := Id}, Ctx, S) ->
    S1 = fairslot_store:put(expired, Id, hold_expired, S),
    {S2, Fx1} = refund(Key, Slot, S1),
    {S3, Fx2} = free_slot(Key, Slot, Ctx, S2),
    {S3, [{event, hold_expired, #{user => U, hold_id => Id}} | Fx1 ++ Fx2]}.

%% Gives the slot's hour back to the quota shard. Recorded in the replicated `refund` table
%% until the shard confirms, so a refund survives a failover of this partition.
refund(Key, #{resv := Resv, user := User}, S) ->
    {fairslot_store:put(refund, {Resv, Key}, User, S), [{refund, Resv, Key, User}]};
refund(_Key, _Slot, S) ->
    {S, []}.

%% The slot is free again: offer it to the first user on the waitlist while some of the hour
%% is left (also after a no-show), otherwise announce it as free.
free_slot(Key = {R, Start}, Slot, Ctx = #{now := Now}, S0) ->
    S1 = case Slot of
             #{state := prepared} -> S0;
             #{id := OldId} -> fairslot_store:del(ids, OldId, S0)
         end,
    case maps:get(waitlist, Slot, []) of
        [Next | Rest] when Now < Start + ?HOUR ->
            {OfferId, S2} = new_id(<<"o">>, Ctx, S1),
            Expires = Now + (cfg(Ctx))(offer_ms),
            Offered = #{state => offered, user => Next, id => OfferId, expires_at => Expires, waitlist => Rest},
            S3 = fairslot_store:put(slot, Key, Offered, S2),
            S4 = fairslot_store:put(ids, OfferId, Key, S3),
            {S4, [{event, offer, #{user => Next, offer_id => OfferId, resource_id => R,
                                   slot_start => Start, expires_at => Expires}},
                  timer({offer_expire, OfferId}, Offered, cfg(Ctx))]};
        _ ->
            {fairslot_store:del(slot, Key, S1), [{event, slot_freed, #{resource_id => R, slot_start => Start}}]}
    end.

%% The slot behind an ID, if the slot is still in that state under that ID.
lookup(Id, State, S) ->
    case fairslot_store:get(ids, Id, S) of
        undefined -> not_found;
        Key ->
            case fairslot_store:get(slot, Key, S) of
                #{state := State, id := Id} = Slot -> {Key, Slot};
                _ -> not_found
            end
    end.

expired_or(Id, Default, S) ->
    fairslot_store:get(expired, Id, Default, S).

%% IDs carry their partition (`h-17@rooms-B1`), so ops that name only an ID can be routed.
new_id(Prefix, #{partition := P}, S) ->
    N = fairslot_store:get(meta, next, 1, S),
    {<<Prefix/binary, "-", (integer_to_binary(N))/binary, "@", P/binary>>,
     fairslot_store:put(meta, next, N + 1, S)}.

cfg(#{cfg := Cfg}) -> Cfg.

skew(Ctx) -> (cfg(Ctx))(clock_skew_ms).
