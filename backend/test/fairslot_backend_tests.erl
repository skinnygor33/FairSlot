%% The back-end on a single node (the week 1 setup: this node owns every partition), driven
%% through the gateway exactly as the web tier drives it. Timers are shortened.
-module(fairslot_backend_tests).
-include_lib("eunit/include/eunit.hrl").

-import(fairslot_test_util, [req/3, req/4, req_id/0, events/1, wait_event/1, wait/1, slot/2]).

-define(ROOM, <<"room:B1-101">>).
-define(ROOM2, <<"room:B2-201">>).
-define(PROJ, <<"equip:proj-01">>).
-define(HOUR, 3600000).

-define(ENV, #{history_flush_ms => 100, history_retry_ms => 300, hold_ms => 400, hold_warn_ms => 200, offer_ms => 400, checkin_window_ms => 400,
               quota_hours => 3, query_after_ms => 1500, refund_retry_ms => 200, clock_skew_ms => 50}).

backend_test_() ->
    {foreach,
     fun() -> fairslot_test_util:start_collector(), fairslot_test_util:start_app(maps:put(web_nodes, [node()], ?ENV)) end,
     fun(_) -> fairslot_test_util:stop_app(), fairslot_test_util:stop_collector() end,
     [{"hold, confirm, cancel", fun hold_confirm_cancel/0},
      {"release gives the slot and the hour back", fun release/0},
      {"availability shows the caller's own IDs", fun availability/0},
      {"hold expires: warning, expiry, hour back", fun hold_expires/0},
      {"weekly quota counter", fun quota_counter/0},
      {"contention: one slot, many users at once", fun contention/0},
      {"quota under concurrency: never exceeded", fun quota_concurrency/0},
      {"duplicate request IDs are applied once", fun duplicates/0},
      {"waitlist: offers pass along on decline and expiry", fun waitlist_offers/0},
      {"accepting an offer books the slot and takes an hour", fun accept_offer/0},
      {"check-in window", fun check_in/0},
      {"no-show frees the slot to the waitlist", fun no_show/0},
      {"repeated no-shows reduce the weekly quota", fun no_show_penalty/0},
      {"a prepare that arrives after its abort holds nothing", fun late_prepare/0},
      {"bundle through the real coordinator", fun bundle_commits/0},
      {"bundle with a taken slot aborts everywhere", fun bundle_slot_taken/0},
      {"bundle over quota aborts", fun bundle_quota/0},
      {"2PC participant: prepared hold waits, commit is idempotent", fun participant_commit/0},
      {"2PC participant: undecided prepare asks the coordinator", fun participant_query/0},
      {"routing errors and the partition map", fun routing/0},
      {"booking history reaches the web tier: every status, resent until acked", fun history/0},
      {"booking history of a bundle and a no-show", fun history_bundle_no_show/0}]}.

me() -> node().

hold_confirm_cancel() ->
    T = slot(1, 10),
    {ok, #{hold_id := H, expires_at := _}} = req(me(), <<"alice">>, {hold, ?ROOM, T}),
    ?assertEqual({error, slot_taken}, req(me(), <<"bob">>, {hold, ?ROOM, T})),
    ?assertEqual({error, not_holder}, req(me(), <<"bob">>, {confirm, H})),
    {ok, #{booking_id := B}} = req(me(), <<"alice">>, {confirm, H}),
    ?assertMatch(<<"b-", _/binary>>, B),
    ?assertEqual({error, not_found}, req(me(), <<"alice">>, {confirm, H})),   % the hold is gone
    ?assertEqual({error, not_holder}, req(me(), <<"bob">>, {cancel, B})),
    ?assertEqual({ok, #{}}, req(me(), <<"alice">>, {cancel, B})),
    ?assertEqual({error, not_found}, req(me(), <<"alice">>, {cancel, B})),
    wait_event(fun(T0, M) -> T0 =:= slot_freed andalso M =:= #{resource_id => ?ROOM, slot_start => T} end),
    %% cancelled before the start: the hour comes back
    wait(fun() -> used(<<"alice">>) =:= 0 end).

release() ->
    T = slot(1, 11),
    {ok, #{hold_id := H}} = req(me(), <<"alice">>, {hold, ?ROOM, T}),
    ?assertEqual(1, used(<<"alice">>)),
    ?assertEqual({error, not_holder}, req(me(), <<"bob">>, {release, H})),
    ?assertEqual({ok, #{}}, req(me(), <<"alice">>, {release, H})),
    wait(fun() -> used(<<"alice">>) =:= 0 end),
    ?assertMatch({ok, _}, req(me(), <<"bob">>, {hold, ?ROOM, T})).

availability() ->
    Day = slot(1, 0),
    {ok, #{hold_id := H, expires_at := E}} = req(me(), <<"alice">>, {hold, ?ROOM, Day + 9 * ?HOUR}),
    {ok, #{hold_id := H2}} = req(me(), <<"alice">>, {hold, ?ROOM, Day + 10 * ?HOUR}),
    {ok, #{booking_id := B}} = req(me(), <<"alice">>, {confirm, H2}),
    {ok, #{slots := Mine}} = req(me(), <<"alice">>, {availability, ?ROOM, Day}),
    {ok, #{slots := Theirs}} = req(me(), <<"bob">>, {availability, ?ROOM, Day}),
    ?assertEqual(13, length(Mine)),                                     % 08:00 .. 20:00
    ?assertEqual(#{start => Day + 8 * ?HOUR, state => free}, hd(Mine)),
    ?assertEqual(#{start => Day + 9 * ?HOUR, state => mine, hold_id => H, expires_at => E}, lists:nth(2, Mine)),
    ?assertEqual(#{start => Day + 10 * ?HOUR, state => mine, booking_id => B}, lists:nth(3, Mine)),
    ?assertEqual(#{start => Day + 9 * ?HOUR, state => held}, lists:nth(2, Theirs)),
    ?assertEqual(#{start => Day + 10 * ?HOUR, state => booked}, lists:nth(3, Theirs)),
    ?assertEqual({error, not_found}, req(me(), <<"alice">>, {availability, <<"room:B9-999">>, Day})).

hold_expires() ->
    T = slot(1, 12),
    {ok, #{hold_id := H, expires_at := E}} = req(me(), <<"alice">>, {hold, ?ROOM, T}),
    ?assertEqual(#{user => <<"alice">>, hold_id => H, expires_at => E},
                 wait_event(fun(Ty, M) -> Ty =:= hold_expiring andalso maps:get(hold_id, M) =:= H end)),
    wait_event(fun(Ty, M) -> Ty =:= hold_expired andalso M =:= #{user => <<"alice">>, hold_id => H} end),
    ?assert(erlang:system_time(millisecond) >= E),
    ?assertEqual({error, hold_expired}, req(me(), <<"alice">>, {confirm, H})),
    wait(fun() -> used(<<"alice">>) =:= 0 end),
    ?assertMatch({ok, _}, req(me(), <<"bob">>, {hold, ?ROOM, T})).

quota_counter() ->
    Holds = [req(me(), <<"carol">>, {hold, R, slot(1, 9)}) || R <- [?ROOM, ?ROOM2, ?PROJ]],
    ?assert(lists:all(fun({ok, _}) -> true; (_) -> false end, Holds)),
    ?assertEqual({error, quota_exceeded}, req(me(), <<"carol">>, {hold, ?ROOM, slot(1, 10)})),
    {ok, Q} = req(me(), <<"carol">>, {quota}),
    ?assertMatch(#{used_hours := 3, limit_hours := 3}, Q),
    ?assertEqual(fairslot_quota:week_start(erlang:system_time(millisecond)), maps:get(week_start, Q)),
    %% the quota is per user
    ?assertMatch({ok, _}, req(me(), <<"dave">>, {hold, ?ROOM, slot(1, 10)})),
    %% a released hold frees an hour for a new one
    [{ok, #{hold_id := H}} | _] = Holds,
    {ok, #{}} = req(me(), <<"carol">>, {release, H}),
    wait(fun() -> used(<<"carol">>) =:= 2 end),
    ?assertMatch({ok, _}, req(me(), <<"carol">>, {hold, ?ROOM, slot(1, 11)})).

contention() ->
    T = slot(1, 13),
    Results = parallel([fun() -> req(me(), user(I), {hold, ?ROOM, T}) end || I <- lists:seq(1, 30)]),
    ?assertEqual(1, length([ok || {ok, _} <- Results])),
    ?assertEqual(29, length([x || {error, slot_taken} <- Results])),
    %% the 29 others queue up, in order of arrival
    Losers = [user(I) || {I, {error, slot_taken}} <- lists:zip(lists:seq(1, 30), Results)],
    Positions = [P || U <- Losers, {ok, #{position := P}} <- [req(me(), U, {join_waitlist, ?ROOM, T})]],
    ?assertEqual(lists:seq(1, 29), Positions).

quota_concurrency() ->
    Results = parallel([fun() -> req(me(), <<"erin">>, {hold, R, slot(1, H)}) end
                        || R <- [?ROOM, ?ROOM2, ?PROJ], H <- [9, 10, 11, 12]]),
    ?assertEqual(3, length([ok || {ok, _} <- Results])),
    ?assertEqual(9, length([x || {error, quota_exceeded} <- Results])),
    ?assertEqual(3, used(<<"erin">>)).

duplicates() ->
    T = slot(1, 14),
    Id = req_id(),
    R1 = {ok, #{hold_id := H}} = req(me(), Id, <<"alice">>, {hold, ?ROOM, T}),
    ?assertEqual(R1, req(me(), Id, <<"alice">>, {hold, ?ROOM, T})),        % stored result, no new hold
    ?assertEqual(1, used(<<"alice">>)),
    Cid = req_id(),
    R2 = {ok, #{booking_id := _}} = req(me(), Cid, <<"alice">>, {confirm, H}),
    ?assertEqual(R2, req(me(), Cid, <<"alice">>, {confirm, H})),
    %% errors are stored too: a resend gets the same answer even if the slot changed since
    Bid = req_id(),
    ?assertEqual({error, slot_taken}, req(me(), Bid, <<"bob">>, {hold, ?ROOM, T})),
    {ok, _} = req(me(), <<"alice">>, {cancel, maps:get(booking_id, element(2, R2))}),
    ?assertEqual({error, slot_taken}, req(me(), Bid, <<"bob">>, {hold, ?ROOM, T})).

waitlist_offers() ->
    T = slot(1, 15),
    ?assertEqual({error, slot_free}, req(me(), <<"bob">>, {join_waitlist, ?ROOM, T})),
    {ok, #{hold_id := H}} = req(me(), <<"alice">>, {hold, ?ROOM, T}),
    ?assertEqual({ok, #{position => 1}}, req(me(), <<"bob">>, {join_waitlist, ?ROOM, T})),
    ?assertEqual({ok, #{position => 2}}, req(me(), <<"carol">>, {join_waitlist, ?ROOM, T})),
    ?assertEqual({error, already_waiting}, req(me(), <<"bob">>, {join_waitlist, ?ROOM, T})),
    ?assertEqual({error, already_waiting}, req(me(), <<"alice">>, {join_waitlist, ?ROOM, T})),
    {ok, #{}} = req(me(), <<"alice">>, {release, H}),
    #{offer_id := O1, expires_at := _} =
        wait_event(fun(Ty, M) -> Ty =:= offer andalso maps:get(user, M) =:= <<"bob">> end),
    ?assertMatch(#{resource_id := ?ROOM, slot_start := T}, hd(events(offer))),
    ?assertEqual([], events(slot_freed)),                                  % it went to bob, not free
    ?assertEqual({error, not_holder}, req(me(), <<"carol">>, {accept_offer, O1})),
    {ok, #{}} = req(me(), <<"bob">>, {decline_offer, O1}),
    #{offer_id := O2} = wait_event(fun(Ty, M) -> Ty =:= offer andalso maps:get(user, M) =:= <<"carol">> end),
    %% carol does not answer: the offer expires and, with nobody left waiting, the slot is free
    wait_event(fun(Ty, M) -> Ty =:= offer_expired andalso M =:= #{user => <<"carol">>, offer_id => O2} end),
    wait_event(fun(Ty, M) -> Ty =:= slot_freed andalso maps:get(slot_start, M) =:= T end),
    ?assertEqual({error, offer_expired}, req(me(), <<"carol">>, {accept_offer, O2})).

accept_offer() ->
    T = slot(1, 16),
    {ok, #{hold_id := H}} = req(me(), <<"alice">>, {hold, ?ROOM, T}),
    {ok, _} = req(me(), <<"bob">>, {join_waitlist, ?ROOM, T}),
    {ok, #{booking_id := B}} = req(me(), <<"alice">>, {confirm, H}),
    {ok, #{}} = req(me(), <<"alice">>, {cancel, B}),
    #{offer_id := O} = wait_event(fun(Ty, _) -> Ty =:= offer end),
    ?assertEqual(0, used(<<"bob">>)),                    % an offer takes no hour until accepted
    {ok, #{booking_id := B2}} = req(me(), <<"bob">>, {accept_offer, O}),
    ?assertEqual(1, used(<<"bob">>)),
    {ok, #{slots := Slots}} = req(me(), <<"bob">>, {availability, ?ROOM, slot(1, 0)}),
    ?assert(lists:member(#{start => T, state => mine, booking_id => B2}, Slots)).

check_in() ->
    {ok, #{hold_id := H}} = req(me(), <<"alice">>, {hold, ?ROOM, slot(1, 17)}),
    {ok, #{booking_id := B}} = req(me(), <<"alice">>, {confirm, H}),
    ?assertEqual({error, too_early}, req(me(), <<"alice">>, {check_in, B})),
    ?assertEqual({error, not_holder}, req(me(), <<"bob">>, {check_in, B})),
    %% the hour that is running now: check-in is open
    {ok, #{hold_id := H2}} = req(me(), <<"alice">>, {hold, ?ROOM2, fairslot_test_util:current_hour()}),
    {ok, #{booking_id := B2}} = req(me(), <<"alice">>, {confirm, H2}),
    ?assertEqual({ok, #{}}, req(me(), <<"alice">>, {check_in, B2})),
    timer:sleep(600),                                    % past the window: checked in, so kept
    ?assertEqual([], events(checkin_missed)),
    ?assertEqual({error, not_holder}, req(me(), <<"bob">>, {cancel, B2})).

no_show() ->
    T = fairslot_test_util:current_hour(),
    {ok, #{hold_id := H}} = req(me(), <<"alice">>, {hold, ?ROOM, T}),
    {ok, _} = req(me(), <<"bob">>, {join_waitlist, ?ROOM, T}),
    {ok, #{booking_id := B}} = req(me(), <<"alice">>, {confirm, H}),
    wait_event(fun(Ty, M) -> Ty =:= checkin_missed andalso M =:= #{user => <<"alice">>, booking_id => B} end),
    %% part of the hour is left: the waitlist still gets it
    #{offer_id := O} = wait_event(fun(Ty, M) -> Ty =:= offer andalso maps:get(user, M) =:= <<"bob">> end),
    ?assertEqual({error, not_found}, req(me(), <<"alice">>, {check_in, B})),
    {ok, #{booking_id := B2}} = req(me(), <<"bob">>, {accept_offer, O}),
    ?assertEqual({ok, #{}}, req(me(), <<"bob">>, {check_in, B2})),
    ?assertEqual(1, used(<<"alice">>)).                  % a no-show keeps the hour counted

no_show_penalty() ->
    %% quota 3 h; the first no-show is free, each further one costs 2 h, never below 2 h
    Miss = fun(Room) ->
                   {ok, #{hold_id := H}} = req(me(), <<"alice">>, {hold, Room, fairslot_test_util:current_hour()}),
                   {ok, #{booking_id := B}} = req(me(), <<"alice">>, {confirm, H}),
                   wait_event(fun(Ty, M) -> Ty =:= checkin_missed andalso maps:get(booking_id, M) =:= B end)
           end,
    Quota = fun() -> {ok, Q} = req(me(), <<"alice">>, {quota}), maps:with([limit_hours, no_shows], Q) end,
    ?assertEqual(#{limit_hours => 3, no_shows => 0}, Quota()),
    Miss(?ROOM),
    wait(fun() -> Quota() =:= #{limit_hours => 3, no_shows => 1} end),
    Miss(?ROOM2),
    wait(fun() -> Quota() =:= #{limit_hours => 2, no_shows => 2} end),
    ?assertEqual({error, quota_exceeded}, req(me(), <<"alice">>, {hold, ?PROJ, slot(1, 9)})),
    %% other users are not affected, and the shard's ack empties the outbox
    {ok, #{limit_hours := 3}} = req(me(), <<"bob">>, {quota}),
    Strikes = fun(P) -> maps:get(strike, maps:get(tables, fairslot_partition:info(P)), #{}) end,
    wait(fun() -> Strikes(<<"rooms-B1">>) =:= #{} andalso Strikes(<<"rooms-B2">>) =:= #{} end).

late_prepare() ->
    T = slot(1, 12),
    Tx = req_id(),
    fairslot_gateway ! {fs_2pc, abort, fairslot_map:epoch(), Tx, self()},
    ?assertEqual(#{}, ack(Tx)),
    fairslot_gateway ! {fs_2pc, prepare, fairslot_map:epoch(), Tx, self(), <<"alice">>, [{?ROOM, T}, {quota, 1}]},
    ?assertEqual({no, aborted}, vote(Tx)),
    ?assertEqual(0, used(<<"alice">>)),
    ?assertMatch({ok, _}, req(me(), <<"bob">>, {hold, ?ROOM, T})).

bundle_commits() ->
    T = slot(1, 18),
    Id = req_id(),
    {ok, #{bundle_id := Id, booking_ids := [B1, B2]}} =
        req(me(), Id, <<"alice">>, {book_bundle, [{?ROOM, T}, {?PROJ, T}]}),
    ?assertMatch(<<"b-", _/binary>>, B1),
    ?assertEqual(<<"rooms-B1">>, fairslot_gateway:partition_of_id(B1)),
    ?assertEqual(<<"equip-pool">>, fairslot_gateway:partition_of_id(B2)),
    ?assertEqual(2, used(<<"alice">>)),
    %% the bookings are ordinary bookings: visible, cancellable
    {ok, #{slots := Slots}} = req(me(), <<"bob">>, {availability, ?PROJ, slot(1, 0)}),
    ?assert(lists:member(#{start => T, state => booked}, Slots)),
    ?assertEqual({ok, #{}}, req(me(), <<"alice">>, {cancel, B2})),
    wait(fun() -> used(<<"alice">>) =:= 1 end).

bundle_slot_taken() ->
    T = slot(1, 19),
    {ok, _} = req(me(), <<"bob">>, {hold, ?PROJ, T}),
    ?assertEqual({error, {slot_taken, ?PROJ}},
                 req(me(), <<"alice">>, {book_bundle, [{?ROOM, T}, {?PROJ, T}]})),
    %% nothing of the bundle stays behind: the room is free and alice's hours are back
    wait(fun() -> used(<<"alice">>) =:= 0 end),
    ?assertMatch({ok, _}, req(me(), <<"carol">>, {hold, ?ROOM, T})).

bundle_quota() ->
    T = slot(1, 19),
    Items = [{R, T} || R <- [?ROOM, <<"room:B1-102">>, ?ROOM2, ?PROJ]],
    ?assertEqual({error, quota_exceeded}, req(me(), <<"alice">>, {book_bundle, Items})),
    wait(fun() ->
                 {ok, #{slots := S}} = req(me(), <<"bob">>, {availability, ?ROOM, slot(1, 0)}),
                 lists:member(#{start => T, state => free}, S)
         end),
    ?assertEqual(0, used(<<"alice">>)).

participant_commit() ->
    T = slot(1, 20),
    Tx = req_id(),
    Items = [{?ROOM, T}, {?ROOM2, T}],
    fairslot_gateway ! {fs_2pc, prepare, fairslot_map:epoch(), Tx, self(), <<"alice">>, Items},
    ?assertEqual(yes, vote(Tx)),
    %% longer than a normal hold: a prepared hold does not expire
    timer:sleep(600),
    ?assertEqual({error, slot_taken}, req(me(), <<"bob">>, {hold, ?ROOM, T})),
    fairslot_gateway ! {fs_2pc, commit, fairslot_map:epoch(), Tx, self()},
    Ids = ack(Tx),
    ?assertEqual([?ROOM, ?ROOM2], lists:sort(maps:keys(Ids))),
    fairslot_gateway ! {fs_2pc, commit, fairslot_map:epoch(), Tx, self()},
    ?assertEqual(Ids, ack(Tx)),                                            % idempotent
    %% a stale epoch is refused at prepare
    fairslot_gateway ! {fs_2pc, prepare, 0, req_id(), self(), <<"alice">>, [{?PROJ, T}]},
    ?assertEqual({no, stale_epoch}, receive {fs_2pc, vote, _, _, V} -> V after 2000 -> timeout end).

participant_query() ->
    T = slot(1, 20),
    Tx = req_id(),
    %% prepared by a coordinator that then went silent; the real coordinator has no record
    %% of the transaction, so when the participant asks, the answer is abort (presumed abort)
    fairslot_gateway ! {fs_2pc, prepare, fairslot_map:epoch(), Tx, self(), <<"alice">>, [{?ROOM, T}]},
    ?assertEqual(yes, vote(Tx)),
    ?assertEqual({error, slot_taken}, req(me(), <<"bob">>, {hold, ?ROOM, T})),
    wait(fun() -> element(1, req(me(), <<"bob">>, {hold, ?ROOM, T})) =:= ok end).

routing() ->
    ?assertEqual({error, not_found}, req(me(), <<"alice">>, {hold, <<"room:B9-1">>, slot(1, 9)})),
    ?assertEqual({error, not_found}, req(me(), <<"alice">>, {confirm, <<"h-1@nowhere">>})),
    ?assertEqual({error, not_found}, req(me(), <<"alice">>, {confirm, <<"garbage">>})),
    ?assertMatch({error, {bad_request, _}}, req(me(), <<"alice">>, {fly_to_the_moon})),
    ?assertMatch({error, {bad_request, _}}, req(me(), <<"alice">>, {hold, ?ROOM, slot(1, 9) + 1})),
    ?assertEqual({error, stale_epoch},
                 begin
                     Id = req_id(),
                     fairslot_gateway ! {fs_req, Id, 0, self(), <<"alice">>, {hold, ?ROOM, slot(1, 9)}},
                     receive {fs_reply, Id, R} -> R after 2000 -> timeout end
                 end),
    {ok, Map} = req(me(), <<"web">>, {partition_map}),
    ?assertMatch(#{epoch := 1, coordinator := _, partitions := #{<<"rooms-B1">> := _, <<"equip-pool">> := _},
                   resources := #{?ROOM := <<"rooms-B1">>, ?PROJ := <<"equip-pool">>}}, Map),
    ?assert(lists:all(fun(N) -> N =:= node() end, maps:values(maps:get(partitions, Map)))).

history() ->
    fairslot_test_util:start_history_sink(1),          % the first batch is lost: no ack
    try
        {ok, #{hold_id := H}} = req(me(), <<"alice">>, {hold, ?ROOM, slot(1, 9)}),
        {ok, #{booking_id := B}} = req(me(), <<"alice">>, {confirm, H}),
        {ok, #{}} = req(me(), <<"alice">>, {cancel, B}),
        {ok, #{hold_id := H2}} = req(me(), <<"bob">>, {hold, ?ROOM2, fairslot_test_util:current_hour()}),
        {ok, #{booking_id := B2}} = req(me(), <<"bob">>, {confirm, H2}),
        {ok, #{}} = req(me(), <<"bob">>, {check_in, B2}),
        wait(fun() -> fairslot_test_util:history() =:=
                          lists:sort([{B, booked}, {B, cancelled}, {B2, booked}, {B2, checked_in}]) end),
        %% the full record, as the web tier gets it
        [R] = [R || {written, R = #{booking_id := Id, status := checked_in}} <- ets:tab2list(fairslot_test_history), Id =:= B2],
        ?assertMatch(#{user := <<"bob">>, resource_id := ?ROOM2, slot_start := _, at := _, key := {B2, checked_in}}, R),
        %% acked records leave the outbox (replicated table)
        wait(fun() -> outbox(<<"rooms-B1">>) =:= #{} andalso outbox(<<"rooms-B2">>) =:= #{} end),
        %% holds that never became bookings leave no history
        {ok, _} = req(me(), <<"carol">>, {hold, ?PROJ, slot(1, 9)}),
        timer:sleep(300),
        ?assertEqual(#{}, outbox(<<"equip-pool">>))
    after
        fairslot_test_util:stop_history_sink()
    end.

history_bundle_no_show() ->
    fairslot_test_util:start_history_sink(0),
    try
        {ok, #{booking_ids := [B1, B2]}} =
            req(me(), <<"alice">>, {book_bundle, [{?ROOM, slot(1, 10)}, {?PROJ, slot(1, 10)}]}),
        {ok, #{hold_id := H}} = req(me(), <<"dave">>, {hold, ?ROOM2, fairslot_test_util:current_hour()}),
        {ok, #{booking_id := B3}} = req(me(), <<"dave">>, {confirm, H}),
        wait(fun() -> lists:member({B3, no_show}, fairslot_test_util:history()) end),
        ?assert(lists:member({B1, booked}, fairslot_test_util:history())),
        ?assert(lists:member({B2, booked}, fairslot_test_util:history()))
    after
        fairslot_test_util:stop_history_sink()
    end.

outbox(Part) ->
    maps:get(history, maps:get(tables, fairslot_partition:info(Part)), #{}).

%% ------------------------------------------------------------------ helpers

used(User) ->
    {ok, #{used_hours := U}} = req(me(), User, {quota}),
    U.

user(I) -> iolist_to_binary(io_lib:format("student~2..0B", [I])).

vote(Tx) ->
    receive {fs_2pc, vote, Tx, {fairslot_gateway, _}, V} -> V after 3000 -> timeout end.

ack(Tx) ->
    receive {fs_2pc, ack, Tx, {fairslot_gateway, _}, Ids} -> Ids after 3000 -> timeout end.

parallel(Funs) ->
    Self = self(),
    Pids = [spawn(fun() -> Self ! {self(), F()} end) || F <- Funs],
    [receive {P, R} -> R after 10000 -> timeout end || P <- Pids].
