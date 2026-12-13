%% The failures of the proposal (§4, §6 demo 5) on three real Erlang nodes: crash and rejoin,
%% network isolation, a backup that does not answer, and the coordinator dying in the middle
%% of a bundle. Layout as in fairslot_cluster_dist_tests: rooms-B1 A/B, rooms-B2 B/C,
%% equip-pool C/A, coordinator A.
-module(fairslot_fault_dist_tests).
-include_lib("eunit/include/eunit.hrl").

-import(fairslot_test_util, [req/3, req/4, req_id/0, wait/1, wait/2, wait_ready/1, slot/2,
                             kill_node/2, restart_node/2, isolate/2, heal/2]).

-define(B1, <<"room:B1-101">>).
-define(B2, <<"room:B2-201">>).
-define(PROJ, <<"equip:proj-01">>).

fault_test_() ->
    [{setup, fun fairslot_test_util:start_cluster/0, fun fairslot_test_util:stop_cluster/1,
      fun(Ctx) -> [{Title, {timeout, 60, fun() -> Test(Ctx) end}}] end}
     || {Title, Test} <- [{"racing bundles: exactly one wins", fun racing_bundles/1},
                          {"crash, new backups, rejoin, rebalance, second crash", fun crash_and_rejoin/1},
                          {"isolated node stops serving, no double booking, heals", fun isolation/1},
                          {"no reply without the backup's ack", fun silent_backup/1},
                          {"coordinator dies before deciding a bundle", fun coordinator_dies_undecided/1},
                          {"coordinator dies after deciding a bundle", fun coordinator_dies_decided/1},
                          {"a deposed coordinator cannot decide", fun deposed_coordinator/1},
                          {"a partition process that crashes reloads its state", fun partition_crash/1}]].

%% All-or-nothing must not become nothing: if the two nodes were asked in different orders, one
%% bundle could lock the room, another the projector, and both would abort.
racing_bundles(#{a := A, b := B, c := C}) ->
    [begin
         T = slot(2, Hour),
         Self = self(),
         Users = [<<"u", (integer_to_binary(Hour * 100 + I))/binary>> || I <- lists:seq(1, 12)],
         [spawn_link(fun() -> Self ! {raced, req(N, U, {book_bundle, [{?B2, T}, {?PROJ, T}]})} end)
          || {U, N} <- lists:zip(Users, lists:append(lists:duplicate(4, [A, B, C])))],
         Results = [receive {raced, R} -> R after 8000 -> error(no_reply) end || _ <- Users],
         ?assertEqual({1, 11}, {length([1 || {ok, _} <- Results]), length([1 || {error, {slot_taken, _}} <- Results])})
     end || Hour <- lists:seq(6, 17)].

crash_and_rejoin(Ctx0 = #{a := A, b := B, c := C}) ->
    T = slot(2, 9),
    Bk = book(A, <<"alice">>, ?B1, T),
    Bk2 = book(A, <<"alice">>, ?PROJ, T),                 % on C, with its backup on A
    kill_node(A, Ctx0),
    %% the survivors cover everything again: every partition has a primary and a synced backup
    wait_ready([B, C]),
    Map = erpc:call(C, fairslot_map, get, []),
    ?assertEqual(B, maps:get(coordinator, Map)),
    ?assertEqual([B, C], lists:usort(lists:append([[P, K] || #{primary := P, backup := K} <- maps:values(maps:get(partitions, Map))]))),
    Bk3 = book(B, <<"bob">>, ?B1, slot(2, 10)),            % booked while A was away

    %% A comes back empty. It must not act on its old role; it gets the state, then its
    %% partitions back.
    Ctx = restart_node(A, Ctx0),
    ?assertNotMatch({ok, _}, req(A, <<"eve">>, {hold, ?B1, T})),
    wait(fun() -> primary(A, <<"rooms-B1">>) =:= A andalso primary(C, <<"rooms-B1">>) =:= A end),
    wait_ready([A, B, C]),
    ?assertEqual(home(A), layout(A)),
    [?assertEqual({error, slot_taken}, req(N, <<"eve">>, {hold, ?B1, S})) || N <- [A, B, C], S <- [T, slot(2, 10)]],
    ?assertMatch({ok, #{used_hours := 2}}, req(C, <<"alice">>, {quota})),

    %% and the cluster survives the next crash, with nothing lost
    kill_node(C, Ctx),
    wait_ready([A, B]),
    ?assertEqual({ok, #{}}, req(B, <<"alice">>, {cancel, Bk2})),
    ?assertEqual({ok, #{}}, req(B, <<"alice">>, {cancel, Bk})),
    ?assertEqual({ok, #{}}, req(B, <<"bob">>, {cancel, Bk3})).

isolation(Ctx = #{a := A, b := B, c := C}) ->
    T = slot(2, 9),
    Bk = book(B, <<"alice">>, ?B2, T),
    isolate(B, Ctx),
    wait(fun() -> req(B, <<"web">>, {partition_map}) =:= {error, no_majority} end),
    %% B still believes it owns rooms-B2, and clients still reach it: it must refuse
    ?assertEqual({error, no_majority}, req(B, <<"bob">>, {hold, ?B2, slot(2, 10)})),
    ?assertEqual({error, no_majority}, req(B, <<"bob">>, {availability, ?B2, slot(2, 0)})),
    %% also when the request is already past the gateway
    fairslot_p(B, <<"rooms-B2">>) ! {fs_req, <<"direct">>, 99, self(), <<"bob">>, {hold, ?B2, slot(2, 10)}},
    ?assertEqual({error, unavailable}, receive {fs_reply, <<"direct">>, R} -> R after 5000 -> timeout end),
    %% the majority goes on with B's bookings
    wait_ready([A, C]),
    ?assertEqual(C, primary(A, <<"rooms-B2">>)),
    ?assertEqual({error, slot_taken}, req(C, <<"bob">>, {hold, ?B2, T})),
    Bk2 = book(A, <<"bob">>, ?B2, slot(2, 10)),

    heal(B, Ctx),
    wait(fun() -> primary(A, <<"rooms-B2">>) =:= B end, 200),
    wait_ready([A, B, C]),
    ?assertEqual({ok, #{}}, req(B, <<"alice">>, {cancel, Bk})),
    ?assertEqual({ok, #{}}, req(B, <<"bob">>, {cancel, Bk2})).

silent_backup(#{a := A, b := B}) ->
    T = slot(2, 9),
    Id = req_id(),
    %% the backup of rooms-B1 hangs, but its node is up: the primary cannot replicate
    ok = erpc:call(B, sys, suspend, [fairslot_partition:name(<<"rooms-B1">>)]),
    ?assertEqual({error, unavailable}, req(A, Id, <<"alice">>, {hold, ?B1, T})),
    ok = erpc:call(B, sys, resume, [fairslot_partition:name(<<"rooms-B1">>)]),
    %% nothing was kept, and the web tier's resend (same ID) runs the request once
    {ok, #{hold_id := H}} = req(A, Id, <<"alice">>, {hold, ?B1, T}),
    ?assertEqual({ok, #{hold_id => H}}, with([hold_id], req(A, Id, <<"alice">>, {hold, ?B1, T}))),
    ?assertMatch({ok, #{used_hours := 1}}, req(A, <<"alice">>, {quota})),
    #{seq := Seq, tables := Tabs} = erpc:call(A, fairslot_partition, info, [<<"rooms-B1">>]),
    ?assertMatch(#{seq := Seq, tables := Tabs}, erpc:call(B, fairslot_partition, info, [<<"rooms-B1">>])).

coordinator_dies_undecided(Ctx = #{a := A, b := B, c := C}) ->
    T = slot(2, 9),
    Id = req_id(),
    Items = [{?B2, T}, {?PROJ, T}],
    %% C cannot vote, so the bundle stays undecided with B2-201 already prepared on B
    ok = erpc:call(C, sys, suspend, [fairslot_gateway]),
    {fairslot_gateway, A} ! {fs_req, Id, 1, self(), <<"alice">>, {book_bundle, Items}},
    wait(fun() -> slot_state(B, <<"rooms-B2">>, {?B2, T}) =:= prepared end),
    ?assertEqual('begin', erpc:call(B, fairslot_decision_log, outcome, [Id])),    % replicated
    kill_node(A, Ctx),
    ok = erpc:call(C, sys, resume, [fairslot_gateway]),
    wait(fun() -> erpc:call(C, fairslot_map, coordinator, []) =:= B end),
    %% the web tier resends the request to the new coordinator, which completes the bundle
    {ok, #{booking_ids := [R1, R2]}} = retry(fun() -> req(B, Id, <<"alice">>, {book_bundle, Items}) end),
    wait(fun() -> slot_state(B, <<"rooms-B2">>, {?B2, T}) =:= booked end),
    ?assertEqual([<<"rooms-B2">>, <<"equip-pool">>], [fairslot_gateway:partition_of_id(I) || I <- [R1, R2]]),
    ?assertMatch({ok, #{used_hours := 2}}, retry(fun() -> req(C, <<"alice">>, {quota}) end)),
    %% the same copy again: same answer, nothing booked twice
    ?assertMatch({ok, #{booking_ids := [R1, R2]}}, req(B, Id, <<"alice">>, {book_bundle, Items})).

coordinator_dies_decided(Ctx = #{a := A, b := B, c := C}) ->
    T = slot(2, 9),
    Tx = req_id(),
    Items = [{?B2, T}, {?PROJ, T}],
    %% this test plays the coordinator's transaction up to the logged commit ...
    Shard = fairslot_shard_owner(A, <<"alice">>),
    Parts = [{fairslot_gateway, N} || N <- lists:usort([B, C, Shard])],
    ok = erpc:call(A, fairslot_decision_log, append, [{'begin', Tx, Parts}]),
    [begin
         Its = [{?B2, T} || N =:= B] ++ [{?PROJ, T} || N =:= C] ++ [{quota, 2} || N =:= Shard],
         P ! {fs_2pc, prepare, 1, Tx, self(), <<"alice">>, Its},
         ?assertEqual(yes, receive {fs_2pc, vote, Tx, P, V} -> V after 3000 -> timeout end)
     end || P = {_, N} <- Parts],
    ok = erpc:call(A, fairslot_decision_log, append, [{commit, Tx}]),
    %% ... and then the coordinator's node dies, before any participant hears the decision
    kill_node(A, Ctx),
    wait(fun() -> slot_state(B, <<"rooms-B2">>, {?B2, T}) =:= booked andalso
                      slot_state(C, <<"equip-pool">>, {?PROJ, T}) =:= booked end),
    %% the user's resent request gets the booking that was decided
    {ok, #{bundle_id := Tx, booking_ids := [R1, R2]}} =
        retry(fun() -> req(B, Tx, <<"alice">>, {book_bundle, Items}) end),
    ?assertEqual([<<"rooms-B2">>, <<"equip-pool">>], [fairslot_gateway:partition_of_id(I) || I <- [R1, R2]]),
    ?assertMatch({ok, #{used_hours := 2}}, retry(fun() -> req(C, <<"alice">>, {quota}) end)).

deposed_coordinator(Ctx = #{a := A, b := B, c := C}) ->
    Tx = req_id(),
    ok = erpc:call(A, fairslot_decision_log, append, [{'begin', Tx, []}]),
    isolate(A, Ctx),
    ?assertEqual({error, no_majority}, erpc:call(A, fairslot_decision_log, append, [{commit, Tx}])),
    wait(fun() -> erpc:call(C, fairslot_map, coordinator, []) =:= B end),
    wait(fun() -> erpc:call(B, fairslot_decision_log, outcome, [Tx]) =:= none end),   % presumed abort
    ?assertEqual({error, stale_epoch},
                 gen_server:call({fairslot_decision_log, C}, {replica, 1, {commit, Tx}})),
    %% back in the cluster, A is an ordinary node: the coordinator does not move again
    heal(A, Ctx),
    wait_ready([A, B, C]),
    ?assertEqual(B, erpc:call(A, fairslot_map, coordinator, [])),
    wait(fun() -> erpc:call(A, erlang, whereis, [fairslot_coordinator]) =:= undefined end).

partition_crash(#{a := A, c := C}) ->
    T = slot(2, 9),
    _ = book(A, <<"alice">>, ?B1, T),
    exit(erpc:call(A, erlang, whereis, [fairslot_partition:name(<<"rooms-B1">>)]), kill),
    ?assertEqual({error, slot_taken}, retry(fun() -> req(C, <<"bob">>, {hold, ?B1, T}) end)).

%% ------------------------------------------------------------------ layout decisions (no cluster)

plan_test_() ->
    {setup,
     fun() -> application:set_env(fairslot, nodes, [a, b, c]) end,
     fun(_) -> application:unset_env(fairslot, nodes) end,
     fun() ->
             Map = #{partitions := Home} = fairslot_config:initial_map(),
             Yes = fun(_, _, _) -> true end,
             No = fun(_, _, _) -> false end,
             R = fun(Pr, B, J) -> #{primary => Pr, backup => B, joining => J} end,
             Plan = fun(Parts, Dead, Ready, Synced) -> fairslot_failover:plan(Map#{partitions := Parts}, Dead, Ready, Synced) end,
             B1 = fun(Parts) -> maps:get(<<"rooms-B1">>, Parts) end,
             ?assertEqual(Home, Plan(Home, [], [a, b, c], Yes)),
             %% a dies: b takes rooms-B1 and c joins; it is the backup only with the whole state
             Down1 = Plan(Home, [a], [b, c], No),
             ?assertEqual(R(b, a, c), B1(Down1)),
             ?assertEqual(R(c, a, b), maps:get(<<"equip-pool">>, Down1)),
             ?assertEqual(Down1, Plan(Down1, [a], [b, c], No)),
             Down = Plan(Down1, [a], [b, c], Yes),
             ?assertEqual(R(b, c, none), B1(Down)),
             %% connected, but its back-end does not run yet: nothing moves there
             ?assertEqual(Down, Plan(Down, [], [b, c], Yes)),
             %% a second failure while c is still joining: a has every acknowledged write, c may not
             ?assertEqual(a, maps:get(primary, B1(Plan(Down1, [b], [a, c], No)))),
             %% a is back: it joins, becomes the backup, and then primary again
             Back1 = Plan(Down, [], [a, b, c], No),
             ?assertEqual(R(b, c, a), B1(Back1)),
             ?assertEqual(Back1, Plan(Back1, [], [a, b, c], No)),
             Back2 = Plan(Back1, [], [a, b, c], Yes),
             ?assertEqual(R(b, a, none), B1(Back2)),
             ?assertEqual(Home, Plan(Back2, [], [a, b, c], Yes))
     end}.

%% ------------------------------------------------------------------ helpers

book(Node, User, Res, T) ->
    {ok, #{hold_id := H}} = retry(fun() -> req(Node, User, {hold, Res, T}) end),
    {ok, #{booking_id := B}} = req(Node, User, {confirm, H}),
    B.

%% The web tier retries these (with the same request ID, when that matters).
retry(F) ->
    wait(fun() -> case F() of
                      {error, R} when R =:= unavailable; R =:= stale_epoch; R =:= coordinator_failure -> false;
                      {error, {R, _}} when R =:= wrong_owner; R =:= participant_unavailable -> false;
                      Result -> {true, Result}
                  end
         end).

with(Keys, {ok, M}) -> {ok, maps:with(Keys, M)}.

primary(Node, Part) -> erpc:call(Node, fairslot_map, owner, [Part]).

layout(Node) -> maps:get(partitions, erpc:call(Node, fairslot_map, get, [])).
home(Node) -> maps:get(partitions, erpc:call(Node, fairslot_config, initial_map, [])).

slot_state(Node, Part, Key) ->
    #{tables := Tabs} = erpc:call(Node, fairslot_partition, info, [Part]),
    maps:get(state, maps:get(Key, maps:get(slot, Tabs, #{}), #{}), free).

fairslot_p(Node, Part) -> {fairslot_partition:name(Part), Node}.

fairslot_shard_owner(Node, User) ->
    primary(Node, erpc:call(Node, fairslot_config, quota_partition, [User])).
