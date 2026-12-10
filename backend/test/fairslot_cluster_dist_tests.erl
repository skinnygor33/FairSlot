%% The back-end on three real Erlang nodes (OTP `peer`), with this test node playing the web
%% tier: it sends requests to the gateways and receives the pushed events.
%%
%% Layout (fairslot_config:initial_map/0 with nodes [A, B, C]):
%%   rooms-B1 A/B, rooms-B2 B/C, equip-pool C/A, quota-0 A/B, quota-1 B/C, quota-2 C/A;
%%   coordinator A.
%%
%% Week 2 gate: partitioning, routing and bundles across nodes with no failures.
%% Week 3 gate (back-end side): kill A; B takes over rooms-B1 and quota-0 with a new epoch,
%% confirmed bookings and request IDs survive, timers restart, no slot is given twice.
-module(fairslot_cluster_dist_tests).
-include_lib("eunit/include/eunit.hrl").

-import(fairslot_test_util, [req/3, req/4, req_id/0, wait/1, wait_event/1, slot/2]).

-define(B1, <<"room:B1-101">>).
-define(B2, <<"room:B2-201">>).
-define(PROJ, <<"equip:proj-01">>).

cluster_test_() ->
    [{setup, fun setup/0, fun cleanup/1,
      fun(Ctx) ->
          {inorder,
           [{"partition map and routing across nodes", fun() -> routing(Ctx) end},
            {"ID-only ops reach the owner from any node", fun() -> forwarding(Ctx) end},
            {"bundle commits on two nodes (2PC)", fun() -> bundle(Ctx) end},
            {"every write reaches the backup before the reply", fun() -> replicated(Ctx) end},
            {"kill a primary: the backup takes over", {timeout, 30, fun() -> failover(Ctx) end}}]}
      end},
     {setup, fun setup/0, fun cleanup/1,
      fun(Ctx) ->
          [{"participant dies after voting yes: its backup finishes the bundle",
            {timeout, 30, fun() -> prepared_survives_crash(Ctx) end}}]
      end}].

setup() ->
    ensure_epmd(),
    WasAlive = is_alive(),
    WasAlive orelse
        begin
            %% `localhost`, not the machine's host name, which may not resolve (e.g. on macOS)
            {ok, _} = net_kernel:start(list_to_atom("fs_web_" ++ os:getpid() ++ "@localhost"),
                                       #{name_domain => shortnames}),
            true
        end,
    fairslot_test_util:start_collector(),
    Paths = lists:usort([filename:dirname(code:which(M)) || M <- [fairslot_app, fairslot_test_util]]),
    Args = lists:append([["-pa", P] || P <- Paths]) ++ ["-setcookie", atom_to_list(erlang:get_cookie())],
    Peers = [begin
                 {ok, Pid, Node} = peer:start(#{name => peer:random_name(Tag), host => "localhost", args => Args}),
                 {Pid, Node}
             end || Tag <- [fs_a, fs_b, fs_c]],
    Nodes = [N || {_, N} <- Peers],
    Env = #{nodes => Nodes, web_nodes => [node()],
            hold_ms => 3000, hold_warn_ms => 1000, offer_ms => 3000, checkin_window_ms => 3000,
            quota_hours => 10, query_after_ms => 2000, refund_retry_ms => 300,
            history_flush_ms => 200, history_retry_ms => 1000},
    [ok = erpc:call(N, fairslot_test_util, start_app, [Env]) || N <- Nodes],
    [A, B, C] = Nodes,
    #{peers => Peers, a => A, b => B, c => C, was_alive => WasAlive}.

cleanup(#{peers := Peers, was_alive := WasAlive}) ->
    [try peer:stop(P) catch _:_ -> ok end || {P, _} <- Peers],
    fairslot_test_util:stop_collector(),
    WasAlive orelse net_kernel:stop().

routing(#{a := A, b := B, c := C}) ->
    {ok, Map} = req(C, <<"web">>, {partition_map}),
    ?assertMatch(#{epoch := 1, coordinator := A,
                   partitions := #{<<"rooms-B1">> := A, <<"rooms-B2">> := B, <<"equip-pool">> := C}}, Map),
    %% each node answers for what it owns, and forwards the rest
    T = slot(2, 9),
    {ok, #{hold_id := H}} = req(B, <<"alice">>, {hold, ?B2, T}),
    ?assertEqual(<<"rooms-B2">>, fairslot_gateway:partition_of_id(H)),
    ?assertEqual({error, slot_taken}, req(A, <<"bob">>, {hold, ?B2, T})),      % sent to A, served by B
    %% quota lives on the user's shard, wherever the slot is
    ?assertMatch({ok, #{used_hours := 1}}, req(C, <<"alice">>, {quota})),
    {ok, _} = req(C, <<"alice">>, {release, H}).

forwarding(#{a := A, c := C}) ->
    %% the web tier sends confirm / cancel / offers to the coordinator (A); the ID names the owner
    T = slot(2, 10),
    {ok, #{hold_id := H}} = req(C, <<"alice">>, {hold, ?PROJ, T}),
    {ok, #{booking_id := Bk}} = req(A, <<"alice">>, {confirm, H}),
    ?assertEqual(<<"equip-pool">>, fairslot_gateway:partition_of_id(Bk)),
    ?assertEqual({ok, #{}}, req(A, <<"alice">>, {cancel, Bk})).

bundle(#{a := A, b := B, c := C}) ->
    T = slot(2, 11),
    Id = req_id(),
    {ok, #{bundle_id := Id, booking_ids := [Room, Proj]}} =
        req(A, Id, <<"bob">>, {book_bundle, [{?B2, T}, {?PROJ, T}]}),
    ?assertEqual(<<"rooms-B2">>, fairslot_gateway:partition_of_id(Room)),     % booked on B
    ?assertEqual(<<"equip-pool">>, fairslot_gateway:partition_of_id(Proj)),   % booked on C
    ?assertEqual({error, slot_taken}, req(B, <<"carol">>, {hold, ?B2, T})),
    ?assertEqual({error, slot_taken}, req(C, <<"carol">>, {hold, ?PROJ, T})),
    ?assertMatch({ok, #{used_hours := 2}}, req(B, <<"bob">>, {quota})),
    %% the bundle also arrives from a non-coordinator node: forwarded to A
    ?assertEqual({error, {slot_taken, ?B2}}, req(C, <<"carol">>, {book_bundle, [{?B2, T}, {?B1, T}]})),
    wait(fun() -> element(1, req(A, <<"dave">>, {hold, ?B1, T})) =:= ok end).

replicated(#{a := A, b := B}) ->
    T = slot(2, 12),
    {ok, #{hold_id := H}} = req(A, <<"alice">>, {hold, ?B1, T}),
    {ok, #{booking_id := Bk}} = req(A, <<"alice">>, {confirm, H}),
    #{role := primary, seq := SeqA, tables := TabA} = erpc:call(A, fairslot_partition, info, [<<"rooms-B1">>]),
    #{role := backup, seq := SeqB, tables := TabB} = erpc:call(B, fairslot_partition, info, [<<"rooms-B1">>]),
    ?assertEqual(SeqA, SeqB),
    ?assertEqual(TabA, TabB),
    ?assertMatch(#{state := booked, user := <<"alice">>, id := Bk}, maps:get({?B1, T}, maps:get(slot, TabB))).

failover(#{peers := Peers, a := A, b := B, c := C}) ->
    T = slot(2, 13),
    Wait = slot(2, 14),
    %% before the crash, on A: a confirmed booking, a hold that will expire, a waitlist
    ConfirmId = req_id(),
    {ok, #{hold_id := H}} = req(A, <<"alice">>, {hold, ?B1, T}),
    {ok, #{booking_id := Bk}} = req(A, ConfirmId, <<"alice">>, {confirm, H}),
    {ok, #{hold_id := H2, expires_at := Exp}} = req(A, <<"bob">>, {hold, ?B1, Wait}),
    {ok, #{position := 1}} = req(A, <<"carol">>, {join_waitlist, ?B1, Wait}),
    %% a user whose quota shard is on A (quota-0)
    QUser = hd([U || I <- lists:seq(1, 100), U <- [iolist_to_binary(["u", integer_to_list(I)])],
                     fairslot_config_quota(U) =:= <<"quota-0">>]),
    {ok, #{hold_id := QH}} = req(B, QUser, {hold, ?B2, slot(2, 15)}),
    {ok, _} = req(B, QUser, {confirm, QH}),                  % a booking keeps its hour

    {PeerA, A} = lists:keyfind(A, 2, Peers),
    peer:stop(PeerA),

    %% B announces the move with a newer epoch
    #{epoch := E, node := B} =
        wait_event(fun(Ty, M) -> Ty =:= partition_moved andalso maps:get(partition, M) =:= <<"rooms-B1">> end),
    ?assert(E > 1),
    {ok, Map} = req(C, <<"web">>, {partition_map}),
    ?assertMatch(#{partitions := #{<<"rooms-B1">> := B, <<"quota-0">> := B}}, Map),

    %% no confirmed booking lost, and the resent confirm gets the stored answer, not a new booking
    ?assertEqual({ok, #{booking_id => Bk}}, req(B, ConfirmId, <<"alice">>, {confirm, H})),
    {ok, #{slots := Slots}} = req(B, <<"bob">>, {availability, ?B1, slot(2, 0)}),
    ?assert(lists:member(#{start => T, state => booked}, Slots)),
    ?assertEqual({error, slot_taken}, req(C, <<"dave">>, {hold, ?B1, T})),    % no double booking
    ?assertEqual({error, too_early}, req(B, <<"alice">>, {check_in, Bk})),   % B now serves the booking

    %% bob's hold expires on B (timer restarted from the replicated deadline) and the
    %% waitlist moves on: carol gets the offer
    wait_event(fun(Ty, M) -> Ty =:= hold_expired andalso maps:get(hold_id, M) =:= H2 end),
    ?assert(erlang:system_time(millisecond) >= Exp),
    #{offer_id := O} = wait_event(fun(Ty, M) -> Ty =:= offer andalso maps:get(user, M) =:= <<"carol">> end),
    ?assertMatch({ok, #{booking_id := _}}, req(B, <<"carol">>, {accept_offer, O})),

    %% the quota shard moved too, with the hour already taken
    ?assertMatch({ok, #{used_hours := 1}}, req(B, QUser, {quota})),
    ?assertMatch({ok, _}, req(C, QUser, {hold, ?PROJ, slot(2, 16)})),
    ?assertMatch({ok, #{used_hours := 2}}, req(C, QUser, {quota})),

    %% booking history queued on A before the crash (no web writer was up) was replicated:
    %% once the web tier's history mailbox appears, B delivers it
    fairslot_test_util:start_history_sink(0),
    try
        wait(fun() -> lists:member({Bk, booked}, fairslot_test_util:history()) end)
    after
        fairslot_test_util:stop_history_sink()
    end.

prepared_survives_crash(#{peers := Peers, a := A, c := C}) ->
    T = slot(2, 17),
    Tx = req_id(),
    %% this test node plays the coordinator for phase 1 against C (equip-pool, backup A)
    {fairslot_gateway, C} ! {fs_2pc, prepare, erpc:call(C, fairslot_map, epoch, []), Tx, self(), <<"zoe">>, [{?PROJ, T}]},
    ?assertEqual(yes, receive {fs_2pc, vote, Tx, {fairslot_gateway, C}, V} -> V after 3000 -> timeout end),
    %% the real coordinator (on A) has logged commit, but C dies before hearing it
    ok = erpc:call(A, fairslot_decision_log, install, [#{Tx => {commit, []}}]),
    {PeerC, C} = lists:keyfind(C, 2, Peers),
    peer:stop(PeerC),
    wait_event(fun(Ty, M) -> Ty =:= partition_moved andalso M =:= #{epoch => maps:get(epoch, M),
                                                                    partition => <<"equip-pool">>, node => A} end),
    %% A has the prepared hold (replicated), keeps it, asks the coordinator, and commits
    ?assertEqual({error, slot_taken}, req(A, <<"dave">>, {hold, ?PROJ, T})),
    wait(fun() ->
                 {ok, #{slots := Slots}} = req(A, <<"zoe">>, {availability, ?PROJ, slot(2, 0)}),
                 [S] = [S || S = #{start := St} <- Slots, St =:= T],
                 maps:is_key(booking_id, S)
         end).

fairslot_config_quota(User) ->
    <<"quota-", (integer_to_binary(erlang:phash2(User, 3)))/binary>>.

%% Distribution needs EPMD (same approach as fairslot_coordinator_dist_tests).
ensure_epmd() ->
    case erl_epmd:names({127, 0, 0, 1}) of
        {ok, _} -> ok;
        _ ->
            spawn(fun() -> os:cmd("epmd -daemon") end),
            wait(fun() -> element(1, erl_epmd:names({127, 0, 0, 1})) =:= ok end)
    end.
