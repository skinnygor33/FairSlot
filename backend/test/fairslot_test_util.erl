%% Helpers for the back-end tests: send requests the way the web tier does (message contract
%% §2), collect pushed events like the web tier's `events` mailbox, and wait for conditions.
-module(fairslot_test_util).
-export([req/3, req/4, req_id/0, start_collector/0, stop_collector/0, events/0, events/1,
         wait_event/1, wait/1, wait/2, slot/2, current_hour/0, start_app/1, stop_app/0,
         start_history_sink/1, stop_history_sink/0, history/0, wait_ready/1,
         start_cluster/0, stop_cluster/1, kill_node/2, restart_node/2, isolate/2, heal/2]).

-define(HOUR, 3600000).
-define(DAY, 86400000).

req_id() ->
    iolist_to_binary(["req-", integer_to_list(erlang:unique_integer([positive]))]).

%% Sends {fs_req, ...} to the gateway of Node and waits for {fs_reply, ...}.
req(Node, User, Op) ->
    req(Node, req_id(), User, Op).

req(Node, ReqId, User, Op) ->
    {fairslot_gateway, Node} ! {fs_req, ReqId, epoch(Node), self(), User, Op},
    receive {fs_reply, ReqId, Result} -> Result
    after 6000 -> error({no_reply, Node, Op})
    end.

epoch(Node) when Node =:= node() -> fairslot_map:epoch();
epoch(Node) -> erpc:call(Node, fairslot_map, epoch, []).

%% A process registered as `events` that keeps every {fs_event, Type, Map} it receives.
start_collector() ->
    Tab = ets:new(fairslot_test_events, [public, ordered_set, named_table]),
    Pid = spawn(fun() -> collect(Tab) end),
    register(events, Pid),
    Tab.

collect(Tab) ->
    receive
        {fs_event, Type, Map} ->
            ets:insert(Tab, {erlang:unique_integer([monotonic]), {Type, Map}}),
            collect(Tab);
        stop ->
            ok
    end.

%% A process registered as `history` that plays the web tier's history writer: it keeps
%% every record and acks it, except the first IgnoreBatches messages (to test resends).
start_history_sink(IgnoreBatches) ->
    Tab = ets:new(fairslot_test_history, [public, bag, named_table]),
    Pid = spawn(fun() -> sink(Tab, IgnoreBatches) end),
    register(history, Pid),
    Tab.

sink(Tab, Ignore) ->
    receive
        {fs_history, _From, Records} when Ignore > 0 ->
            [ets:insert(Tab, {ignored, R}) || R <- Records],
            sink(Tab, Ignore - 1);
        {fs_history, From, Records} ->
            [ets:insert(Tab, {written, R}) || R <- Records],
            From ! {fs_history_ack, [maps:get(key, R) || R <- Records]},
            sink(Tab, 0);
        stop ->
            ok
    end.

stop_history_sink() ->
    case whereis(history) of
        undefined -> ok;
        Pid -> unregister(history), Pid ! stop
    end,
    catch_delete(fairslot_test_history).

%% Records written so far, as {BookingId, Status}.
history() ->
    lists:usort([{B, St} || {written, #{booking_id := B, status := St}} <- ets:tab2list(fairslot_test_history)]).

stop_collector() ->
    case whereis(events) of
        undefined -> ok;
        Pid -> unregister(events), Pid ! stop
    end,
    catch_delete(fairslot_test_events).

catch_delete(Tab) ->
    try ets:delete(Tab) catch error:badarg -> ok end.

events() ->
    [E || {_, E} <- ets:tab2list(fairslot_test_events)].

events(Type) ->
    [M || {T, M} <- events(), T =:= Type].

%% Waits for an event matching Pred(Type, Map) and returns its map.
wait_event(Pred) ->
    wait(fun() ->
                 case [M || {T, M} <- events(), Pred(T, M)] of
                     [M | _] -> {true, M};
                     [] -> false
                 end
         end).

wait(Cond) ->
    wait(Cond, 100).
wait(_Cond, 0) ->
    error(timeout);
wait(Cond, N) ->
    case Cond() of
        true -> ok;
        {true, V} -> V;
        _ -> timer:sleep(50), wait(Cond, N - 1)
    end.

%% Start of the slot at Hour (UTC) DaysAhead days from today.
slot(DaysAhead, Hour) ->
    (erlang:system_time(millisecond) div ?DAY + DaysAhead) * ?DAY + Hour * ?HOUR.

current_hour() ->
    erlang:system_time(millisecond) div ?HOUR * ?HOUR.

%% Starts the application on this node with the given environment.
start_app(Env) ->
    application:load(fairslot),
    [application:set_env(fairslot, K, V) || {K, V} <- maps:to_list(Env)],
    {ok, _} = application:ensure_all_started(fairslot),
    ok.

%% Waits until every partition of the cluster has a primary that serves and an in-sync backup.
wait_ready(Nodes) ->
    wait(fun() ->
                 Maps = [erpc:call(N, fairslot_map, get, []) || N <- Nodes],
                 #{partitions := Parts} = hd(Maps),
                 length(lists:usort(Maps)) =:= 1 andalso
                     lists:all(fun({P, #{primary := Pr, backup := B}}) ->
                                       lists:member(Pr, Nodes) andalso lists:member(B, Nodes)
                                           andalso fairslot_partition:is_synced(P, Pr, B)
                               end, maps:to_list(Parts))
         end, 300).

stop_app() ->
    application:stop(fairslot),
    [application:unset_env(fairslot, K) || {K, _} <- application:get_all_env(fairslot)],
    ok.

%% ------------------------------------------------------------------ a three-node cluster

%% Three back-end nodes (OTP `peer`); this test node plays the web tier. Returns
%% #{peers := [{Pid, Node}], a, b, c := Node, was_alive := boolean()}.
start_cluster() ->
    ensure_epmd(),
    WasAlive = is_alive(),
    WasAlive orelse
        begin
            %% `localhost`, not the machine's host name, which may not resolve (e.g. on macOS)
            {ok, _} = net_kernel:start(list_to_atom("fs_web_" ++ os:getpid() ++ "@localhost"),
                                       #{name_domain => shortnames, hidden => true}),
            true
        end,
    start_collector(),
    Nodes = [A, B, C] = [list_to_atom(peer:random_name(Tag) ++ "@localhost") || Tag <- [fs_a, fs_b, fs_c]],
    Peers = [{start_peer(N), N} || N <- Nodes],
    [ok = erpc:call(N, ?MODULE, start_app, [cluster_env(Nodes)]) || N <- Nodes],
    wait_ready(Nodes),
    #{peers => Peers, a => A, b => B, c => C, was_alive => WasAlive}.

cluster_env(Nodes) ->
    #{nodes => Nodes, web_nodes => [node()],
      hold_ms => 3000, hold_warn_ms => 1000, offer_ms => 3000, checkin_window_ms => 3000,
      quota_hours => 10, query_after_ms => 2000, refund_retry_ms => 300,
      history_flush_ms => 200, history_retry_ms => 1000, clock_skew_ms => 100,
      tick_ms => 200, boot_wait_ms => 5000, election_ms => 300}.

%% The control connection is stdio, so a node can be cut off from the others and still be told
%% to come back. The peers are not linked to the test process (setup runs in its own).
start_peer(Node) ->
    [Name, _] = string:split(atom_to_list(Node), "@"),
    Paths = lists:usort([filename:dirname(code:which(M)) || M <- [fairslot_app, ?MODULE]]),
    Args = lists:append([["-pa", P] || P <- Paths]) ++ ["-setcookie", atom_to_list(erlang:get_cookie()),
                                                                "-kernel", "prevent_overlapping_partitions", "false"],
    {ok, Pid, Node} = peer:start(#{name => Name, host => "localhost", args => Args, connection => standard_io}),
    true = net_kernel:connect_node(Node),
    Pid.

stop_cluster(#{peers := Peers, was_alive := WasAlive} = Ctx) ->
    [try peer:stop(P) catch _:_ -> ok end || {P, _} <- Peers ++ maps:get(restarted, Ctx, [])],
    stop_collector(),
    WasAlive orelse net_kernel:stop().

%% A crash: the node is gone without any goodbye.
kill_node(Node, #{peers := Peers}) ->
    {Pid, Node} = lists:keyfind(Node, 2, Peers),
    MRef = monitor(process, Pid),
    try peer:cast(Pid, erlang, halt, [1, [{flush, false}]]) catch _:_ -> ok end,
    receive {'DOWN', MRef, process, Pid, _} -> ok after 5000 -> error(still_running) end.

%% Starts a crashed node again under its old name. Returns the new context.
restart_node(Node, Ctx = #{peers := Peers, a := A, b := B, c := C}) ->
    Pid = start_peer(Node),
    ok = erpc:call(Node, ?MODULE, start_app, [cluster_env([A, B, C])]),
    Ctx#{peers := lists:keystore(Node, 2, Peers, {Pid, Node})}.

%% Cuts the links between Node and the other back-end nodes. The test node (the web tier)
%% still reaches all of them, which is the worst case for a double booking.
isolate(Node, Ctx) ->
    cut(Node, Ctx, 'cut-here', 'cut-there'),         % two different cookies: neither side gets in
    [erpc:call(Node, erlang, disconnect_node, [N]) || N <- others(Node, Ctx)],
    ok.

heal(Node, Ctx) ->
    cut(Node, Ctx, erlang:get_cookie(), erlang:get_cookie()).

cut(Node, Ctx, Here, There) ->
    [begin
         erpc:call(Node, erlang, set_cookie, [N, Here]),
         erpc:call(N, erlang, set_cookie, [Node, There])
     end || N <- others(Node, Ctx)],
    ok.

others(Node, #{a := A, b := B, c := C}) ->
    [A, B, C] -- [Node].

%% Distribution needs EPMD. `os:cmd("epmd -daemon")` never returns on Windows (the daemon
%% keeps the output pipe open), so start it from a throwaway process and poll.
ensure_epmd() ->
    case erl_epmd:names({127, 0, 0, 1}) of
        {ok, _} -> ok;
        _ ->
            spawn(fun() -> os:cmd("epmd -daemon") end),
            wait(fun() -> element(1, erl_epmd:names({127, 0, 0, 1})) =:= ok end)
    end.
