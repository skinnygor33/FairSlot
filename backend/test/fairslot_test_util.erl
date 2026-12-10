%% Helpers for the back-end tests: send requests the way the web tier does (message contract
%% §2), collect pushed events like the web tier's `events` mailbox, and wait for conditions.
-module(fairslot_test_util).
-export([req/3, req/4, req_id/0, start_collector/0, stop_collector/0, events/0, events/1,
         wait_event/1, wait/1, wait/2, slot/2, current_hour/0, start_app/1, stop_app/0,
         start_history_sink/1, stop_history_sink/0, history/0]).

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

stop_app() ->
    application:stop(fairslot),
    [application:unset_env(fairslot, K) || {K, _} <- application:get_all_env(fairslot)],
    ok.
