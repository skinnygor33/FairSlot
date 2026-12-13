%% Static configuration of the back-end: policy constants and the initial partition layout.
%%
%% Everything comes from the `fairslot` application environment, with the defaults of the
%% proposal (5 min holds, 10 min offers, 15 min check-in window, 10 h weekly quota). Tests
%% shorten the timers through the same environment.
%%
%% Partitions (proposal §3): rooms are partitioned by building (`rooms-B1`, `rooms-B2`, ...),
%% the equipment pool is one partition (`equip-pool`), and users are spread over quota shards
%% (`quota-0` .. `quota-N`). Each partition has a primary and a backup node.
-module(fairslot_config).

-export([get/1, backend_nodes/0, resources/0, quota_shards/0, initial_map/0,
         partition_of_resource/1, quota_partition/1, kind/1]).

-define(DEFAULTS, #{hold_ms => 5 * 60000,          % a hold lasts 5 min
                    hold_warn_ms => 60000,         % hold_expiring event 1 min before
                    offer_ms => 10 * 60000,        % a waitlist offer lasts 10 min
                    checkin_window_ms => 15 * 60000,
                    quota_hours => 10,             % per user and week
                    no_show_free => 1,             % no-shows without consequences ...
                    no_show_window_ms => 28 * 86400000,   % ... in the last 4 weeks;
                    no_show_penalty_hours => 2,    % each further one lowers the weekly quota ...
                    quota_min_hours => 2,          % ... down to this
                    clock_skew_ms => 1000,         % tolerance of every expiry check between nodes
                    first_hour => 8,               % availability covers 08:00-21:00
                    last_hour => 21,
                    query_after_ms => 10000,       % 2PC: ask the coordinator after 10 s prepared
                    repl_timeout => 1500,          % wait for the backup's ack, or for a new backup
                    tick_ms => 1000,               % cluster control: compare the map with the live nodes
                    boot_wait_ms => 10000,         % at start-up, wait this long for nodes not seen yet
                    election_ms => 500,            % bully: wait for an answer of a higher node
                    quota_timeout => 3000,         % wait for the quota shard on hold / accept
                    prepare_timeout => 4000,       % gateway waits for local partitions (coordinator: 5 s)
                    refund_retry_ms => 2000,
                    history_flush_ms => 1000,      % send queued booking history to the web tier
                    history_retry_ms => 5000,      % resend history not acked by then
                    history_batch => 200,          % records per message
                    web_nodes => [],               % extra nodes to push events to (also learned)
                    start_coordinator => true}).

-define(DEFAULT_RESOURCES,
        [<<"room:B1-101">>, <<"room:B1-102">>, <<"room:B2-201">>, <<"room:B2-202">>,
         <<"equip:proj-01">>, <<"equip:proj-02">>, <<"equip:ws-01">>]).

get(Key) ->
    case application:get_env(fairslot, Key) of
        {ok, V} -> V;
        undefined -> maps:get(Key, ?DEFAULTS)
    end.

%% Back-end nodes, in a fixed order. Default: this node alone (week 1 single-node mode).
backend_nodes() ->
    case application:get_env(fairslot, nodes) of
        {ok, [_ | _] = Ns} -> Ns;
        _ -> [node()]
    end.

resources() ->
    case application:get_env(fairslot, resources) of
        {ok, Rs} -> [iolist_to_binary(R) || R <- Rs];
        undefined -> ?DEFAULT_RESOURCES
    end.

quota_shards() ->
    case application:get_env(fairslot, quota_shards) of
        {ok, N} when is_integer(N), N > 0 -> N;
        _ -> length(backend_nodes())
    end.

%% `room:B1-101` -> `rooms-B1`;  `equip:proj-01` -> `equip-pool`.
-spec partition_of_resource(binary()) -> binary() | undefined.
partition_of_resource(<<"room:", Rest/binary>>) ->
    case binary:split(Rest, <<"-">>) of
        [Building, _Room] when Building =/= <<>> -> <<"rooms-", Building/binary>>;
        _ -> undefined
    end;
partition_of_resource(<<"equip:", _/binary>>) ->
    <<"equip-pool">>;
partition_of_resource(_) ->
    undefined.

-spec quota_partition(binary()) -> binary().
quota_partition(User) ->
    <<"quota-", (integer_to_binary(erlang:phash2(User, quota_shards())))/binary>>.

kind(<<"quota-", _/binary>>) -> quota;
kind(_) -> resources.

%% The first partition map (fairslot_failover explains the fields). Partitions are dealt round-robin over the nodes; the backup of a
%% partition is the next node. With nodes [a, b, c]: rooms-B1 a/b, rooms-B2 b/c,
%% equip-pool c/a, quota-0 a/b, quota-1 b/c, quota-2 c/a. The coordinator is the first node.
initial_map() ->
    Nodes = backend_nodes(),
    Resources = resources(),
    Owned = [{R, P} || R <- Resources, P <- [partition_of_resource(R)], P =/= undefined],
    ResParts = lists:usort([P || {_, P} <- Owned]),
    %% rooms first (sorted), then the equipment pool, then quota shards
    {Rooms, Others} = lists:partition(fun(<<"rooms-", _/binary>>) -> true; (_) -> false end, ResParts),
    QuotaParts = [<<"quota-", (integer_to_binary(I))/binary>> || I <- lists:seq(0, quota_shards() - 1)],
    N = length(Nodes),
    Assign = fun(Parts) ->
                     lists:zipwith(fun(P, I) ->
                                           Primary = lists:nth((I rem N) + 1, Nodes),
                                           Backup = case N of
                                                        1 -> none;
                                                        _ -> lists:nth(((I + 1) rem N) + 1, Nodes)
                                                    end,
                                           {P, #{primary => Primary, backup => Backup, joining => none}}
                                   end, Parts, lists:seq(0, length(Parts) - 1))
             end,
    #{epoch => 1,
      coordinator => hd(Nodes),
      nodes => Nodes,
      partitions => maps:from_list(Assign(Rooms ++ Others) ++ Assign(QuotaParts)),
      resources => maps:from_list(Owned)}.
