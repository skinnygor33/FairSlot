%% Failure detection, coordinator election, takeover, and rejoin (proposal §4).
%%
%% Every node runs one of these. It watches the other back-end nodes (Erlang node monitoring)
%% and, whenever something changes and once per tick:
%%   - without a majority of the cluster it does nothing (and the gateway refuses to serve),
%%   - if the coordinator is gone, it runs a bully election: a node asks the nodes before it
%%     in the `nodes` list and wins if none of them answers,
%%   - if this node is the coordinator, it compares the partition map with the nodes that are
%%     up and publishes a better one if needed (plan/4).
%%
%% A partition is assigned as #{primary, backup, joining}. `backup` is always a node that has
%% every write the primary has acknowledged (possibly one that is down right now), so it is
%% the only one that may take over. Another node is first named as `joining`: the primary
%% sends it the state, and only when it has everything does it become the backup. Without
%% this, a node could take over a partition it knows nothing about when a second link breaks
%% just after the first one.
%%
%% plan/4 decides the assignments:
%%   - primary down            -> its backup takes over; another node joins
%%   - backup down             -> another node joins; until it has the state, writes wait
%%   - a node came (back) up   -> it joins its own partitions, becomes their backup, and then
%%                                primary again (rebalancing to fairslot_config:initial_map/0)
%%
%% Roles follow the map: when a map is installed, apply_roles/0 starts and stops this node's
%% partitions and the 2PC coordinator. The partitions read their role from the map themselves.
-module(fairslot_failover).
-behaviour(gen_server).

-export([start_link/0, plan/4]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

init([]) ->
    ok = net_kernel:monitor_nodes(true),
    %% A restarted node must not act on the initial map: the others may have moved on.
    Others = fairslot_config:backend_nodes() -- [node()],
    adopt_newest(fairslot_map:statuses(Others)),
    apply_roles(),
    self() ! tick,
    {ok, #{seen => fairslot_map:up_nodes(),
           boot_until => now_ms() + fairslot_config:get(boot_wait_ms),
           election => none,            % none | {Ref, answer | map}
           skewed => [],
           connecting => none}}.

handle_call(_Req, _From, S) ->
    {reply, {error, unknown_call}, S}.

handle_cast(_Msg, S) ->
    {noreply, S}.

handle_info(tick, S) ->
    erlang:send_after(fairslot_config:get(tick_ms), self(), tick),
    {noreply, check(reconnect(S))};
handle_info({nodeup, Node}, S) ->
    {noreply, case is_member(Node) of true -> check(S); false -> S end};
handle_info({nodedown, Node}, S) ->
    case is_member(Node) of
        true ->
            Up = fairslot_map:up_nodes(),
            fairslot_map:has_majority() orelse
                logger:warning("fairslot: ~p down, only ~p left: no majority, not serving", [Node, Up]),
            {noreply, check(S)};
        false ->
            {noreply, S}
    end;
handle_info(map_installed, S) ->
    apply_roles(),
    {noreply, S#{election := none}};

%% a primary has sent its whole state to a joining node
handle_info({joined, _Part}, S) ->
    {noreply, check(S)};

%% bully election
handle_info({election, From}, S) ->
    {?MODULE, From} ! {answer, node()},
    {noreply, check(S)};
handle_info({answer, _From}, S = #{election := {_Ref, answer}}) ->
    {noreply, S#{election := wait(map)}};        % a higher node is alive: it will publish a map
handle_info({election_timeout, Ref}, S = #{election := {Ref, answer}}) ->
    {noreply, win(S#{election := none})};
handle_info({election_timeout, Ref}, S = #{election := {Ref, map}}) ->
    {noreply, check(S#{election := none})};      % it did not: start again
handle_info(_Other, S) ->
    {noreply, S}.

is_member(Node) ->
    lists:member(Node, maps:get(nodes, fairslot_map:get())).

%% ------------------------------------------------------------------ what to do now

check(S0 = #{seen := Seen}) ->
    Map = #{nodes := Cluster, coordinator := Coord} = fairslot_map:get(),
    Up = fairslot_map:up_nodes(),
    S = S0#{seen := lists:usort(Up ++ Seen)},
    %% While the cluster is starting, a node nobody has seen yet is late, not dead.
    Dead = [N || N <- Cluster -- Up, lists:member(N, Seen) orelse now_ms() > maps:get(boot_until, S)],
    case fairslot_map:is_majority(length(Up), Map) of
        false -> S#{election := none};
        true when Coord =:= node() -> reconcile(Map, Dead, S);
        true ->
            case lists:member(Coord, Dead) of
                true -> elect(Cluster, Up, S);
                false -> S
            end
    end.

elect(Cluster, Up, S = #{election := none}) ->
    case [N || N <- lists:takewhile(fun(N) -> N =/= node() end, Cluster), lists:member(N, Up)] of
        [] ->
            win(S);
        Higher ->
            [{?MODULE, N} ! {election, node()} || N <- Higher],
            S#{election := wait(answer)}
    end;
elect(_Cluster, _Up, S) ->
    S.                                            % an election is already running

wait(Stage) ->
    Ref = make_ref(),
    erlang:send_after(fairslot_config:get(election_ms) * case Stage of answer -> 1; map -> 4 end,
                      self(), {election_timeout, Ref}),
    {Ref, Stage}.

%% No higher node is up: become coordinator. The old coordinator may have published a map
%% that did not reach this node, so start from the newest one.
win(S) ->
    Up = fairslot_map:up_nodes(),
    adopt_newest(fairslot_map:statuses(Up -- [node()])),
    Map = #{coordinator := Coord, epoch := E, nodes := Cluster} = fairslot_map:get(),
    case lists:member(Coord, Up) orelse not fairslot_map:is_majority(length(Up), Map) of
        true ->
            S;
        false ->
            logger:notice("fairslot: ~p is the new coordinator (epoch ~p)", [node(), E + 1]),
            publish(Map#{epoch := E + 1, coordinator := node(),
                         partitions := plan(Map, Cluster -- Up, Up, fun(_, _, _) -> false end)}),
            S
    end.

%% Coordinator: keeps every node on the newest map and the map in line with the live nodes.
reconcile(Map = #{epoch := E, partitions := Parts}, Dead, S) ->
    Statuses = fairslot_map:statuses(fairslot_map:up_nodes() -- [node()]),
    case adopt_newest(Statuses) of
        true ->
            S;                                    % deposed meanwhile
        false ->
            [gen_server:cast({fairslot_map, N}, {update, Map}) || {N, #{epoch := NE}, _} <- Statuses, NE < E],
            Ready = [node() | [N || {N, _, _} <- Statuses]],
            case plan(Map, Dead, Ready, fun fairslot_partition:is_synced/3) of
                Parts -> ok;
                New -> publish(Map#{epoch := E + 1, partitions := New})
            end,
            check_clocks(Statuses, S)
    end.

publish(Map) ->
    case fairslot_map:publish(Map) of
        ok -> ok;
        {error, Reason} -> logger:warning("fairslot: map epoch ~p not installed: ~p", [maps:get(epoch, Map), Reason])
    end.

adopt_newest(Statuses) ->
    Mine = fairslot_map:epoch(),
    case lists:reverse(lists:keysort(1, [{E, M} || {_, M = #{epoch := E}, _} <- Statuses, E > Mine])) of
        [] -> false;
        [{_, Newest} | _] -> _ = fairslot_map:update(Newest), true
    end.

%% ------------------------------------------------------------------ partition layout

%% New assignment of every partition. Dead: nodes considered down. Ready: nodes whose back-end
%% answers. Synced(Part, Primary, Node): true if Node has the primary's whole state.
plan(#{partitions := Parts}, Dead, Ready, Synced) ->
    #{partitions := Home} = fairslot_config:initial_map(),
    maps:map(fun(P, A) ->
                     place(A, maps:get(P, Home, A), Dead, Ready, fun(Pr, N) -> Synced(P, Pr, N) end)
             end, Parts).

place(A = #{primary := Pr, backup := B, joining := J0}, #{primary := HomePr, backup := HomeB}, Dead, Ready, Synced) ->
    IsDead = fun(N) -> lists:member(N, Dead) end,
    J = case IsDead(J0) of true -> none; false -> J0 end,
    Pick = fun(Not) ->
                   case [N || N <- [HomePr, HomeB | Ready], lists:member(N, Ready), not IsDead(N), not lists:member(N, Not)] of
                       [N | _] -> N;
                       [] -> none
                   end
           end,
    Join = fun(N) -> A#{joining := case lists:member(N, Ready) of true -> N; false -> none end} end,
    case {IsDead(Pr), B =:= none orelse IsDead(B)} of
        {true, false} ->
            %% the old primary has the same state, should it come back before the others are ready
            #{primary => B, backup => Pr, joining => Pick([B, Pr])};
        {true, true} ->
            New = case J of none -> Pick([Pr, B]); _ -> J end,
            logger:error("fairslot: primary ~p and backup ~p are both down, going on with ~p", [Pr, B, New]),
            case New of
                none -> A;
                _ -> #{primary => New, backup => Pr, joining => Pick([New, Pr])}
            end;
        {false, BackupDown} when J =/= none ->
            case Synced(Pr, J) of
                true -> A#{backup := J, joining := none};
                false when BackupDown; J =:= HomePr; J =:= HomeB -> A;
                false -> A#{joining := none}       % the backup is back: not needed any more
            end;
        {false, true} ->
            A#{joining := Pick([Pr, B])};
        {false, false} when Pr =:= HomePr, B =:= HomeB ->
            A#{joining := none};
        {false, false} when Pr =:= HomePr ->
            Join(HomeB);
        {false, false} when B =:= HomePr ->
            case Synced(Pr, B) of
                true -> #{primary => B, backup => Pr, joining => none};     % hand over
                false -> A#{joining := none}
            end;
        {false, false} ->
            Join(HomePr)
    end.

%% ------------------------------------------------------------------ roles of this node

apply_roles() ->
    Map = #{partitions := Parts} = fairslot_map:get(),
    Mine = [P || {P, A} <- lists:sort(maps:to_list(Parts)), lists:member(node(), maps:values(A))],
    Running = [P || {partition, P} <- fairslot_role_sup:running()],
    [fairslot_role_sup:stop({partition, P}) || P <- Running -- Mine],
    [fairslot_role_sup:start({partition, P}) || P <- Mine -- Running],
    [fairslot_partition:refresh(P) || P <- Mine],
    case maps:get(coordinator, Map) =:= node() andalso fairslot_config:get(start_coordinator) of
        true -> start_coordinator();
        false -> fairslot_role_sup:stop(coordinator)
    end.

%% A new coordinator first collects the decision log from the other nodes, then completes
%% the bundles its predecessor left behind.
start_coordinator() ->
    case lists:member(coordinator, fairslot_role_sup:running()) of
        true -> ok;
        false ->
            ok = fairslot_decision_log:collect(),
            ok = fairslot_role_sup:start(coordinator),
            {ok, N} = fairslot_coordinator:recover(),
            N > 0 andalso logger:notice("fairslot: completing ~p unfinished bundle(s)", [N]),
            ok
    end.

%% ------------------------------------------------------------------ connections and clocks

%% Erlang does not reconnect by itself after a network partition heals.
reconnect(S = #{connecting := Pid}) ->
    Missing = maps:get(nodes, fairslot_map:get()) -- fairslot_map:up_nodes(),
    case Missing =:= [] orelse (is_pid(Pid) andalso is_process_alive(Pid)) of
        true -> S;
        false -> S#{connecting := spawn(fun() -> [net_kernel:connect_node(N) || N <- Missing] end)}
    end.

%% Deadlines are wall-clock times and tolerate clock_skew_ms. NTP keeps the clocks closer than
%% that; if it does not, say so.
check_clocks(Statuses, S = #{skewed := Before}) ->
    Max = fairslot_config:get(clock_skew_ms),
    Skewed = [N || {N, _, Off} <- Statuses, abs(Off) > Max],
    [logger:warning("fairslot: clock of ~p is ~p ms off (tolerance ~p ms): check NTP", [N, Off, Max])
     || {N, _, Off} <- Statuses, lists:member(N, Skewed -- Before)],
    S#{skewed := Skewed}.

now_ms() ->
    erlang:monotonic_time(millisecond).
