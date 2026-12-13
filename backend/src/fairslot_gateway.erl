%% `fairslot_gateway`: the entry point of a back-end node (message contract §2, 2PC protocol §1).
%%
%% Web-tier requests `{fs_req, ReqId, Epoch, From, User, Op}` are routed, never executed here:
%%   - availability / hold / join_waitlist      -> partition of the resource
%%   - release / confirm / cancel / check_in /
%%     accept_offer / decline_offer             -> partition encoded in the ID (`h-17@rooms-B1`)
%%   - quota                                    -> the user's quota shard
%%   - book_bundle                              -> the coordinator (fairslot_coordinator)
%%   - partition_map                            -> answered here
%% If the partition is primary on this node the message goes to its process, which replies to
%% From directly; otherwise it is forwarded to the owner's gateway (at most twice, so nodes with
%% different maps cannot bounce a request forever). The web tier sends ID-only ops to the
%% coordinator, so forwarding is the normal path for them.
%%
%% 2PC messages `{fs_2pc, ...}` addressed to this node are split over the local partitions
%% by a short-lived process per message, which votes or acks once for the whole node.
-module(fairslot_gateway).
-behaviour(gen_server).

-export([start_link/0, partition_of_id/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-define(MAX_HOPS, 2).

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

init([]) ->
    fairslot_events:init(),
    {ok, #{}}.

handle_call(_Req, _From, S) ->
    {reply, {error, unknown_call}, S}.

handle_cast(_Msg, S) ->
    {noreply, S}.

handle_info(Msg = {fs_req, _, _, From, _, _}, S) when is_pid(From) ->
    fairslot_events:learn(node(From)),
    route_if_majority(Msg, 0),
    {noreply, S};
handle_info({fs_fwd, Hops, Msg}, S) ->
    route_if_majority(Msg, Hops),
    {noreply, S};
handle_info({fs_2pc, prepare, Epoch, TxId, Coord, User, Items}, S) ->
    spawn(fun() -> Coord ! {fs_2pc, vote, TxId, me(), prepare_local(Epoch, TxId, User, Items)} end),
    {noreply, S};
handle_info({fs_2pc, Decision, _Epoch, TxId, Coord}, S) when Decision =:= commit; Decision =:= abort ->
    spawn(fun() -> decide_local(Decision, TxId, Coord) end),
    {noreply, S};
handle_info(_Other, S) ->
    {noreply, S}.

%% ------------------------------------------------------------------ requests

%% A node cut off from the majority stops serving, reads included: its partitions may have
%% been taken over (proposal §4). The web tier then tries another node.
route_if_majority(Msg = {fs_req, ReqId, _, From, _, _}, Hops) ->
    case fairslot_map:has_majority() of
        true -> route(Msg, Hops);
        false -> From ! {fs_reply, ReqId, {error, no_majority}}
    end.

route(Msg = {fs_req, ReqId, _Epoch, From, User, Op}, Hops) ->
    case target(Op, User) of
        {reply, Result} ->
            From ! {fs_reply, ReqId, Result};
        {partition, P} ->
            case fairslot_map:owner(P) of
                undefined ->
                    From ! {fs_reply, ReqId, {error, not_found}};
                Node when Node =:= node() ->
                    case whereis(fairslot_partition:name(P)) of
                        undefined -> From ! {fs_reply, ReqId, {error, unavailable}};
                        Pid -> Pid ! Msg
                    end;
                Node ->
                    forward(Node, Msg, Hops)
            end;
        coordinator ->
            {book_bundle, Items} = Op,
            case whereis(fairslot_coordinator) of
                undefined -> forward(fairslot_map:coordinator(), Msg, Hops);
                _ -> fairslot_coordinator:book_bundle(ReqId, User, Items, From)
            end
    end.

forward(Node, Msg, Hops) when Hops < ?MAX_HOPS, Node =/= node() ->
    {?MODULE, Node} ! {fs_fwd, Hops + 1, Msg},
    ok;
forward(_Node, {fs_req, ReqId, _, From, _, _}, _Hops) ->
    From ! {fs_reply, ReqId, {error, {wrong_owner, fairslot_map:epoch()}}}.

target({partition_map}, _User) ->
    {reply, {ok, fairslot_map:contract_map()}};
target({quota}, User) ->
    {partition, fairslot_config:quota_partition(User)};
target({book_bundle, _Items}, _User) ->
    coordinator;
target(Op, _User) when tuple_size(Op) =:= 3, element(1, Op) =:= availability;
                       tuple_size(Op) =:= 3, element(1, Op) =:= hold;
                       tuple_size(Op) =:= 3, element(1, Op) =:= join_waitlist ->
    resource_target(element(2, Op));
target({Name, Id}, _User) when Name =:= release; Name =:= confirm; Name =:= cancel; Name =:= check_in;
                               Name =:= accept_offer; Name =:= decline_offer ->
    case partition_of_id(Id) of
        undefined -> {reply, {error, not_found}};
        P -> {partition, P}
    end;
target(Op, _User) ->
    {reply, {error, {bad_request, iolist_to_binary(io_lib:format("unknown op ~0p", [Op]))}}}.

resource_target(ResId) when is_binary(ResId) ->
    case maps:find(ResId, maps:get(resources, fairslot_map:get())) of
        {ok, P} -> {partition, P};
        error -> {reply, {error, not_found}}
    end;
resource_target(_) ->
    {reply, {error, not_found}}.

%% `h-17@rooms-B1` -> `rooms-B1`
partition_of_id(Id) when is_binary(Id) ->
    case binary:split(Id, <<"@">>) of
        [_, P] when P =/= <<>> -> P;
        _ -> undefined
    end;
partition_of_id(_) ->
    undefined.

%% ------------------------------------------------------------------ 2PC participant

me() -> {?MODULE, node()}.

%% Prepares every local partition that owns part of the bundle; yes only if all say yes.
prepare_local(Epoch, TxId, User, Items) ->
    Groups = lists:foldl(fun({quota, _} = Q, Acc) ->
                                 add(fairslot_config:quota_partition(User), Q, Acc);
                            ({ResId, _Start} = It, Acc) ->
                                 add(maps:get(ResId, maps:get(resources, fairslot_map:get()), {unknown, ResId}), It, Acc);
                            (_, Acc) ->
                                 add({unknown, bad_item}, bad, Acc)
                         end, #{}, Items),
    case [R || {unknown, R} <- maps:keys(Groups)] of
        [Unknown | _] ->
            {no, {not_found, Unknown}};
        [] ->
            NotLocal = [P || P <- maps:keys(Groups), fairslot_map:owner(P) =/= node()],
            case NotLocal of
                [_ | _] ->
                    {no, {wrong_owner, fairslot_map:epoch()}};
                [] ->
                    Timeout = fairslot_config:get(prepare_timeout),
                    Votes = [{P, call(P, {prepare, Epoch, TxId, User, Its}, Timeout)}
                             || {P, Its} <- maps:to_list(Groups)],
                    case [V || {_, V} <- Votes, V =/= yes] of
                        [] ->
                            yes;
                        [No | _] ->
                            [call(P, {decide, abort, TxId}, Timeout) || {P, yes} <- Votes],
                            case No of
                                {no, _} -> No;
                                _ -> {no, {participant_unavailable, node()}}
                            end
                    end
            end
    end.

add(Key, Item, Acc) ->
    maps:update_with(Key, fun(L) -> L ++ [Item] end, [Item], Acc).

%% Applies the decision in every local primary (idempotent, #{} where nothing was prepared)
%% and acks once with all the booking IDs. No ack if a partition did not answer: the
%% coordinator resends the decision.
decide_local(Decision, TxId, Coord) ->
    Timeout = fairslot_config:get(prepare_timeout),
    Results = [call(P, {decide, Decision, TxId}, Timeout) || P <- fairslot_map:local_primaries()],
    case lists:all(fun({ok, _}) -> true; (_) -> false end, Results) of
        true ->
            Ids = lists:foldl(fun({ok, M}, Acc) -> maps:merge(Acc, M) end, #{}, Results),
            Coord ! {fs_2pc, ack, TxId, me(), Ids};
        false ->
            ok
    end.

call(P, Msg, Timeout) ->
    try gen_server:call(fairslot_partition:name(P), Msg, Timeout)
    catch exit:Reason -> {error, Reason}
    end.
