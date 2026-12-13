%% Weekly quota counter of one quota shard (proposal §4). Pure functions over a fairslot_store.
%%
%% Hours are taken through *reservations* with a caller-chosen ID: the request ID of a hold or
%% an accepted offer, or the transaction ID of a bundle. Reserving the same ID twice counts
%% once, so a request resent after a failover never takes two hours. Hours come back one at a
%% time with release/3, each under a token (the slot), so a repeated release is ignored too.
%%
%% A reservation counts against the week in which it was made (Monday 00:00 UTC), which is
%% also the week `{quota}` reports.
%%
%% Repeated no-shows reduce the quota (proposal §2): the first no-show in no_show_window_ms
%% (4 weeks) is free, every further one costs no_show_penalty_hours of the weekly limit,
%% down to quota_min_hours. Hours already booked are not taken away.
%%
%% Tables:
%%   resv  ResvId => #{user, week, hours, released := [Token], status := held | prepared | committed, at}
%%   used  {User, WeekStart} => Hours
%%   no_show  User => [{At, BookingId}]   in the penalty window
%%   aborted  TxId => true                bundles aborted here, so a late `prepare` is refused
-module(fairslot_quota).

-export([reserve/5, release/3, no_show/5, usage/3, prepare/5, commit/3, abort/3, tx_prepared/2,
         timers/2, week_start/1]).

-define(DAY, 86400000).

%% -> {ok | {error, quota_exceeded}, Store}
reserve(Id, User, Hours, Ctx, S) ->
    reserve(Id, User, Hours, held, Ctx, S).

reserve(Id, User, Hours, Status, Ctx = #{now := Now}, S) ->
    case fairslot_store:get(resv, Id, S) of
        #{} ->
            {ok, S};
        undefined ->
            Week = week_start(Now),
            Used = fairslot_store:get(used, {User, Week}, 0, S),
            case Used + Hours > limit(User, Ctx, S) of
                true ->
                    {{error, quota_exceeded}, S};
                false ->
                    S1 = fairslot_store:put(resv, Id, #{user => User, week => Week, hours => Hours,
                                                        released => [], status => Status, at => Now}, S),
                    {ok, fairslot_store:put(used, {User, Week}, Used + Hours, S1)}
            end
    end.

release(Id, Token, S) ->
    case fairslot_store:get(resv, Id, S) of
        undefined ->
            S;
        #{released := Released} = R ->
            case lists:member(Token, Released) of
                true -> S;
                false -> give_back(Id, R#{released := [Token | Released]}, 1, S)
            end
    end.

give_back(Id, R = #{user := User, week := Week, hours := Hours, released := Released}, N, S) ->
    S1 = fairslot_store:put(used, {User, Week}, max(0, fairslot_store:get(used, {User, Week}, 0, S) - N), S),
    case length(Released) >= Hours of
        true -> fairslot_store:del(resv, Id, S1);
        false -> fairslot_store:put(resv, Id, R, S1)
    end.

usage(User, Ctx = #{now := Now}, S) ->
    Week = week_start(Now),
    {ok, #{used_hours => fairslot_store:get(used, {User, Week}, 0, S),
           limit_hours => limit(User, Ctx, S),
           no_shows => length(recent_no_shows(User, Ctx, S)),
           week_start => Week}}.

%% A missed check-in, reported by the resource partition. Idempotent per booking.
no_show(BookingId, User, At, Ctx, S) ->
    Recent = recent_no_shows(User, Ctx, S),
    case lists:keymember(BookingId, 2, Recent) of
        true -> S;
        false -> fairslot_store:put(no_show, User, [{At, BookingId} | Recent], S)
    end.

recent_no_shows(User, Ctx = #{now := Now}, S) ->
    Since = Now - (cfg(Ctx))(no_show_window_ms),
    [N || N = {At, _} <- fairslot_store:get(no_show, User, [], S), At > Since].

%% ------------------------------------------------------------------ 2PC participant

%% Items :: [{quota, Hours}] (normally one). Reserves the hours of the whole bundle.
prepare(TxId, User, Items, Ctx, S) ->
    Hours = lists:sum([H || {quota, H} <- Items]),
    case {fairslot_store:get(aborted, TxId, S), fairslot_store:get(resv, TxId, S)} of
        {true, _} ->
            {{no, aborted}, S, []};
        {_, #{}} ->
            {yes, S, []};
        _ ->
            case reserve(TxId, User, Hours, prepared, Ctx, S) of
                {ok, S1} -> {yes, S1, [{timer, {tx_query, TxId}, maps:get(now, Ctx) + (cfg(Ctx))(query_after_ms)}]};
                {{error, Reason}, S1} -> {{no, Reason}, S1, []}
            end
    end.

commit(TxId, _Ctx, S) ->
    case fairslot_store:get(resv, TxId, S) of
        #{status := prepared} = R -> {#{}, fairslot_store:put(resv, TxId, R#{status := committed}, S), []};
        _ -> {#{}, S, []}
    end.

abort(TxId, _Ctx, S) ->
    case fairslot_store:get(resv, TxId, S) of
        #{status := prepared, hours := Hours, released := Released} = R ->
            S1 = give_back(TxId, R#{released := lists:duplicate(Hours, abort)}, Hours - length(Released), S),
            {#{}, fairslot_store:put(aborted, TxId, true, S1), []};
        undefined ->
            case fairslot_store:get(aborted, TxId, S) of
                true -> {#{}, S, []};
                undefined -> {#{}, fairslot_store:put(aborted, TxId, true, S), []}
            end;
        _Committed ->
            {#{}, S, []}
    end.

tx_prepared(TxId, S) ->
    case fairslot_store:get(resv, TxId, S) of
        #{status := prepared} -> true;
        _ -> false
    end.

timers(Ctx, S) ->
    [{timer, {tx_query, Id}, At + (cfg(Ctx))(query_after_ms)}
     || {Id, #{status := prepared, at := At}} <- maps:to_list(fairslot_store:table(resv, S))].

%% ------------------------------------------------------------------ helpers

%% Monday 00:00 UTC of the week containing T. 1 Jan 1970 was a Thursday.
week_start(T) ->
    Days = T div ?DAY,
    (Days - ((Days + 3) rem 7)) * ?DAY.

limit(User, Ctx, S) ->
    Cfg = cfg(Ctx),
    Extra = max(0, length(recent_no_shows(User, Ctx, S)) - Cfg(no_show_free)),
    max(min(Cfg(quota_min_hours), Cfg(quota_hours)), Cfg(quota_hours) - Extra * Cfg(no_show_penalty_hours)).

cfg(#{cfg := Cfg}) -> Cfg.
