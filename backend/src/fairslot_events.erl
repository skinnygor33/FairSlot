%% Pushes events to the web tier (message contract §5):
%%   {events, WebNode} ! {fs_event, Type, Map}
%%
%% Web nodes are the ones configured in `web_nodes`, the ones seen sending requests (learn/1,
%% called by the gateway) and every hidden node connected to us (JInterface nodes are hidden).
%% Delivery is best effort: browsers re-fetch availability when they reconnect.
-module(fairslot_events).

-export([init/0, learn/1, push/2, web_nodes/0]).

-define(TAB, fairslot_web_nodes).

%% Called once by the gateway, which owns the table.
init() ->
    ets:new(?TAB, [named_table, public, set]),
    ok.

learn(Node) when Node =:= node() -> ok;
learn(Node) ->
    try ets:insert(?TAB, {Node}) catch error:badarg -> ok end,
    ok.

web_nodes() ->
    Learned = try [N || {N} <- ets:tab2list(?TAB)] catch error:badarg -> [] end,
    lists:usort(fairslot_config:get(web_nodes) ++ Learned ++ nodes(hidden)).

push(Type, Data) ->
    Msg = {fs_event, Type, Data},
    lists:foreach(fun(N) when N =:= node() ->
                          case whereis(events) of
                              undefined -> ok;
                              Pid -> Pid ! Msg
                          end;
                     (N) ->
                          erlang:send({events, N}, Msg, [noconnect])
                  end, web_nodes()),
    ok.
