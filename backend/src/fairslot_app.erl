%% FairSlot back-end application. Start one per back-end node, with the same `nodes` list
%% everywhere (see backend/README.md); without it the node runs alone and owns everything.
-module(fairslot_app).
-behaviour(application).

-export([start/2, stop/1]).

start(_Type, _Args) ->
    fairslot_sup:start_link().

stop(_State) ->
    ok.
