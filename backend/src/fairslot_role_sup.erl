%% The processes this node runs because of its current roles in the partition map: one per
%% partition it is primary or backup of, and the 2PC coordinator. fairslot_failover starts and
%% stops them when the map changes; this supervisor restarts them if they crash (a partition
%% then reloads its state from its backup).
-module(fairslot_role_sup).
-behaviour(supervisor).

-export([start_link/0, init/1, start/1, stop/1, running/0]).

start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

init([]) ->
    {ok, {#{strategy => one_for_one, intensity => 10, period => 10}, []}}.

start(Id) ->
    case supervisor:start_child(?MODULE, spec(Id)) of
        {ok, _} -> ok;
        {error, {already_started, _}} -> ok
    end.

stop(Id) ->
    case supervisor:terminate_child(?MODULE, Id) of
        ok -> supervisor:delete_child(?MODULE, Id);
        {error, not_found} -> ok
    end.

running() ->
    [Id || {Id, _, _, _} <- supervisor:which_children(?MODULE)].

spec({partition, P} = Id) ->
    #{id => Id, start => {fairslot_partition, start_link, [P]}};
spec(coordinator) ->
    #{id => coordinator,
      start => {fairslot_coordinator, start_link, [#{router => fun fairslot_routes:router/1,
                                                     redirect => fun fairslot_routes:redirect/1,
                                                     epoch => fun fairslot_map:epoch/0}]}}.
