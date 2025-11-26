%% Poolboy - A hunky Erlang worker pool factory

-module(poolboy).
-behaviour(gen_server).

-export([checkout/1, checkout/2, checkout/3
        ,checkin/2
        ,transaction/2, transaction/3
        ,child_spec/2, child_spec/3, child_spec/4
        ,start/1, start/2
        ,start_link/1, start_link/2
        ,stop/1
        ,status/1
        ]).

-export([init/1
        ,handle_call/3
        ,handle_cast/2
        ,handle_info/2
        ,terminate/2
        ,code_change/3
        ]).

-export_type([pool/0]).

-define(TIMEOUT, 5000).

-type pid_queue() :: queue:queue().

-type pool() ::
    Name :: (atom() | pid()) |
    {Name :: atom(), node()} |
    {local, Name :: atom()} |
    {global, GlobalName :: any()} |
    {via, Module :: atom(), ViaName :: any()}.

% Copied from gen:start_ret/0
-type start_ret() :: {'ok', pid()} | 'ignore' | {'error', term()}.

-record(state, {
    supervisor :: undefined | pid(),
    workers :: undefined | pid_queue(),
    waiting :: pid_queue(),
    monitors :: ets:tid(),
    size = 5 :: non_neg_integer(),
    overflow = 0 :: non_neg_integer(),
    max_overflow = 10 :: non_neg_integer(),
    strategy = lifo :: lifo | fifo,
    readiness = none :: none | wait,
    notify = false :: boolean(),
    overflow_delayed_disposal = false :: boolean(),
    overflow_delayed_interval = 60 :: pos_integer(),
    overflow_last_checkout = 0 :: integer(),
    not_ready :: pid_queue()
}).

-spec checkout(Pool :: pool()) -> pid().
checkout(Pool) ->
    checkout(Pool, true).

-spec checkout(Pool :: pool(), Block :: boolean()) -> pid() | full.
checkout(Pool, Block) ->
    checkout(Pool, Block, ?TIMEOUT).

-spec checkout(Pool :: pool(), Block :: boolean(), Timeout :: timeout())
    -> pid() | full.
checkout(Pool, Block, Timeout) ->
    CRef = make_ref(),
    try
        gen_server:call(Pool, {checkout, CRef, Block}, Timeout)
    catch
        Class:Reason:Stacktrace ->
            gen_server:cast(Pool, {cancel_waiting, CRef}),
            erlang:raise(Class, Reason, Stacktrace)
    end.

-spec checkin(Pool :: pool(), Worker :: pid()) -> ok.
checkin(Pool, Worker) when is_pid(Worker) ->
    gen_server:cast(Pool, {checkin, Worker}).

-spec transaction(Pool :: pool(), Fun :: fun((Worker :: pid()) -> any()))
    -> any().
transaction(Pool, Fun) ->
    transaction(Pool, Fun, ?TIMEOUT).

-spec transaction(Pool :: pool(), Fun :: fun((Worker :: pid()) -> any()),
    Timeout :: timeout()) -> any().
transaction(Pool, Fun, Timeout) ->
    Worker = poolboy:checkout(Pool, true, Timeout),
    try
        Fun(Worker)
    after
        ok = poolboy:checkin(Pool, Worker)
    end.

-spec child_spec(PoolId :: term(), PoolArgs :: proplists:proplist())
    -> supervisor:child_spec().
child_spec(PoolId, PoolArgs) ->
    child_spec(PoolId, PoolArgs, []).

-spec child_spec(PoolId :: term(),
                 PoolArgs :: proplists:proplist(),
                 WorkerArgs :: proplists:proplist())
    -> supervisor:child_spec().
child_spec(PoolId, PoolArgs, WorkerArgs) ->
    child_spec(PoolId, PoolArgs, WorkerArgs, tuple).

-spec child_spec(PoolId :: term(),
                 PoolArgs :: proplists:proplist(),
                 WorkerArgs :: proplists:proplist(),
                 ChildSpecFormat :: 'tuple' | 'map')
    -> supervisor:child_spec().
child_spec(PoolId, PoolArgs, WorkerArgs, tuple) ->
    {PoolId, {poolboy, start_link, [PoolArgs, WorkerArgs]},
     permanent, 5000, worker, [poolboy]};
child_spec(PoolId, PoolArgs, WorkerArgs, map) ->
    #{id => PoolId,
      start => {poolboy, start_link, [PoolArgs, WorkerArgs]},
      restart => permanent,
      shutdown => 5000,
      type => worker,
      modules => [poolboy]}.

-spec start(PoolArgs :: proplists:proplist())
    -> start_ret().
start(PoolArgs) ->
    start(PoolArgs, PoolArgs).

-spec start(PoolArgs :: proplists:proplist(),
            WorkerArgs:: proplists:proplist())
    -> start_ret().
start(PoolArgs, WorkerArgs) ->
    start_pool(start, PoolArgs, WorkerArgs).

-spec start_link(PoolArgs :: proplists:proplist())
    -> start_ret().
start_link(PoolArgs)  ->
    %% for backwards compatability, pass the pool args as the worker args as well
    start_link(PoolArgs, PoolArgs).

-spec start_link(PoolArgs :: proplists:proplist(),
                 WorkerArgs:: proplists:proplist())
    -> start_ret().
start_link(PoolArgs, WorkerArgs)  ->
    start_pool(start_link, PoolArgs, WorkerArgs).

-spec stop(Pool :: pool()) -> ok.
stop(Pool) ->
    gen_server:call(Pool, stop).

-spec status(Pool :: pool()) -> {atom(), integer(), integer(), integer()}.
status(Pool) ->
    gen_server:call(Pool, status).

init({PoolArgs, WorkerArgs}) ->
    process_flag(trap_exit, true),
    Monitors = ets:new(monitors, [private]),
    State = #state{workers = queue:new()
                  ,waiting = queue:new()
                  ,not_ready = queue:new()
                  ,monitors = Monitors
                  },
    init(PoolArgs, WorkerArgs, State).

init([{readiness, none} | Rest], WorkerArgs, State) ->
    init(Rest, WorkerArgs, State#state{readiness = none});
init([{readiness, wait} | Rest], WorkerArgs, State) ->
    init(Rest, WorkerArgs, State#state{readiness = wait});
init([{notify, true} | Rest], WorkerArgs, State) ->
    init(Rest, WorkerArgs, State#state{notify = true});
init([{notify, false} | Rest], WorkerArgs, State) ->
    init(Rest, WorkerArgs, State#state{notify = false});
init([{overflow_delayed_disposal, true} | Rest], WorkerArgs, State) ->
    init(Rest, WorkerArgs, State#state{overflow_delayed_disposal = true});
init([{overflow_delayed_disposal, false} | Rest], WorkerArgs, State) ->
    init(Rest, WorkerArgs, State#state{overflow_delayed_disposal = false});
init([{overflow_delayed_interval, Interval} | Rest], WorkerArgs, State) when is_integer(Interval), Interval > 0 ->
    init(Rest, WorkerArgs, State#state{overflow_delayed_interval = Interval});
init([{worker_module, Mod} | Rest], WorkerArgs, State) when is_atom(Mod) ->
    {ok, Sup} = poolboy_sup:start_link(Mod, WorkerArgs),
    init(Rest, WorkerArgs, State#state{supervisor = Sup});
init([{size, Size} | Rest], WorkerArgs, State) when is_integer(Size) ->
    init(Rest, WorkerArgs, State#state{size = Size});
init([{max_overflow, MaxOverflow} | Rest], WorkerArgs, State) when is_integer(MaxOverflow) ->
    init(Rest, WorkerArgs, State#state{max_overflow = MaxOverflow});
init([{strategy, lifo} | Rest], WorkerArgs, State) ->
    init(Rest, WorkerArgs, State#state{strategy = lifo});
init([{strategy, fifo} | Rest], WorkerArgs, State) ->
    init(Rest, WorkerArgs, State#state{strategy = fifo});
init([_ | Rest], WorkerArgs, State) ->
    init(Rest, WorkerArgs, State);
init([], _WorkerArgs, State) ->
    {ok, prepopulate(State)}.

handle_cast({checkin, Pid}, State = #state{monitors = Monitors}) ->
    case ets:lookup(Monitors, Pid) of
        [{Pid, _, MRef}] ->
            true = erlang:demonitor(MRef),
            true = ets:delete(Monitors, Pid),
            NewState = handle_checkin(Pid, State),
            {noreply, NewState};
        [] ->
            {noreply, State}
    end;

handle_cast({ready, Pid}, #state{monitors = Monitors, not_ready = NotReady} = State) ->
    case ets:lookup(Monitors, Pid) of
        [] ->
            NewNotReady = filter_worker_by_pid(Pid, NotReady),
            {noreply, handle_checkin(Pid, State#state{not_ready = NewNotReady})};
        [{Pid, _, _MRef}] ->
            {noreply, State}
    end;

handle_cast({not_ready, Pid}, State = #state{monitors = Monitors, workers = Workers, not_ready = NotReady}) ->
    case ets:lookup(Monitors, Pid) of
        [] ->
            NewWorkers = filter_worker_by_pid(Pid, Workers),
            NewNotReady = queue:in(Pid, NotReady),
            {noreply, State#state{workers = NewWorkers, not_ready = NewNotReady}};
        [{Pid, _, _MRef}] ->
            {noreply, State}
    end;

handle_cast({cancel_waiting, CRef}, State) ->
    case ets:match(State#state.monitors, {'$1', CRef, '$2'}) of
        [[Pid, MRef]] ->
            demonitor(MRef, [flush]),
            true = ets:delete(State#state.monitors, Pid),
            NewState = handle_checkin(Pid, State),
            {noreply, NewState};
        [] ->
            Cancel = fun({_, Ref, MRef}) when Ref =:= CRef ->
                             demonitor(MRef, [flush]),
                             false;
                        (_) ->
                             true
                     end,
            Waiting = queue:filter(Cancel, State#state.waiting),
            {noreply, State#state{waiting = Waiting}}
    end;

handle_cast(_Msg, State) ->
    {noreply, State}.

handle_call({checkout, CRef, Block}, {FromPid, _} = From, State) ->
    #state{supervisor = Sup,
           workers = Workers,
           monitors = Monitors,
           overflow = Overflow,
           max_overflow = MaxOverflow,
           strategy = Strategy,
           readiness = Readiness
           } = State,
    case get_worker_with_strategy(Workers, Strategy) of
        {{value, Pid},  Left} ->
            MRef = erlang:monitor(process, FromPid),
            true = ets:insert(Monitors, {Pid, CRef, MRef}),
            notify(checkout, Pid, State#state.notify),
            {reply, Pid, State#state{workers = Left}};
        {empty, _Left} when MaxOverflow > 0, Overflow < MaxOverflow ->
            case Readiness of
                none ->
                    {Pid, MRef} = new_worker(Sup, FromPid),
                    true = ets:insert(Monitors, {Pid, CRef, MRef}),
                    notify(checkout, Pid, State#state.notify),
                    {reply, Pid, State#state{overflow = Overflow + 1}};
                wait when Block =:= false ->
                    {reply, full, State};
                wait ->
                    MRef = erlang:monitor(process, FromPid),
                    Waiting = queue:in({From, CRef, MRef}, State#state.waiting),
                    NotReady = queue:in(new_worker(Sup), State#state.not_ready),
                    {noreply, State#state{waiting = Waiting, not_ready = NotReady, overflow = Overflow + 1}}
            end;
        {empty, _Left} when Block =:= false ->
            {reply, full, State};
        {empty, _Left} ->
            MRef = erlang:monitor(process, FromPid),
            Waiting = queue:in({From, CRef, MRef}, State#state.waiting),
            {noreply, State#state{waiting = Waiting}}
    end;

handle_call(status, _From, State) ->
    #state{workers = Workers,
           not_ready = NotReady,
           monitors = Monitors,
           overflow = Overflow} = State,
    StateName = state_name(State),
    {reply, {StateName, queue:len(Workers), Overflow, ets:info(Monitors, size), queue:len(NotReady)}, State};
handle_call(get_avail_workers, _From, State) ->
    Workers = State#state.workers,
    {reply, Workers, State};
handle_call(get_all_workers, _From, State) ->
    Sup = State#state.supervisor,
    WorkerList = supervisor:which_children(Sup),
    {reply, WorkerList, State};
handle_call(get_all_monitors, _From, State) ->
    Monitors = ets:select(State#state.monitors,
                          [{{'$1', '_', '$2'}, [], [{{'$1', '$2'}}]}]),
    {reply, Monitors, State};
handle_call(stop, _From, State) ->
    {stop, normal, ok, State};
handle_call(_Msg, _From, State) ->
    Reply = {error, invalid_message},
    {reply, Reply, State}.

handle_info({'DOWN', MRef, _, _, _}, State) ->
    case ets:match(State#state.monitors, {'$1', '_', MRef}) of
        [[Pid]] ->
            true = ets:delete(State#state.monitors, Pid),
            NewState = handle_checkin(Pid, State),
            {noreply, NewState};
        [] ->
            Waiting = queue:filter(fun ({_, _, R}) -> R =/= MRef end, State#state.waiting),
            {noreply, State#state{waiting = Waiting}}
    end;

handle_info({'EXIT', Pid, _Reason}, State) ->
    #state{supervisor = Sup
          ,monitors = Monitors
          ,readiness = Readiness
          } = State,
    case ets:lookup(Monitors, Pid) of
        [{Pid, _, MRef}] ->
            true = erlang:demonitor(MRef),
            true = ets:delete(Monitors, Pid),
            NewState = handle_worker_exit(Pid, State),
            {noreply, NewState};
        [] ->
            case queue:member(Pid, State#state.workers)
                 orelse queue:member(Pid, State#state.not_ready)
            of
                true ->
                    W = filter_worker_by_pid(Pid, State#state.workers),
                    N = filter_worker_by_pid(Pid, State#state.not_ready),
                    case Readiness of
                        none -> {noreply, State#state{workers = queue:in(new_worker(Sup), W), not_ready = N}};
                        wait -> {noreply, State#state{not_ready = queue:in(new_worker(Sup), N), workers = W}}
                    end;
                false ->
                    {noreply, State}
            end
    end;

handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, State) ->
    ok = lists:foreach(fun (W) -> unlink(W) end, queue:to_list(State#state.workers)),
    ok = lists:foreach(fun (W) -> unlink(W) end, queue:to_list(State#state.not_ready)),
    true = exit(State#state.supervisor, shutdown),
    ok.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

start_pool(StartFun, PoolArgs, WorkerArgs) ->
    case proplists:get_value(name, PoolArgs) of
        undefined ->
            gen_server:StartFun(?MODULE, {PoolArgs, WorkerArgs}, []);
        Name ->
            gen_server:StartFun(Name, ?MODULE, {PoolArgs, WorkerArgs}, [])
    end.

new_worker(Sup) ->
    {ok, Pid} = supervisor:start_child(Sup, []),
    true = link(Pid),
    Pid.

new_worker(Sup, FromPid) ->
    Pid = new_worker(Sup),
    Ref = erlang:monitor(process, FromPid),
    {Pid, Ref}.

get_worker_with_strategy(Workers, fifo) ->
    queue:out(Workers);
get_worker_with_strategy(Workers, lifo) ->
    queue:out_r(Workers).

dismiss_worker(Sup, Pid) ->
    true = unlink(Pid),
    supervisor:terminate_child(Sup, Pid).

filter_worker_by_pid(Pid, Workers) ->
    queue:filter(fun (WPid) -> WPid =/= Pid end, Workers).

prepopulate(#state{size = Size} = State) ->
    populate(State, Size).

populate(#state{supervisor = Sup, readiness = none, workers = Workers} = State, Size) ->
    State#state{workers = lists:foldl(fun(_, Q) -> queue:in(new_worker(Sup), Q) end, Workers, lists:seq(1, Size))};
populate(#state{supervisor = Sup, readiness = wait, not_ready = NotReady} = State, Size) ->
    State#state{not_ready = lists:foldl(fun(_, Q) -> queue:in(new_worker(Sup), Q) end, NotReady, lists:seq(1, Size))}.

handle_checkin(Pid, State) ->
    #state{supervisor = Sup
          ,waiting = Waiting
          ,monitors = Monitors
          ,overflow = Overflow
          ,overflow_last_checkout = LastOverflowCheckout
          ,overflow_delayed_disposal = OverflowDelayedDisposal
          ,overflow_delayed_interval = OverflowDelayedInterval
          } = State,
    notify(checkin, Pid, State#state.notify),
    case queue:out(Waiting) of
        {{value, {From, CRef, MRef}}, Left} ->
            true = ets:insert(Monitors, {Pid, CRef, MRef}),
            notify(checkout, Pid, State#state.notify),
            gen_server:reply(From, Pid),
            case Overflow > 0 of
                true -> State#state{waiting = Left, overflow_last_checkout = erlang:monotonic_time()};
                false -> State#state{waiting = Left}
            end;
        {empty, Empty} when Overflow > 0  andalso OverflowDelayedDisposal ->
            ElapsedSec = erlang:convert_time_unit(erlang:monotonic_time() - LastOverflowCheckout, native, second),
            case ElapsedSec > OverflowDelayedInterval of
                true ->
                    ok = dismiss_worker(Sup, Pid),
                    State#state{waiting = Empty, overflow = Overflow - 1};
                false ->
                    Workers = queue:in(Pid, State#state.workers),
                    State#state{workers = Workers, waiting = Empty}
            end;
        {empty, Empty} when Overflow > 0 ->
            ok = dismiss_worker(Sup, Pid),
            State#state{waiting = Empty, overflow = Overflow - 1};
        {empty, Empty} ->
            Workers = queue:in(Pid, State#state.workers),
            State#state{workers = Workers, waiting = Empty, overflow = 0}
    end.

handle_worker_exit(Pid, #state{readiness = none} = State) ->
    #state{supervisor = Sup
          ,monitors = Monitors
          ,overflow = Overflow
          } = State,
    case queue:out(State#state.waiting) of
        {{value, {From, CRef, MRef}}, LeftWaiting} ->
            NewWorker = new_worker(State#state.supervisor),
            true = ets:insert(Monitors, {NewWorker, CRef, MRef}),
            notify(checkout, Pid, State#state.notify),
            gen_server:reply(From, NewWorker),
            State#state{waiting = LeftWaiting};
        {empty, Empty} when Overflow > 0 ->
            State#state{overflow = Overflow - 1, waiting = Empty};
        {empty, Empty} ->
            W = filter_worker_by_pid(Pid, State#state.workers),
            Workers = queue:in(new_worker(Sup), W),
            State#state{workers = Workers, waiting = Empty}
    end;
handle_worker_exit(Pid, #state{readiness = wait, overflow = 0, supervisor = Sup} = State) ->
    W = filter_worker_by_pid(Pid, State#state.workers),
    N = filter_worker_by_pid(Pid, State#state.not_ready),
    State#state{not_ready = queue:in(new_worker(Sup), N), workers = W};
handle_worker_exit(_Pid, #state{readiness = wait, overflow = Overflow} = State) ->
    State#state{overflow = Overflow - 1}.

state_name(State = #state{overflow = Overflow}) when Overflow < 1 ->
    #state{max_overflow = MaxOverflow, workers = Workers} = State,
    case queue:len(Workers) == 0 of
        true when MaxOverflow < 1 -> full;
        true -> overflow;
        false -> ready
    end;
state_name(#state{overflow = MaxOverflow, max_overflow = MaxOverflow}) ->
    full;
state_name(_State) ->
    overflow.

-spec notify(checkin | checkout, pid(), boolean()) -> ok.
notify(_Msg, _Pid, false) -> ok;
notify(Msg, Pid, true) -> catch(gen_server:cast(Pid, {poolboy, Msg})).
