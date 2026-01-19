using System.Collections.Concurrent;

namespace multithread;

internal static class MultithreadTask {
    private static void Main() {
        var cts = new CancellationTokenSource();
        var mySyncContext = new MySyncContext(cts.Token);
        
        ThreadPool.QueueUserWorkItem((_) => {
            for (var i = 0; i < 10; i++) {
                SynchronizationContext.SetSynchronizationContext(mySyncContext);
                SynchronizationContext.Current?.Post(
                    (_) => {
                        Console.WriteLine($"Send work to thread: #{Thread.CurrentThread.ManagedThreadId}");
                        SynchronizationContext.Current.Post((_) => 
                            Console.WriteLine($"Thread number #{Thread.CurrentThread.ManagedThreadId} is working"), 
                            null);
                    }, null
                );
            }
        });

        Console.ReadKey();

        for (var i = 0; i < 10; i++) {
            mySyncContext.Post((_) => {
                    SynchronizationContext.SetSynchronizationContext(mySyncContext);
                    Console.WriteLine($"Send work to thread: #{Thread.CurrentThread.ManagedThreadId}");
                    SynchronizationContext.Current?.Post((_) => 
                        Console.WriteLine($"Thread number #{Thread.CurrentThread.ManagedThreadId} is working"),
                        null);
                }, null
            );
        }

        Console.ReadKey();
        cts.Cancel();
        Console.WriteLine("Finished");
        Console.ReadKey();
    }
}

class Context {
    public CancellationToken Token { get; set; }
    public ConcurrentQueue<(SendOrPostCallback, object?)> Queue { get; set; }
    public ManualResetEventSlim WorkAvailable { get; set; }
}

class MySyncContext : SynchronizationContext {
    private readonly ConcurrentQueue<(SendOrPostCallback, object?)> _queue = new();
    private readonly ManualResetEventSlim _workAvailable = new(false);
    private readonly Thread[] _threads;
    private readonly CancellationToken _token;
    
    public MySyncContext(CancellationToken token) {
        _token = token;
        _threads = new Thread[4];
        
        for (var i = 0; i < 4; i++) {
            var context = new Context { 
                Token = token, 
                Queue = _queue, 
                WorkAvailable = _workAvailable 
            };
            _threads[i] = new Thread(ThreadBody) { IsBackground = true };
            _threads[i].Start(context);
        }
    }

    public override void Post(SendOrPostCallback d, object? state) {
        _queue.Enqueue((d, state));
        _workAvailable.Set();
    }

    public override void Send(SendOrPostCallback d, object? state) {
        _token.ThrowIfCancellationRequested();
        var completionEvent = new ManualResetEventSlim(false);
        Exception? exception = null;

        Post((s) => {
            try {
                d(state);
            }
            catch (Exception ex) {
                exception = ex;
            }
            finally {
                completionEvent.Set();
            }
        }, null);

        if (!completionEvent.Wait(Timeout.Infinite, _token)) {
            throw new OperationCanceledException(_token);
        }

        if (exception != null) {
            throw new AggregateException("Exception during Send operation", exception);
        }
    }

    private void ThreadBody(object parameter) {
        SetSynchronizationContext(this);
        Console.WriteLine($"Started new thread: #{Thread.CurrentThread.ManagedThreadId}");
        if (parameter is not Context context) return;

        try
        {
            while (!context.Token.IsCancellationRequested)
            {
                if (context.Queue.TryDequeue(out var workItem))
                {
                    var (method, state) = workItem;
                    method(state);
                    if (context.Queue.IsEmpty)
                    {
                        context.WorkAvailable.Reset();
                    }
                }
                else
                {
                    var workAvailable = context.WorkAvailable.Wait(100, context.Token);
                    if (!workAvailable && context.Queue.IsEmpty) {
                        Thread.Yield();
                    }
                }
            }
        }
        catch (OperationCanceledException)
        {
            Console.WriteLine($"Thread {Thread.CurrentThread.ManagedThreadId} finished");
        }
    }
    
    public void Dispose() {
        _workAvailable.Dispose();
    }
}