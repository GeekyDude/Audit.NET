using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using ImmuDB;

namespace Audit.ImmuDB.Providers;

/// <summary>
/// Group commit for the non-verified, non-expiring writes of one ImmuDB connection.
/// Callers queue their key/value and await its commit. A fixed number of writer loops (one by default) take what is queued,
/// up to a maximum batch size, and write it with a single <c>SetAll</c> (one transaction), then complete every caller of that batch.
/// Nothing is acknowledged before it is committed, and the number of transactions in flight per connection stays at the number of writer loops,
/// however many requests are waiting.
/// </summary>
internal sealed class ImmuDbBatchWriter
{
    private readonly ImmuClient _client;
    private readonly int _maxBatchSize;
    private readonly ConcurrentQueue<PendingWrite> _queue = new();
    private readonly SemaphoreSlim _signal = new(0);
    private readonly Task[] _writers;
    private volatile bool _stopping;

    public ImmuDbBatchWriter(ImmuClient client, int maxBatchSize, int concurrentBatches)
    {
        _client = client;
        _maxBatchSize = Math.Max(1, maxBatchSize);
        _writers = Enumerable.Range(0, Math.Max(1, concurrentBatches))
            .Select(_ => Task.Run(RunAsync))
            .ToArray();
    }

    /// <summary>
    /// Queues a write and completes when it is committed, or faults with the error of the write.
    /// </summary>
    public Task WriteAsync(byte[] key, byte[] value)
    {
        if (_stopping)
        {
            throw new ObjectDisposedException(nameof(ImmuDbBatchWriter));
        }

        var pending = new PendingWrite(key, value);
        _queue.Enqueue(pending);
        _signal.Release();

        return pending.Completion.Task;
    }

    /// <summary>
    /// Stops accepting writes, lets the writer loops commit everything already queued, and waits for them.
    /// </summary>
    public Task StopAsync()
    {
        _stopping = true;
        _signal.Release(_writers.Length);

        return Task.WhenAll(_writers);
    }

    private async Task RunAsync()
    {
        var batch = new List<PendingWrite>(_maxBatchSize);
        while (true)
        {
            if (!_stopping)
            {
                await _signal.WaitAsync().ConfigureAwait(false);
            }

            batch.Clear();
            while (batch.Count < _maxBatchSize && _queue.TryDequeue(out var pending))
            {
                batch.Add(pending);
            }

            if (batch.Count == 0)
            {
                if (_stopping)
                {
                    return;
                }
                continue;
            }

            // One permit was released per queued item: consume those of the extra items taken into this batch
            for (var i = 1; i < batch.Count; i++)
            {
                _signal.Wait(0);
            }

            await WriteBatchAsync(batch).ConfigureAwait(false);
        }
    }

    private async Task WriteBatchAsync(List<PendingWrite> batch)
    {
        try
        {
            if (batch.Count == 1)
            {
                await ServerBusyRetry.RunAsync(() => _client.Set(batch[0].Key, batch[0].Value)).ConfigureAwait(false);
            }
            else
            {
                var kvs = batch.Select(p => new KVPair(p.Key, p.Value)).ToList();
                await ServerBusyRetry.RunAsync(() => _client.SetAll(kvs)).ConfigureAwait(false);
            }
        }
        catch (Exception ex)
        {
            if (batch.Count == 1 || ServerBusyRetry.IsServerBusy(ex))
            {
                // A single write failed, or the server stayed at its concurrency limit through every retry: report it to every caller of the batch
                foreach (var pending in batch)
                {
                    pending.Completion.TrySetException(ex);
                }
                return;
            }

            // One entry can fail the whole transaction (for example, the same key twice in one batch, or a value over the server's size limit).
            // Write the entries one by one, so that each caller gets the result of its own write.
            foreach (var pending in batch)
            {
                try
                {
                    await ServerBusyRetry.RunAsync(() => _client.Set(pending.Key, pending.Value)).ConfigureAwait(false);
                    pending.Completion.TrySetResult(true);
                }
                catch (Exception itemEx)
                {
                    pending.Completion.TrySetException(itemEx);
                }
            }
            return;
        }

        foreach (var pending in batch)
        {
            pending.Completion.TrySetResult(true);
        }
    }

    private sealed class PendingWrite
    {
        public PendingWrite(byte[] key, byte[] value)
        {
            Key = key;
            Value = value;
        }

        public byte[] Key { get; }
        public byte[] Value { get; }
        public TaskCompletionSource<bool> Completion { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }
}

/// <summary>
/// Retries a write that ImmuDB rejected because the database is at its concurrent-commit limit (<c>max concurrency limit exceeded</c>).
/// The server refuses such a write before writing anything, so it is safe to send again. The delay grows exponentially with jitter,
/// so that the clients of all application instances spread their retries out instead of retrying in step.
/// </summary>
internal static class ServerBusyRetry
{
    private const int MaxAttempts = 10;
    private static readonly ThreadLocal<Random> Jitter = new(() => new Random(Guid.NewGuid().GetHashCode()));

    public static bool IsServerBusy(Exception ex)
    {
        return ex.Message.IndexOf("max concurrency limit exceeded", StringComparison.OrdinalIgnoreCase) >= 0;
    }

    public static async Task RunAsync(Func<Task> write)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await write().ConfigureAwait(false);
                return;
            }
            catch (Exception ex) when (attempt < MaxAttempts && IsServerBusy(ex))
            {
                // 2, 4, 8 ... ms, at most 250 ms, times a random factor between 0.5 and 1.5
                var delayMs = Math.Min(250, 1 << attempt) * (0.5 + Jitter.Value.NextDouble());
                await Task.Delay(TimeSpan.FromMilliseconds(delayMs)).ConfigureAwait(false);
            }
        }
    }
}
