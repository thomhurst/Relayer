using System.Threading.Channels;
using Microsoft.Extensions.Logging;

namespace Relayer.Tests;

/// <summary>Keeps every log entry of one test, so the test can wait for the entry that it expects.</summary>
internal sealed class LogCapture : ILoggerProvider, ILogger
{
    private readonly Channel<Entry> _entries = Channel.CreateUnbounded<Entry>();

    internal sealed record Entry(LogLevel Level, int Id, string? Event, string Message, Exception? Exception);

    /// <summary>Returns the next entry of a <c>LoggerMessage</c> method, and drops the entries before it.</summary>
    internal async Task<Entry> NextAsync(string method, CancellationToken token)
    {
        while (true)
        {
            var entry = await _entries.Reader.ReadAsync(token);

            if (entry.Event == method)
            {
                return entry;
            }
        }
    }

    /// <summary>Returns the entries of the given <c>LoggerMessage</c> methods written so far, and drops all other entries.</summary>
    internal List<Entry> Take(params ReadOnlySpan<string> methods)
    {
        var entries = new List<Entry>();

        while (_entries.Reader.TryRead(out var entry))
        {
            if (entry.Event is { } name && methods.Contains(name))
            {
                entries.Add(entry);
            }
        }

        return entries;
    }

    public ILogger CreateLogger(string categoryName)
    {
        return this;
    }

    public IDisposable? BeginScope<TState>(TState state) where TState : notnull
    {
        return null;
    }

    public bool IsEnabled(LogLevel logLevel)
    {
        return true;
    }

    public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
    {
        _entries.Writer.TryWrite(new(logLevel, eventId.Id, eventId.Name, formatter(state, exception), exception));
    }

    public void Dispose()
    {
    }
}
