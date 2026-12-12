using System.Globalization;
using HostLoom.Analyzers.Infrastructure;
using HostLoom.Analyzers.Usage;
using Microsoft.CodeAnalysis;
using Xunit;

namespace HostLoom.Analyzers.Tests;

public sealed class ActorDiscardedTaskAnalyzerTests
{
    [Theory]
    [InlineData("UpdateAsync()", "UpdateAsync")]
    [InlineData("_ = this.UpdateAsync()", "UpdateAsync")]
    [InlineData("_ = UpdateValueAsync()", "UpdateValueAsync")]
    [InlineData("_ = UpdateValueAsync().AsTask()", "UpdateValueAsync")]
    [InlineData("Forward()", "Forward")]
    [InlineData("_ = ReadAsync()", "ReadAsync")]
    [InlineData("_ = LocalAsync()", "LocalAsync")]
    [InlineData("_ = Task.Run(LocalAsync)", "Run")]
    [InlineData("_ = Task.Run(UpdateAsync)", "Run")]
    [InlineData("Task.Run(() => UpdateAsync())", "Run")]
    [InlineData("_ = Task.Run(async () => { await Task.Yield(); _count++; })", "Run")]
    public async Task Reports_once_on_the_discarded_invocation(string statement, string origin)
    {
        var diagnostics = await AnalyzeAsync(
            $$"""
            sealed class Catalog : IActor<int, int>
            {
                private int _count;
                async Task UpdateAsync() { await Task.Yield(); _count++; }
                async ValueTask UpdateValueAsync() => await UpdateAsync();
                Task<int> Forward() => ReadAsync().AsTask();
                async ValueTask<int> ReadAsync() { await UpdateAsync(); return _count; }

                public ValueTask<int> ReceiveAsync(int message, CancellationToken stopping)
                {
                    async Task LocalAsync() { await Task.Yield(); _count += message; }
                    {{statement}};
                    return ValueTask.FromResult(_count);
                }
            }
            """
        );

        var diagnostic = Assert.Single(diagnostics);
        Assert.Equal(HostLoomDiagnosticDescriptors.ActorDiscardedTaskDiagnosticId, diagnostic.Id);
        Assert.Equal(DiagnosticSeverity.Warning, diagnostic.Severity);
        Assert.Contains(
            $"'{origin}'",
            diagnostic.GetMessage(CultureInfo.InvariantCulture),
            StringComparison.Ordinal
        );
        var location = diagnostic.Location;
        var source = await location.SourceTree!.GetTextAsync(TestContext.Current.CancellationToken);
        Assert.Equal(
            statement.Replace("_ = ", "", StringComparison.Ordinal),
            source.ToString(location.SourceSpan)
        );
    }

    [Fact]
    public async Task Accepts_awaited_returned_joined_and_saved_work()
    {
        var diagnostics = await AnalyzeAsync(
            """
            sealed class Catalog : IActor<int, int>, IActor<string, int>
            {
                private int _count;
                async Task UpdateAsync() { await Task.Yield(); _count++; }
                async ValueTask<int> ReadAsync() { await Task.Yield(); return _count; }

                public async ValueTask<int> ReceiveAsync(int message, CancellationToken stopping)
                {
                    await UpdateAsync().ConfigureAwait(false);
                    var pending = ReadAsync();
                    await pending;
                    Task _;
                    _ = UpdateAsync();
                    await _;
                    await Task.WhenAll(UpdateAsync(), Task.CompletedTask);
                    await Task.Run(() => UpdateAsync());
                    return _count;
                }

                ValueTask<int> IActor<string, int>.ReceiveAsync(string message, CancellationToken stopping) =>
                    ReadAsync();
            }
            """
        );
        Assert.Empty(diagnostics);
    }

    [Fact]
    public async Task Ignores_independent_work_and_non_handler_bodies()
    {
        var diagnostics = await AnalyzeAsync(
            """
            sealed class Writer
            {
                public Task SaveAsync(int count) => Task.CompletedTask;
                public Task WriteAsync() => Task.CompletedTask;
            }
            sealed class Catalog : IActor<int, int>
            {
                readonly Writer _writer = new();
                int _count;
                Task UpdateAsync() => _writer.SaveAsync(_count);
                static Task PublishAsync(int snapshot) => Task.CompletedTask;
                int Increment() => ++_count;
                public ValueTask<int> ReceiveAsync(int message, CancellationToken stopping)
                {
                    var snapshot = _count;
                    _ = PublishAsync(_count);
                    _ = _writer.SaveAsync(_count);
                    _ = Task.Run(_writer.WriteAsync);
                    _ = Task.Run(() => PublishAsync(snapshot));
                    _ = Task.Run(static () => Task.CompletedTask);
                    _ = Task.Run(() => nameof(_count));
                    async Task PublishLocalAsync() => await PublishAsync(snapshot);
                    _ = PublishLocalAsync();
                    void Unused() => _ = UpdateAsync();
                    _ = Increment();
                    return ValueTask.FromResult(_count);
                }

                public void ReceiveAsync(string text, CancellationToken stopping) => _ = UpdateAsync();
            }
            sealed class Other
            {
                Task UpdateAsync() => Task.CompletedTask;
                public ValueTask<int> ReceiveAsync(int message, CancellationToken stopping)
                {
                    _ = UpdateAsync();
                    return ValueTask.FromResult(message);
                }
            }
            """
        );
        Assert.Empty(diagnostics);
    }

    [Fact]
    public async Task Reports_in_explicit_handlers_without_duplicating_async_void_warnings()
    {
        var diagnostics = await AnalyzeAsync(
            """
            sealed class Catalog : IActor<int, int>
            {
                int _count;
                async void Record() { await Task.Yield(); _count++; }
                async Task UpdateAsync() { await Task.Yield(); _count++; }

                async ValueTask<int> IActor<int, int>.ReceiveAsync(int message, CancellationToken stopping)
                {
                    Record();
                    _ = UpdateAsync();
                    await Task.Yield();
                    return _count;
                }
            }
            """
        );
        Assert.Equal(["HLM0019", "HLM0020"], diagnostics.Select(d => d.Id));
    }

    private static Task<Diagnostic[]> AnalyzeAsync(string source) =>
        AnalyzerTestHarness.AnalyzeAsync(
            """
            #pragma warning disable HLMEXP001
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            using HostLoom.Actors;

            """ + source,
            new ActorDiscardedTaskAnalyzer(),
            new ActorAsyncVoidAnalyzer()
        );
}
