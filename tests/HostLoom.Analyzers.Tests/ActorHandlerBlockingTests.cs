using System.Globalization;
using HostLoom.Analyzers.Infrastructure;
using HostLoom.Analyzers.Usage;
using Microsoft.CodeAnalysis;
using Xunit;

namespace HostLoom.Analyzers.Tests;

public sealed class ActorHandlerBlockingTests
{
    [Theory]
    [InlineData("Thread.Sleep(10)", "Thread.Sleep")]
    [InlineData("Sleep(TimeSpan.FromSeconds(1))", "Thread.Sleep")]
    [InlineData("pending.Wait()", ".Wait()")]
    [InlineData("pending.Wait(1)", ".Wait()")]
    [InlineData("pending.Wait(stopping)", ".Wait()")]
    [InlineData("pending.Wait(default(CancellationToken))", ".Wait()")]
    [InlineData("_ = pending.Result", ".Result")]
    [InlineData("_ = value.Result", ".Result")]
    [InlineData("_ = new ValueTask<int>(pending).Result", ".Result")]
    [InlineData(
        "_ = pending.ConfigureAwait(false).GetAwaiter().GetResult()",
        ".GetAwaiter().GetResult()"
    )]
    [InlineData("_ = value.GetAwaiter().GetResult()", ".GetAwaiter().GetResult()")]
    public async Task Reports_the_blocking_operation_inside_a_handler(
        string statement,
        string member
    )
    {
        var diagnostic = Assert.Single(await AnalyzeBodyAsync(statement + ";"));
        Assert.Equal(HostLoomDiagnosticDescriptors.ActorBlockingCallDiagnosticId, diagnostic.Id);
        Assert.Equal(DiagnosticSeverity.Warning, diagnostic.Severity);
        Assert.Contains(
            $"'{member}'",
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
    public async Task HostLoom_operations_keep_only_their_original_warning()
    {
        var diagnostics = await AnalyzeBodyAsync(
            """
            var ask = owner.Ref.AskAsync(1, TimeSpan.FromSeconds(1), stopping);
            _ = ask.Result;
            var done = owner.Completion;
            done.Wait(100);
            owner.StopAsync(stopping).ConfigureAwait(false).GetAwaiter().GetResult();
            """
        );
        Assert.Equal(3, diagnostics.Length);
        Assert.All(diagnostics, d => Assert.Equal("HLM0002", d.Id));
    }

    [Fact]
    public async Task Skips_zero_duration_polls_and_known_completed_work()
    {
        var diagnostics = await AnalyzeBodyAsync(
            """
            const int poll = 0;
            pending.Wait(poll, stopping);
            pending.Wait(TimeSpan.Zero);
            pending.Wait(TimeSpan.FromMilliseconds(0));
            pending.Wait(new TimeSpan(0));
            pending.Wait(default(TimeSpan));
            owner.Completion.Wait(0);
            owner.Completion.Wait(TimeSpan.Zero);
            Thread.Sleep(0);
            Thread.Sleep(TimeSpan.Zero);
            Task.CompletedTask.Wait();
            Task.Delay(0).Wait();
            var ready = Task.FromResult(1);
            _ = ready.Result;
            _ = ready.GetAwaiter().GetResult();
            _ = new ValueTask<int>(42).Result;
            _ = default(ValueTask<int>).Result;
            _ = ValueTask.FromResult(2).AsTask().Result;
            ValueTask.CompletedTask.GetAwaiter().GetResult();
            _ = nameof(pending.Result);
            if (pending.IsCompletedSuccessfully) { _ = pending.Result; }
            _ = value.IsCompleted ? value.Result : 0;
            await Task.Delay(1, stopping);
            _ = await pending;
            """
        );
        Assert.Empty(diagnostics);
    }

    [Fact]
    public async Task Recognizes_successful_polls_and_immediately_awaited_tasks()
    {
        var diagnostics = await AnalyzeBodyAsync(
            """
            if (pending.Wait(0)) _ = pending.Result;
            if (pending.IsCompleted) _ = pending.GetAwaiter().GetResult();
            await pending.ConfigureAwait(false);
            _ = pending.Result;
            var other = Task.Run(() => 2);
            await Task.WhenAll(other, pending);
            _ = other.Result + pending.Result;
            """
        );
        Assert.Empty(diagnostics);
    }

    [Fact]
    public async Task A_different_or_reassigned_task_is_still_checked()
    {
        var diagnostics = await AnalyzeBodyAsync(
            """
            var task = Task.FromResult(1);
            if (task.IsCompleted) _ = pending.Result;
            if (task.IsCompletedSuccessfully)
            {
                task = pending;
                _ = task.Result;
            }
            await Task.WhenAll(Task.CompletedTask, Task.Delay(1));
            _ = pending.Result;
            if (!pending.IsCompleted) _ = pending.Result;
            """
        );
        Assert.Equal(4, diagnostics.Length);
        Assert.All(diagnostics, d => Assert.Equal("HLM0021", d.Id));
    }

    [Fact]
    public async Task Ignores_unrelated_members_nested_functions_and_non_handlers()
    {
        var diagnostics = await AnalyzeBodyAsync(
            """
            var other = new Other();
            other.Wait();
            _ = other.Result;
            Other.Sleep(1);
            void Later() => pending.Wait();
            Action run = () => Thread.Sleep(1);
            """
        );
        Assert.Empty(diagnostics);
    }

    [Fact]
    public async Task Checks_explicit_implementations_but_skips_lookalike_methods()
    {
        var diagnostics = await AnalyzerTestHarness.AnalyzeAsync(
            """
            #pragma warning disable HLMEXP001
            using HostLoom.Actors;
            using System.Threading;
            using System.Threading.Tasks;
            sealed class Catalog : IActor<int, int>
            {
                ValueTask<int> IActor<int, int>.ReceiveAsync(int message, CancellationToken stopping)
                {
                    Thread.Sleep(1);
                    return ValueTask.FromResult(message);
                }
                public void ReceiveAsync(string text, CancellationToken stopping) => Thread.Sleep(2);
            }
            """,
            new SyncOverAsyncAnalyzer()
        );
        Assert.Equal("HLM0021", Assert.Single(diagnostics).Id);
    }

    private static Task<Diagnostic[]> AnalyzeBodyAsync(string body) =>
        AnalyzerTestHarness.AnalyzeAsync(
            $$"""
            #pragma warning disable HLMEXP001
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            using static System.Threading.Thread;
            using HostLoom.Actors;
            sealed class Catalog(ActorHandle<int, int> owner) : IActor<Task<int>, int>
            {
                public async ValueTask<int> ReceiveAsync(Task<int> pending, CancellationToken stopping)
                {
                    var value = new ValueTask<int>(pending);
                    {{body}}
                    return await pending;
                }
            }
            sealed class Other
            {
                public int Result => 1;
                public void Wait() { }
                public static void Sleep(int delay) { }
                public ValueTask<int> ReceiveAsync(Task<int> task, CancellationToken stopping)
                {
                    Thread.Sleep(1);
                    task.Wait();
                    return ValueTask.FromResult(task.Result);
                }
            }
            """,
            new SyncOverAsyncAnalyzer()
        );
}
