using System.Globalization;
using HostLoom.Analyzers.Infrastructure;
using HostLoom.Analyzers.Usage;
using Microsoft.CodeAnalysis;
using Xunit;

namespace HostLoom.Analyzers.Tests;

public sealed class ActorBlockingAnalyzerTests
{
    [Theory]
    [InlineData("", "_ = sender.AskAsync(1, budget).Result", "AskAsync")]
    [InlineData("", "_ = sender.AskAsync(1, budget).AsTask().WaitAsync(budget).Result", "AskAsync")]
    [InlineData("var reply = owner.Ref.AskAsync(1, budget);", "reply.AsTask().Wait()", "AskAsync")]
    [InlineData("", "owner.StopAsync().GetAwaiter().GetResult()", "StopAsync")]
    [InlineData("var stop = system.StopAsync();", "stop.Wait()", "StopAsync")]
    [InlineData("", "owner.Completion.Wait()", "Completion")]
    [InlineData(
        "var done = owner.Completion;",
        "done.ConfigureAwait(false).GetAwaiter().GetResult()",
        "Completion"
    )]
    [InlineData("var waiter = owner.Completion.GetAwaiter();", "waiter.GetResult()", "Completion")]
    [InlineData("var done = owner.Completion.WaitAsync(budget);", "done.Wait()", "Completion")]
    [InlineData("", "owner.StopAsync().WaitAsync(budget).GetAwaiter().GetResult()", "StopAsync")]
    public async Task Reports_the_blocking_expression(string setup, string statement, string origin)
    {
        var diagnostics = await AnalyzerTestHarness.AnalyzeAsync(
            $$"""
            #pragma warning disable HLMEXP001
            using System;
            using HostLoom.Actors;
            internal static class Consumer
            {
                public static void Run(IActorRef<int, int> sender, ActorHandle<int, int> owner, ActorSystem system, TimeSpan budget)
                {
                    {{setup}}
                    {{statement}};
                }
            }
            """,
            new SyncOverAsyncAnalyzer()
        );

        var diagnostic = Assert.Single(diagnostics);
        Assert.Equal(HostLoomDiagnosticDescriptors.SyncOverAsyncDiagnosticId, diagnostic.Id);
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
    public async Task Accepts_awaits_and_ignores_tasks_without_a_unique_origin()
    {
        var diagnostics = await AnalyzerTestHarness.AnalyzeAsync(
            """
            #pragma warning disable HLMEXP001
            using System;
            using System.Threading.Tasks;
            using HostLoom.Actors;
            internal static class Consumer
            {
                static void Replace(ref Task task) => task = Task.CompletedTask;
                static Task WaitAsync(this Task task, string label) => Task.CompletedTask;

                public static async Task Run(ActorHandle<int, int> owner, ActorSystem system, TimeSpan budget)
                {
                    _ = await owner.Ref.AskAsync(1, budget);
                    await owner.StopAsync();
                    await owner.Completion.WaitAsync(budget).ConfigureAwait(false);
                    await system.StopAsync();
                    var reassigned = owner.Completion;
                    reassigned = Task.CompletedTask;
                    reassigned.Wait();
                    var changed = owner.Completion;
                    Replace(ref changed);
                    changed.GetAwaiter().GetResult();
                    _ = owner.Completion.IsCompleted;
                    owner.Completion.WaitAsync("catalog").Wait();
                    Task.CompletedTask.WaitAsync(budget).Wait();
                }
            }
            """,
            new SyncOverAsyncAnalyzer()
        );
        Assert.Empty(diagnostics);
    }

    [Fact]
    public async Task Ignores_a_consumer_type_with_the_same_qualified_name()
    {
        var diagnostics = await AnalyzerTestHarness.AnalyzeAsync(
            """
            using System.Threading.Tasks;
            namespace HostLoom.Actors;
            internal sealed class ActorHandle<TMessage, TReply>
            {
                public Task Completion => Task.CompletedTask;
                public Task StopAsync() => Task.CompletedTask;
                public void Run(ActorHandle<int, int> other)
                {
                    other.Completion.Wait();
                    other.StopAsync().GetAwaiter().GetResult();
                }
            }
            """,
            new SyncOverAsyncAnalyzer()
        );
        Assert.Empty(diagnostics);
    }
}
