using System.Globalization;
using HostLoom.Analyzers.Infrastructure;
using HostLoom.Analyzers.Usage;
using Microsoft.CodeAnalysis;
using Xunit;

namespace HostLoom.Analyzers.Tests;

public sealed class ActorAsyncVoidAnalyzerTests
{
    [Theory]
    [InlineData("Update();", "Update()")]
    [InlineData("async void Apply() => await Task.Yield(); Apply();", "Apply()")]
    [InlineData(
        "Action run = async () => await Task.Yield(); run();",
        "async () => await Task.Yield()"
    )]
    [InlineData(
        "Run(async delegate { await Task.Yield(); });",
        "async delegate { await Task.Yield(); }"
    )]
    [InlineData("Run(Update);", "Update")]
    [InlineData("new Action(Update)();", "Update")]
    [InlineData(
        "Array.ForEach(new[] { message }, async item => await Task.Yield());",
        "async item => await Task.Yield()"
    )]
    public async Task Reports_the_call_or_void_callback_once(string body, string expected)
    {
        var diagnostics = await AnalyzeAsync(
            $$"""
            sealed class Catalog : IActor<int, int>
            {
                static async void Update() => await Task.Yield();
                static void Run(Action operation) => operation();

                public ValueTask<int> ReceiveAsync(int message, CancellationToken stopping)
                {
                    {{body}}
                    return ValueTask.FromResult(message);
                }
            }
            """
        );

        var diagnostic = Assert.Single(diagnostics);
        Assert.Equal(HostLoomDiagnosticDescriptors.ActorAsyncVoidDiagnosticId, diagnostic.Id);
        Assert.Equal(DiagnosticSeverity.Warning, diagnostic.Severity);
        Assert.Contains(
            "async void",
            diagnostic.GetMessage(CultureInfo.InvariantCulture),
            StringComparison.Ordinal
        );
        var location = diagnostic.Location;
        var source = await location.SourceTree!.GetTextAsync(TestContext.Current.CancellationToken);
        Assert.Equal(expected, source.ToString(location.SourceSpan));
    }

    [Fact]
    public async Task Recognizes_explicit_implementations_and_overrides()
    {
        var diagnostics = await AnalyzeAsync(
            """
            abstract class Base<T> : IActor<T, int>
            {
                public abstract ValueTask<int> ReceiveAsync(T message, CancellationToken stopping);
                protected async void Update() => await Task.Yield();
            }
            sealed class Catalog : Base<int>, IActor<string, int>
            {
                public override ValueTask<int> ReceiveAsync(int message, CancellationToken stopping)
                {
                    Update();
                    return ValueTask.FromResult(message);
                }

                async ValueTask<int> IActor<string, int>.ReceiveAsync(string message, CancellationToken stopping)
                {
                    Update();
                    await Task.Yield();
                    return message.Length;
                }
            }
            """
        );
        Assert.Equal(2, diagnostics.Length);
        Assert.All(diagnostics, d => Assert.Equal("HLM0019", d.Id));
    }

    [Fact]
    public async Task Accepts_awaited_work_synchronous_actions_and_unrelated_events()
    {
        var diagnostics = await AnalyzeAsync(
            """
            sealed class Catalog : IActor<int, int>
            {
                event Action Changed;
                static async void OnChanged() => await Task.Yield();
                static async Task UpdateAsync() => await Task.Yield();

                public async ValueTask<int> ReceiveAsync(int message, CancellationToken stopping)
                {
                    await UpdateAsync();
                    Func<Task> load = async () => await Task.Yield();
                    Func<ValueTask> apply = async () => await Task.Yield();
                    await load();
                    await apply();
                    Action count = () => message++;
                    count();
                    Changed += OnChanged;
                    Changed -= OnChanged;
                    Changed += async () => await Task.Yield();
                    Changed += () => OnChanged();
                    Changed += new Action(OnChanged);
                    async void Unused() => await Task.Yield();
                    void UnusedWrapper() => OnChanged();
                    return message;
                }

                public void ReceiveAsync(string message, CancellationToken stopping) => OnChanged();
                public void Start() => OnChanged();
            }

            sealed class Other
            {
                public ValueTask<int> ReceiveAsync(int message, CancellationToken stopping)
                {
                    Action run = async () => await Task.Yield();
                    run();
                    return ValueTask.FromResult(message);
                }
            }
            """
        );
        Assert.Empty(diagnostics);
    }

    [Fact]
    public async Task Reports_the_outer_callback_once_when_it_invokes_an_async_void_helper()
    {
        var diagnostics = await AnalyzeAsync(
            """
            sealed class Catalog : IActor<int, int>
            {
                static async void Update() => await Task.Yield();
                public ValueTask<int> ReceiveAsync(int message, CancellationToken stopping)
                {
                    Action run = async () => { await Task.Yield(); Update(); };
                    run();
                    return ValueTask.FromResult(message);
                }
            }
            """
        );
        var diagnostic = Assert.Single(diagnostics);
        Assert.Equal("HLM0019", diagnostic.Id);
        var location = diagnostic.Location;
        var source = await location.SourceTree!.GetTextAsync(TestContext.Current.CancellationToken);
        Assert.StartsWith(
            "async ()",
            source.ToString(location.SourceSpan),
            StringComparison.Ordinal
        );
    }

    [Fact]
    public async Task Ignores_a_consumer_defined_contract_with_the_same_qualified_name()
    {
        var diagnostics = await AnalyzeAsync(
            """
            namespace HostLoom.Actors;
            interface IActor<T, R>
            {
                ValueTask<R> ReceiveAsync(T message, CancellationToken stopping);
            }
            sealed class Other : IActor<int, int>
            {
                public ValueTask<int> ReceiveAsync(int message, CancellationToken stopping)
                {
                    async void Apply() => await Task.Yield();
                    Apply();
                    return ValueTask.FromResult(message);
                }
            }
            """
        );
        Assert.Empty(diagnostics);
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
            new ActorAsyncVoidAnalyzer()
        );
}
