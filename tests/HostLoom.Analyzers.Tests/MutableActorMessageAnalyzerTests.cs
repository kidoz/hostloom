using System.Globalization;
using HostLoom.Analyzers.Infrastructure;
using HostLoom.Analyzers.Usage;
using Microsoft.CodeAnalysis;
using Xunit;

namespace HostLoom.Analyzers.Tests;

public sealed class MutableActorMessageAnalyzerTests
{
    [Theory]
    [InlineData("sealed class Update { public int Count { get; set; } }", "Update.Count")]
    [InlineData("sealed class Update { public int Count; }", "Update.Count")]
    [InlineData(
        "class Command { public int Count { get; set; } } sealed class Update : Command;",
        "Command.Count"
    )]
    [InlineData("sealed record Update(string[] Items);", "Update.Items")]
    [InlineData("readonly record struct Update(List<string> Items);", "Update.Items")]
    [InlineData(
        "sealed class Update { public readonly Dictionary<int, string> Items = new(); }",
        "Update.Items"
    )]
    [InlineData(
        "sealed class Update { public HashSet<int> Items { get; } = new(); }",
        "Update.Items"
    )]
    public async Task Reports_the_message_argument_and_member(string declaration, string member)
    {
        var diagnostics = await AnalyzeAsync(
            $$"""
            {{declaration}}
            static class Consumer
            {
                static void Run(IActorRef<Update, int> actor, Update update)
                {
                    _ = actor.AskAsync(timeout: TimeSpan.FromSeconds(1), message: update);
                }
            }
            """
        );

        var diagnostic = Assert.Single(diagnostics);
        Assert.Equal(HostLoomDiagnosticDescriptors.MutableActorMessageDiagnosticId, diagnostic.Id);
        Assert.Equal(DiagnosticSeverity.Warning, diagnostic.Severity);
        var message = diagnostic.GetMessage(CultureInfo.InvariantCulture);
        Assert.Contains("'AskAsync'", message, StringComparison.Ordinal);
        Assert.Contains($"'{member}'", message, StringComparison.Ordinal);
        var location = diagnostic.Location;
        var source = await location.SourceTree!.GetTextAsync(TestContext.Current.CancellationToken);
        Assert.Equal("update", source.ToString(location.SourceSpan));
    }

    [Fact]
    public async Task Reports_one_warning_for_a_derived_command_before_its_implicit_upcast()
    {
        var diagnostics = await AnalyzeAsync(
            """
            abstract record CatalogCommand;
            sealed record Update : CatalogCommand
            {
                public int Version;
                public int Count { get; set; }
            }
            static class Consumer
            {
                static void Run(IActorRef<CatalogCommand, int> actor) => actor.TryTell(new Update());
            }
            """
        );

        var diagnostic = Assert.Single(diagnostics);
        var message = diagnostic.GetMessage(CultureInfo.InvariantCulture);
        Assert.Contains("'TryTell'", message, StringComparison.Ordinal);
        Assert.Contains("'Update.Count', 'Update.Version'", message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("byte[]")]
    [InlineData("List<string>")]
    public async Task Reports_collection_messages_even_when_sent_as_object(string type)
    {
        var diagnostics = await AnalyzeAsync(
            $$"""
            static class Consumer
            {
                static void Run(IActorRef<object, int> actor, {{type}} items) => actor.TryTell(items);
            }
            """
        );
        var diagnostic = Assert.Single(diagnostics);
        Assert.Contains(
            $"'{type}'",
            diagnostic.GetMessage(CultureInfo.InvariantCulture),
            StringComparison.Ordinal
        );
    }

    [Fact]
    public async Task Accepts_catalog_commands_and_ignores_unproven_aliases()
    {
        var diagnostics = await AnalyzeAsync(
            """
            abstract record CatalogCommand;
            sealed record ObserveItems(int Count) : CatalogCommand;
            readonly record struct CatalogRequest(int? MinimumVersion);
            sealed record Snapshot(ImmutableArray<string> Items)
            {
                public static int Total { get; set; }
                public int Version { get; private set; }
                public int Region { get; init; }
                public readonly int Count;
                public string[] Copy => Items.ToArray();
                public byte[] Buffer { get => [.. field]; init; } = [];
                public IReadOnlyList<string> View => Items;
            }
            struct Counter { public int Count; }
            sealed class Draft
            {
                public int Count;
                public static implicit operator ObserveItems(Draft draft) => new(draft.Count);
            }
            static class Consumer
            {
                static void Run(IActorRef<CatalogCommand, int> commands, IActorRef<CatalogRequest, int> requests,
                    IActorRef<Snapshot, int> snapshots, IActorRef<Counter, int> counters,
                    IActorRef<ObserveItems, Draft> observations, Draft draft)
                {
                    commands.TryTell(new ObserveItems(3));
                    _ = requests.AskAsync(new(1), TimeSpan.FromSeconds(1));
                    snapshots.TryTell(new Snapshot(["item"]));
                    counters.TryTell(new Counter { Count = 1 });
                    observations.TryTell(draft);
                }
            }
            """
        );

        Assert.Empty(diagnostics);
    }

    [Fact]
    public async Task Ignores_unrelated_send_methods_and_collection_names()
    {
        var diagnostics = await AnalyzeAsync(
            """
            sealed record List<T>(T Value);
            sealed class Client
            {
                public void TryTell(byte[] message) { }
                public void AskAsync(byte[] message) { }

                public void Run(IActorRef<List<int>, byte[]> actor, byte[] data)
                {
                    TryTell(data);
                    AskAsync(data);
                    actor.TryTell(new List<int>(1));
                }
            }
            """
        );
        Assert.Empty(diagnostics);
    }

    [Fact]
    public async Task Ignores_a_consumer_contract_with_the_same_qualified_name()
    {
        var diagnostics = await AnalyzeAsync(
            """
            namespace HostLoom.Actors;
            interface IActorRef<TMessage, TReply>
            {
                void TryTell(TMessage message);
            }
            static class Consumer
            {
                static void Run(IActorRef<byte[], int> other) => other.TryTell(new byte[1]);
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
            using System.Collections.Generic;
            using System.Collections.Immutable;
            using System.Linq;
            using HostLoom.Actors;

            """ + source,
            new MutableActorMessageAnalyzer()
        );
}
