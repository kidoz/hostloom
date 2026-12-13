using System.Text.Json;
using System.Text.Json.Nodes;
using HostLoom.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace HostLoom.Tests;

public sealed class MessageNameTests
{
    public sealed record Item(string Id);

    public sealed record Changed<T>(T Value) : IEvent;

    public sealed class Handler(List<Item> seen) : IEventHandler<Changed<Item>>
    {
        public ValueTask HandleAsync(Changed<Item> message, CancellationToken cancellationToken)
        {
            seen.Add(message.Value);
            return ValueTask.CompletedTask;
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public async Task Generic_events_support_rolling_upgrades_and_aliases(bool legacy, bool custom)
    {
        var token = TestContext.Current.CancellationToken;
        var builder = Host.CreateApplicationBuilder();
        var seen = new List<Item>();
        builder.Services.AddSingleton(seen);
        var loom = builder
            .Services.AddHostLoom(o => o.UseLegacyGenericMessageNames = legacy)
            .UseInMemory()
            .AddSubscriber<Changed<Item>, Handler>("catalog", "items");
        if (custom)
            loom.AddMessageName<Changed<Item>>("item.changed", "item.previous");
        using var host = builder.Build();
        await host.StartAsync(token);
        var broker = (IEventBroker)host.Services.GetRequiredService<IRequestBroker>();
        JsonObject? captured = null;
        await using var tap = await broker.SubscribeAsync(
            "catalog",
            "tap",
            (frame, _) =>
            {
                captured = JsonNode.Parse(frame.Span)!.AsObject();
                return ValueTask.CompletedTask;
            },
            token
        );
        var item = new Item("books");
        await host
            .Services.GetRequiredService<IPublishEndpoint>()
            .PublishAsync("catalog", new Changed<Item>(item), token);
        Assert.Equal(item, Assert.Single(seen));
        var assembly = typeof(Item).Assembly.GetName();
        var original = $"{assembly.Name}:{typeof(Changed<Item>).FullName}";
        var version = $", Version={assembly.Version}";
        var stable = original.Replace(version, string.Empty, StringComparison.Ordinal);
        Assert.NotEqual(original, stable);
        Assert.Equal(
            custom ? "item.changed"
                : legacy ? original
                : stable,
            captured!["messageType"]!.GetValue<string>()
        );

        async Task DeliverAsync(string name)
        {
            var frame = captured.DeepClone();
            frame["messageId"] = Guid.NewGuid();
            frame["messageType"] = name;
            await broker.PublishAsync("catalog", JsonSerializer.SerializeToUtf8Bytes(frame), token);
        }
        await DeliverAsync(
            original.Replace(version, ", Version=9.8.7.6", StringComparison.Ordinal)
        );
        await DeliverAsync(stable);
        await DeliverAsync(stable.Replace("+Item,", "+Other,", StringComparison.Ordinal));
        Assert.Equal(3, seen.Count);
        if (custom)
        {
            await DeliverAsync("item.previous");
            Assert.Equal(4, seen.Count);
        }
    }

    [Fact]
    public void Ambiguous_wire_names_are_rejected_during_registration()
    {
        var loom = new ServiceCollection().AddHostLoom().AddMessageName<Item>("item", "item.old");
        Assert.Throws<InvalidOperationException>(() =>
            loom.AddMessageName<Changed<Item>>("changed", "item.old")
        );
        Assert.Throws<InvalidOperationException>(() => loom.AddMessageName<Item>("another"));
        Assert.Throws<ArgumentException>(() =>
            loom.AddMessageName<Changed<Item>>("assembly:contract")
        );
    }
}
