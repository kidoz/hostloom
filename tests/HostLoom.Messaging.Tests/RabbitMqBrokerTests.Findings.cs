using HostLoom.Transport.RabbitMq;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using Xunit;

namespace HostLoom.Tests;

public sealed partial class RabbitMqBrokerTests
{
    [Fact(Timeout = 30_000)]
    public async Task A_long_pause_restores_consumption_only_after_the_deadline()
    {
        var clock = new TestClock();
        var rabbit = new FakeRabbit();
        var logger = new RecordingLogger<RabbitMqRequestBroker>();
        await using var broker = CreateLogged(rabbit, logger, clock, UniqueClient());
        var resume = clock.GetUtcNow().AddDays(60);
        await using var subscription = await StartConsumerAsync(
            broker,
            false,
            (_, _) => throw new ReceiveSuspendedException("catalog", null, resume)
        );
        var original = rabbit.Channels[0];
        await original
            .DeliverAsync("c1", "amq.gen-reply", [1])
            .WaitAsync(Bound, TestContext.Current.CancellationToken);
        await TestWait.WaitUntilAsync(() => clock.PendingTimers == 1);
        clock.Advance(TimeSpan.FromDays(50));
        await TestWait.WaitUntilAsync(() => clock.PendingTimersDueAt(resume) == 1);
        Assert.Single(rabbit.Channels);
        clock.Advance(TimeSpan.FromDays(10));
        await TestWait.WaitUntilAsync(() => logger.Has(new EventId(1412)));
        Assert.Equal(2, rabbit.Channels.Count);
    }

    [Theory(Timeout = 30_000)]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_pause_resume_retries_transient_failure_and_retires_the_previous_channel(
        bool eventSubscription
    )
    {
        var token = TestContext.Current.CancellationToken;
        var clock = new TestClock();
        var rabbit = new FakeRabbit();
        var logger = new RecordingLogger<RabbitMqRequestBroker>();
        await using var broker = CreateLogged(rabbit, logger, clock, UniqueClient());
        await using var subscription = await StartConsumerAsync(
            broker,
            eventSubscription,
            (_, _) =>
                throw new ReceiveSuspendedException(
                    "catalog",
                    null,
                    clock.GetUtcNow().AddSeconds(1)
                )
        );
        var original = rabbit.Channels[0];
        await original.DeliverAsync("c1", "amq.gen-reply", [1]).WaitAsync(Bound, token);
        await TestWait.WaitUntilAsync(() => clock.PendingTimers == 1);
        rabbit.Drop(ShutdownInitiator.Peer);
        clock.Advance(TimeSpan.FromSeconds(1));
        await TestWait.WaitUntilAsync(() =>
            logger.Has(new EventId(1413)) && clock.PendingTimers == 1
        );
        rabbit.Reopen();
        clock.Advance(RabbitMqRequestBroker.RestoreBackoff);
        await TestWait.WaitUntilAsync(() => logger.Has(new EventId(1412)));
        await TestWait.WaitUntilAsync(() => !original.Channel.IsOpen);
        Assert.Equal(2, rabbit.Channels.Count);
    }
}
