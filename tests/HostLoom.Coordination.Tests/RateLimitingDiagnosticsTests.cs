using System.Diagnostics.Metrics;
using System.Net;
using HostLoom.RateLimiting;
using HostLoom.RateLimiting.HttpClient;
using Xunit;

namespace HostLoom.Tests;

[Collection(nameof(RateLimitingDiagnosticsTests))]
[CollectionDefinition(nameof(RateLimitingDiagnosticsTests), DisableParallelization = true)]
public sealed class RateLimitingDiagnosticsTests
{
    [Theory]
    [InlineData(RateLimitUnavailableBehavior.Deny, "unavailable")]
    [InlineData(RateLimitUnavailableBehavior.Allow, "degraded")]
    public async Task Capacity_ReportsOnlyBoundedTags(
        RateLimitUnavailableBehavior behavior,
        string outcome
    )
    {
        var clock = new Conformance.ManualTimeProvider();
        using var limiter = new DistributedRateLimiter(
            new RateLimitingOptions { Namespace = "orders", OnUnavailable = behavior },
            "catalog",
            new InMemoryRateLimitStore(1, clock),
            clock
        );
        var cancellation = TestContext.Current.CancellationToken;
        using var first = await limiter.AcquirePartitionAsync("north", 1, cancellation);
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, current) =>
        {
            if (instrument.Meter.Name == RateLimitingDiagnostics.MeterName)
                current.EnableMeasurementEvents(instrument);
        };
        var measurements = new Dictionary<string, KeyValuePair<string, object?>[]>(
            StringComparer.Ordinal
        );
        listener.SetMeasurementEventCallback<long>(
            (instrument, value, tags, _) =>
            {
                Assert.Equal(1, value);
                measurements.Add(instrument.Name, tags.ToArray());
            }
        );
        listener.SetMeasurementEventCallback<double>(
            (instrument, _, tags, _) => measurements.Add(instrument.Name, tags.ToArray())
        );
        listener.Start();
        using var full = await limiter.AcquirePartitionAsync("south", 1, cancellation);
        Assert.Equal(3, measurements.Count);
        foreach (
            var name in new[]
            {
                "hostloom.ratelimit.acquisitions",
                "hostloom.ratelimit.acquire.duration",
                "hostloom.ratelimit.store.errors",
            }
        )
        {
            var tags = measurements[name].ToDictionary(StringComparer.Ordinal);
            Assert.Equal(2, tags.Count);
            Assert.Equal("orders", tags[RateLimitingDiagnostics.NamespaceTag]);
            if (name == "hostloom.ratelimit.store.errors")
                Assert.Equal("capacity", tags[RateLimitingDiagnostics.FailureKindTag]);
            else
                Assert.Equal(outcome, tags[RateLimitingDiagnostics.OutcomeTag]);
        }
    }

    [Fact]
    public async Task KernelAndHttpMeters_EmitAcquisitionMeasurements()
    {
        var instruments = new List<string>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, meterListener) =>
        {
            if (
                instrument.Meter.Name
                is RateLimitingDiagnostics.MeterName
                    or HttpRateLimitingDiagnostics.MeterName
            )
            {
                meterListener.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>(
            (instrument, _, _, _) =>
            {
                lock (instruments)
                {
                    instruments.Add(instrument.Name);
                }
            }
        );
        listener.SetMeasurementEventCallback<double>(
            (instrument, _, _, _) =>
            {
                lock (instruments)
                {
                    instruments.Add(instrument.Name);
                }
            }
        );
        listener.Start();
        using var limiter = new DistributedRateLimiter(
            new RateLimitingOptions
            {
                Namespace = "catalog",
                TokenBucket = new TokenBucketRateLimitPolicy { TokenLimit = 2 },
            },
            "catalog",
            new InMemoryRateLimitStore()
        );

        using var lease = await limiter.AcquireAsync(
            cancellationToken: TestContext.Current.CancellationToken
        );
        using var downstream = new OkHandler();
        using var handler = new RateLimitedHttpMessageHandler(limiter)
        {
            InnerHandler = downstream,
        };
        using var client = new HttpClient(handler);
        using var response = await client.GetAsync(
            new Uri("https://catalog.example"),
            TestContext.Current.CancellationToken
        );

        Assert.Contains("hostloom.ratelimit.acquisitions", instruments);
        Assert.Contains("hostloom.ratelimit.acquire.duration", instruments);
        Assert.Contains("hostloom.ratelimit.http.requests", instruments);
        Assert.Contains("hostloom.ratelimit.http.wait.duration", instruments);
    }

    private sealed class OkHandler : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(
            HttpRequestMessage request,
            CancellationToken cancellationToken
        ) => Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK));
    }
}
