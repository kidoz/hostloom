using Confluent.Kafka;
using HostLoom.Transport.InMemory;
using HostLoom.Transport.Kafka;
using HostLoom.Transport.RabbitMq;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Xunit;

namespace HostLoom.Tests;

public sealed class ProductionSecurityTests
{
    private static IOptions<HostLoomOptions> Production =>
        Options.Create(new HostLoomOptions { RequireProductionSecurity = true });

    [Fact]
    public async Task Production_rejects_internal_fault_details_at_startup()
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddHostLoom(o => o.RequireProductionSecurity = true).UseInMemory();
        builder.Services.AddHostLoom(o => o.IncludeFaultDetails = true);
        using var host = builder.Build();
        await Assert.ThrowsAsync<OptionsValidationException>(() =>
            host.StartAsync(TestContext.Current.CancellationToken)
        );
    }

    [Theory]
    [InlineData("amqp://catalog:private-value@localhost", false)]
    [InlineData("amqps://%67uest:private-value@localhost", false)]
    [InlineData("amqps://catalog@localhost", false)]
    [InlineData("amqps://localhost", false)]
    [InlineData("amqps://catalog:private-value@localhost", true)]
    public void Rabbit_requires_tls_credentials_and_restricted_replies(string address, bool named)
    {
        var options = Options.Create(
            new RabbitMqOptions { Uri = new Uri(address), AllowNamedReplyQueues = named }
        );
        var error = Assert.Throws<ArgumentException>(() =>
            new RabbitMqRequestBroker(options, messagingOptions: Production)
        );
        Assert.DoesNotContain("private-value", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Rabbit_accepts_tls_with_explicit_credentials()
    {
        var options = Options.Create(
            new RabbitMqOptions { Uri = new Uri("amqps://catalog:private-value@localhost") }
        );
        await using var broker = new RabbitMqRequestBroker(options, messagingOptions: Production);
        var ssl = broker.CreateConnectionFactory().Ssl;
        Assert.True(ssl.Enabled);
        Assert.Equal("localhost", ssl.ServerName);
        Assert.Equal(System.Net.Security.SslPolicyErrors.None, ssl.AcceptablePolicyErrors);
    }

    [Theory]
    [InlineData("plain")]
    [InlineData("password")]
    [InlineData("certificate")]
    [InlineData("hostname")]
    [InlineData("routing")]
    public void Kafka_checks_the_effective_client_configuration(string setting)
    {
        var options = Sasl();
        options.AllowAnyReplyTopic = setting == "routing";
        options.ConfigureClient = config =>
        {
            switch (setting)
            {
                case "plain":
                    config.SecurityProtocol = SecurityProtocol.SaslPlaintext;
                    break;
                case "password":
                    config.SaslPassword = "";
                    break;
                case "certificate":
                    config.EnableSslCertificateVerification = false;
                    break;
                case "hostname":
                    config.SslEndpointIdentificationAlgorithm =
                        SslEndpointIdentificationAlgorithm.None;
                    break;
            }
        };
        var error = Assert.Throws<ArgumentException>(() =>
            new KafkaRequestBroker(Options.Create(options), messagingOptions: Production)
        );
        Assert.DoesNotContain("private-value", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Kafka_checks_each_consumer_after_overrides()
    {
        var options = Sasl().ForProduction();
        options.ConfigureClient = config =>
        {
            if (config is ConsumerConfig)
                config.SecurityProtocol = SecurityProtocol.Plaintext;
        };
        var producer = KafkaRequestBroker.CreateProducerConfig(options);
        Assert.Equal(SecurityProtocol.SaslSsl, producer.SecurityProtocol);
        Assert.True(producer.EnableSslCertificateVerification);
        Assert.Equal(
            SslEndpointIdentificationAlgorithm.Https,
            producer.SslEndpointIdentificationAlgorithm
        );
        Assert.Throws<ArgumentException>(() =>
            KafkaRequestBroker.CreateConsumerConfig(
                options,
                "catalog",
                "items",
                false,
                AutoOffsetReset.Latest
            )
        );
    }

    [Fact]
    public void Kafka_tls_requires_client_authentication()
    {
        var options = new KafkaOptions { SecurityProtocol = SecurityProtocol.Ssl }.ForProduction();
        Assert.Throws<ArgumentException>(() => KafkaRequestBroker.CreateProducerConfig(options));
        options.ConfigureClient = config =>
        {
            config.SslCertificateLocation = "client.pem";
            config.SslKeyLocation = "key.pem";
        };
        Assert.Equal(
            SecurityProtocol.Ssl,
            KafkaRequestBroker.CreateProducerConfig(options).SecurityProtocol
        );
    }

    private static KafkaOptions Sasl() =>
        new()
        {
            SecurityProtocol = SecurityProtocol.SaslSsl,
            SaslMechanism = SaslMechanism.ScramSha512,
            SaslUsername = "catalog",
            SaslPassword = "private-value",
        };
}
