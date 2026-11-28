using System.Security.Cryptography.X509Certificates;
using HostLoom.Redis;
using Microsoft.AspNetCore.DataProtection;
using Microsoft.AspNetCore.DataProtection.KeyManagement;
using Microsoft.AspNetCore.DataProtection.StackExchangeRedis;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;

namespace HostLoom.AspNetCore.DataProtection;

/// <summary>Configures ASP.NET Core Data Protection to share a key ring through Redis with optional certificate encryption.</summary>
public static class DataProtectionServiceCollectionExtensions
{
    /// <summary>Uses Microsoft's Redis key repository on a HostLoom connection profile and optionally encrypts newly generated keys with a certificate.</summary>
    /// <param name="services">The application's services.</param>
    /// <param name="applicationName">Stable Data Protection application discriminator shared by compatible replicas.</param>
    /// <param name="redisKey">Exact Redis list key for the ring in the profile's configured database.</param>
    /// <param name="keyEncryptionCertificate">Optional application-owned RSA certificate for encrypting new key-ring entries. When omitted, the application's Data Protection key-encryption configuration applies.</param>
    /// <param name="redisProfile">Existing or new named connection profile, or null for the default connection.</param>
    /// <param name="configureRedis">Connection settings when configuring this profile here. Omit when attaching to a configured profile.</param>
    public static IDataProtectionBuilder AddHostLoomDataProtection(
        this IServiceCollection services,
        string applicationName,
        string redisKey,
        X509Certificate2? keyEncryptionCertificate = null,
        string? redisProfile = null,
        Action<RedisOptions>? configureRedis = null
    ) =>
        AddHostLoomDataProtection(
            services,
            applicationName,
            redisKey,
            false,
            keyEncryptionCertificate,
            redisProfile,
            configureRedis
        );

    /// <summary>Uses a Redis key ring with an explicit opt-in for unencrypted keys outside Development.</summary>
    public static IDataProtectionBuilder AddHostLoomDataProtection(
        this IServiceCollection services,
        string applicationName,
        string redisKey,
        bool allowUnencryptedKeyRing,
        X509Certificate2? keyEncryptionCertificate = null,
        string? redisProfile = null,
        Action<RedisOptions>? configureRedis = null
    )
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(applicationName);
        ArgumentException.ThrowIfNullOrWhiteSpace(redisKey);

        services.AddHostLoomRedisConnection(redisProfile, configureRedis);
        services.AddSingleton(provider => new RedisKeyRingDatabase(
            redisProfile is null
                ? provider.GetRequiredService<RedisConnection>()
                : provider.GetRequiredKeyedService<RedisConnection>(redisProfile)
        ));
        services.AddHostedService(provider => provider.GetRequiredService<RedisKeyRingDatabase>());
        var builder = services.AddDataProtection().SetApplicationName(applicationName);
        if (keyEncryptionCertificate is not null)
        {
            builder.ProtectKeysWithCertificate(keyEncryptionCertificate);
        }
        services
            .AddOptions<KeyManagementOptions>()
            .Configure<RedisKeyRingDatabase>(
                (options, database) =>
                    options.XmlRepository = new RedisXmlRepository(database.GetDatabase, redisKey)
            )
            .Validate<IServiceProvider>(
                (options, provider) =>
                {
                    if (options.XmlEncryptor is not null)
                        return true;
                    var environment = provider.GetService<IHostEnvironment>();
                    if (!allowUnencryptedKeyRing && environment?.IsDevelopment() != true)
                        return false;
                    provider
                        .GetService<ILoggerFactory>()
                        ?.CreateLogger("HostLoom.AspNetCore.DataProtection")
                        .LogWarning(
                            new EventId(4200, "UnencryptedRedisKeyRing"),
                            "ASP.NET Core Data Protection will write new Redis key-ring entries without XML encryption."
                        );
                    return true;
                },
                "Configure an XML encryptor for the Redis Data Protection key ring or explicitly set allowUnencryptedKeyRing to true."
            )
            .ValidateOnStart();
        return builder;
    }
}

/// <summary>Establish the shared connection before ASP.NET Core's key-ring service starts.</summary>
internal sealed class RedisKeyRingDatabase(RedisConnection connection) : IHostedService
{
    private IDatabase? _database;

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        Volatile.Write(
            ref _database,
            await connection.GetDatabaseAsync(cancellationToken).ConfigureAwait(false)
        );
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    internal IDatabase GetDatabase()
    {
        if (Volatile.Read(ref _database) is { } database)
            return database;
        // A bare service provider or early application code can use the repository before hosting starts.
        Task<IDatabase> ConnectAsync() => connection.GetDatabaseAsync().AsTask();
        var task =
            SynchronizationContext.Current is null && TaskScheduler.Current == TaskScheduler.Default
                ? ConnectAsync()
                : Task.Run(ConnectAsync);
        var connected = task.GetAwaiter().GetResult();
        return Interlocked.CompareExchange(ref _database, connected, null) ?? connected;
    }
}
