using System.Diagnostics.CodeAnalysis;
using HostLoom.Pipelines;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;

namespace HostLoom;

/// <summary>
/// Adds the inbox filter to the receive pipeline. An application has one inbox: each of these
/// methods may be called once, and a second call, of any of them, throws.
/// </summary>
public static class InboxHostLoomBuilderExtensions
{
    /// <summary>
    /// Skips redeliveries of an event whose handlers completed for the same (topic, subscription,
    /// message id) inside <paramref name="window"/>, recording deliveries in
    /// <typeparamref name="TStore"/>; a run that fails releases its key. The filter is appended
    /// to the receive pipeline at this point in registration order, so call it before
    /// <c>ConfigureReceivePipeline</c> adds a retry to keep in-process retries inside one
    /// recorded run.
    /// </summary>
    /// <exception cref="InvalidOperationException">The inbox is already enabled.</exception>
    public static HostLoomBuilder UseInbox<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TStore
    >(this HostLoomBuilder builder, TimeSpan window)
        where TStore : class, IInboxStore =>
        UseInbox<TStore>(builder, new InboxOptions { Window = window });

    /// <summary>Registers a store with explicit inbox processing settings.</summary>
    public static HostLoomBuilder UseInbox<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TStore
    >(this HostLoomBuilder builder, InboxOptions options)
        where TStore : class, IInboxStore
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        builder.Configuration.EnableInbox();
        builder.Services.TryAddSingleton<IInboxStore, TStore>();
        return builder.AddInboxFilter(
            static provider => provider.GetRequiredService<IInboxStore>(),
            options
        );
    }

    /// <summary>
    /// Skips redeliveries of an event whose handlers completed for the same (topic, subscription,
    /// message id) inside <paramref name="window"/>, recording deliveries in the store
    /// <paramref name="store"/> resolves.
    /// </summary>
    /// <exception cref="InvalidOperationException">The inbox is already enabled.</exception>
    public static HostLoomBuilder UseInbox(
        this HostLoomBuilder builder,
        Func<IServiceProvider, IInboxStore> store,
        TimeSpan window
    ) => UseInbox(builder, store, new InboxOptions { Window = window });

    /// <summary>Resolves the application store with explicit inbox processing settings.</summary>
    public static HostLoomBuilder UseInbox(
        this HostLoomBuilder builder,
        Func<IServiceProvider, IInboxStore> store,
        InboxOptions options
    )
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        builder.Configuration.EnableInbox();
        return builder.AddInboxFilter(store, options);
    }

    /// <summary>
    /// Deduplicates redeliveries to this process with an <see cref="InMemoryInboxStore"/>, for
    /// tests and single-process deployments.
    /// </summary>
    /// <exception cref="InvalidOperationException">The inbox is already enabled.</exception>
    public static HostLoomBuilder UseInMemoryInbox(this HostLoomBuilder builder, TimeSpan window) =>
        UseInMemoryInbox(builder, new InboxOptions { Window = window });

    /// <summary>Uses the process-local store with explicit inbox processing settings.</summary>
    public static HostLoomBuilder UseInMemoryInbox(
        this HostLoomBuilder builder,
        InboxOptions options
    )
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        builder.Configuration.EnableInbox();
        builder.Services.TryAddSingleton(TimeProvider.System);
        builder.Services.TryAddSingleton<InMemoryInboxStore>(
            static provider => new InMemoryInboxStore(provider.GetRequiredService<TimeProvider>())
        );
        builder.Services.TryAddSingleton<IInboxStore>(static provider =>
            provider.GetRequiredService<InMemoryInboxStore>()
        );
        return builder.AddInboxFilter(
            static provider => provider.GetRequiredService<IInboxStore>(),
            options
        );
    }

    private static HostLoomBuilder AddInboxFilter(
        this HostLoomBuilder builder,
        Func<IServiceProvider, IInboxStore> store,
        InboxOptions options
    ) =>
        builder.ConfigureReceivePipeline(
            (pipe, provider) =>
                pipe.Use(
                    new InboxFilter(
                        store(provider),
                        options,
                        provider.GetService<ILogger<InboxFilter>>(),
                        provider.GetService<TimeProvider>()
                    )
                )
        );
}

/// <summary>Adds the inbox filter to a receive pipe composed by hand.</summary>
public static class InboxPipeBuilderExtensions
{
    /// <summary>Appends an <see cref="InboxFilter"/> over <paramref name="store"/> with <paramref name="window"/>.</summary>
    public static PipeBuilder<ReceiveContext> UseInbox(
        this PipeBuilder<ReceiveContext> builder,
        IInboxStore store,
        TimeSpan window,
        ILogger<InboxFilter>? logger = null
    )
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.Use(new InboxFilter(store, window, logger));
    }

    /// <summary>Appends an inbox filter with explicit lease and outage settings to a manually composed pipe.</summary>
    public static PipeBuilder<ReceiveContext> UseInbox(
        this PipeBuilder<ReceiveContext> builder,
        IInboxStore store,
        InboxOptions options,
        ILogger<InboxFilter>? logger = null,
        TimeProvider? timeProvider = null
    )
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.Use(new InboxFilter(store, options, logger, timeProvider));
    }
}
