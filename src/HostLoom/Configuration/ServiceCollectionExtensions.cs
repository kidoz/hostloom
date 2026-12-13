using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace HostLoom;

public static class ServiceCollectionExtensions
{
    public static HostLoomBuilder AddHostLoom(
        this IServiceCollection services,
        Action<HostLoomOptions>? configure = null
    )
    {
        ArgumentNullException.ThrowIfNull(services);

        var configuration =
            services
                .FirstOrDefault(static descriptor =>
                    descriptor.ServiceType == typeof(HostLoomConfiguration)
                )
                ?.ImplementationInstance as HostLoomConfiguration;

        if (configuration is null)
        {
            configuration = new HostLoomConfiguration(services);
            services.AddSingleton(configuration);
            services.AddSingleton(configuration.Names);
            services.AddSingleton<EndpointRuntimeState>();
            services
                .AddOptions<HostLoomOptions>()
                .Validate(
                    static options => options.MaxFrameBytes > 0,
                    "HostLoomOptions.MaxFrameBytes must be positive."
                )
                .Validate(
                    static options =>
                        !options.RequireProductionSecurity || !options.IncludeFaultDetails,
                    "Production security requires IncludeFaultDetails to be disabled."
                )
                .ValidateOnStart();
            services.TryAddSingleton(TimeProvider.System);
            services.TryAddSingleton<IMessageSerializer, SystemTextJsonMessageSerializer>();
            services.TryAddSingleton<ReceiveAdmission>();
            services.TryAddScoped<IMessageFlow, AmbientMessageFlow>();
            services.TryAddSingleton<ReceivePipeline>();
            services.TryAddSingleton<MessageDispatcher>();
            services.TryAddSingleton<EventDispatcher>();
            services.TryAddTransient<IPublishEndpoint, PublishEndpoint>();
            // Constructed by hand because HostLoomProbe keeps an internal constructor.
            services.TryAddSingleton(provider => new HostLoomProbe(
                provider.GetRequiredService<ReceivePipeline>()
            ));
            services.TryAddEnumerable(
                ServiceDescriptor.Singleton<
                    Microsoft.Extensions.Hosting.IHostedService,
                    RequestEndpointHostedService
                >()
            );
        }

        if (configure is not null)
        {
            services.Configure(configure);
        }

        return new HostLoomBuilder(services, configuration);
    }
}
