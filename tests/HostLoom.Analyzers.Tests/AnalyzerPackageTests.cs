using System.Diagnostics;
using System.IO.Compression;
using System.Xml.Linq;
using Xunit;

namespace HostLoom.Analyzers.Tests;

public sealed class AnalyzerPackageTests
{
    private const string TestVersion = "1.0.0-test";

    private const string ConsumerGlobalJson = """
        {
          "sdk": {
            "version": "10.0.100",
            "rollForward": "latestFeature"
          }
        }
        """;

    [Fact]
    public async Task Package_loads_without_runtime_assets_or_dependencies()
    {
        string root = FindRepositoryRoot();
        string packageDirectory = Path.Combine(
            Path.GetTempPath(),
            "hostloom-analyzer-packages-" + Guid.NewGuid().ToString("N")
        );
        string consumerDirectory = Path.Combine(
            Path.GetTempPath(),
            "hostloom-analyzer-consumer-" + Guid.NewGuid().ToString("N")
        );
        Directory.CreateDirectory(packageDirectory);
        Directory.CreateDirectory(consumerDirectory);

        try
        {
            foreach (
                string project in new[]
                {
                    "HostLoom.Pipelines/HostLoom.Pipelines.csproj",
                    "HostLoom/HostLoom.csproj",
                    "HostLoom.Mapping/HostLoom.Mapping.csproj",
                    "HostLoom.Analyzers/HostLoom.Analyzers.csproj",
                }
            )
            {
                CommandResult pack = await RunDotnetAsync(
                        root,
                        [
                            "pack",
                            Path.Combine(root, "src", project),
                            "--configuration",
                            "Release",
                            "--artifacts-path",
                            Path.Combine(packageDirectory, "build"),
                            "--output",
                            packageDirectory,
                            $"-p:Version={TestVersion}",
                        ]
                    )
                    .ConfigureAwait(true);
                AssertCommandSucceeded(pack);
            }

            string package = Assert.Single(
                Directory.GetFiles(packageDirectory, "HostLoom.Analyzers.*.nupkg")
            );
            Assert.Empty(Directory.GetFiles(packageDirectory, "HostLoom.Analyzers.*.snupkg"));
            AssertPackageLayout(package);

            string projectPath = await WriteConsumerAsync(consumerDirectory, packageDirectory)
                .ConfigureAwait(true);
            CommandResult restore = await RunDotnetAsync(
                    consumerDirectory,
                    [
                        "restore",
                        projectPath,
                        "--configfile",
                        Path.Combine(consumerDirectory, "NuGet.config"),
                        // Every run packs the same test version. An isolated cache makes the
                        // consumer load this run's package instead of a previously cached one.
                        "--packages",
                        Path.Combine(consumerDirectory, "packages"),
                    ]
                )
                .ConfigureAwait(true);
            AssertCommandSucceeded(restore);

            CommandResult build = await RunDotnetAsync(
                    consumerDirectory,
                    ["build", projectPath, "--configuration", "Release", "--no-restore"]
                )
                .ConfigureAwait(true);
            AssertCommandSucceeded(build);
            Assert.Contains("warning HLM0001", build.Output, StringComparison.Ordinal);
            Assert.Contains("warning HLM0002", build.Output, StringComparison.Ordinal);
            Assert.Contains("'Completion'", build.Output, StringComparison.Ordinal);
            Assert.Contains("warning HLM0018", build.Output, StringComparison.Ordinal);
            Assert.Contains("'Update.Count'", build.Output, StringComparison.Ordinal);
            Assert.Contains("warning HLM0019", build.Output, StringComparison.Ordinal);
            Assert.Contains("async void operation", build.Output, StringComparison.Ordinal);
            Assert.Contains("warning HLM0020", build.Output, StringComparison.Ordinal);
            Assert.Contains("warning HLM0021", build.Output, StringComparison.Ordinal);
            Assert.Contains("'Thread.Sleep'", build.Output, StringComparison.Ordinal);
            Assert.DoesNotContain("warning CS4014", build.Output, StringComparison.Ordinal);
            Assert.Contains(
                "Discarded work from 'UpdateAsync'",
                build.Output,
                StringComparison.Ordinal
            );
            Assert.Contains("warning HLM0004", build.Output, StringComparison.Ordinal);
            Assert.Contains("never assigns ImageUrl;", build.Output, StringComparison.Ordinal);
            Assert.DoesNotContain("never assigns Name;", build.Output, StringComparison.Ordinal);
            Assert.DoesNotContain("Map to 'IProductModel'", build.Output, StringComparison.Ordinal);
            Assert.DoesNotContain("warning HLM0005", build.Output, StringComparison.Ordinal);
            Assert.DoesNotContain("warning AD0001", build.Output, StringComparison.Ordinal);
        }
        finally
        {
            Directory.Delete(packageDirectory, recursive: true);
            Directory.Delete(consumerDirectory, recursive: true);
        }
    }

    private static void AssertPackageLayout(string packagePath)
    {
        using ZipArchive archive = ZipFile.OpenRead(packagePath);
        string[] entries = archive.Entries.Select(entry => entry.FullName).ToArray();
        Assert.Equal(
            ["analyzers/dotnet/cs/HostLoom.Analyzers.dll"],
            entries
                .Where(entry => entry.EndsWith(".dll", StringComparison.OrdinalIgnoreCase))
                .ToArray()
        );
        Assert.Contains("README.md", entries);
        Assert.DoesNotContain(entries, entry => entry.StartsWith("lib/", StringComparison.Ordinal));
        Assert.DoesNotContain(entries, entry => entry.StartsWith("ref/", StringComparison.Ordinal));
        Assert.DoesNotContain(
            entries,
            entry => entry.StartsWith("build/", StringComparison.Ordinal)
        );
        Assert.DoesNotContain(
            entries,
            entry => entry.StartsWith("buildTransitive/", StringComparison.Ordinal)
        );

        ZipArchiveEntry nuspec = Assert.Single(
            archive.Entries,
            entry => entry.FullName.EndsWith(".nuspec", StringComparison.OrdinalIgnoreCase)
        );
        using Stream stream = nuspec.Open();
        XDocument document = XDocument.Load(stream);
        Assert.DoesNotContain(
            document.Descendants(),
            element => element.Name.LocalName == "dependency"
        );
    }

    private static async Task<string> WriteConsumerAsync(
        string consumerDirectory,
        string packageDirectory
    )
    {
        string projectPath = Path.Combine(consumerDirectory, "Consumer.csproj");
        string sourcePath = Path.Combine(consumerDirectory, "Consumer.cs");
        string nugetConfigPath = Path.Combine(consumerDirectory, "NuGet.config");
        string globalJsonPath = Path.Combine(consumerDirectory, "global.json");

        var project = new XDocument(
            new XElement(
                "Project",
                new XAttribute("Sdk", "Microsoft.NET.Sdk"),
                new XElement(
                    "PropertyGroup",
                    new XElement("TargetFramework", "net10.0"),
                    new XElement("OutputType", "Exe"),
                    new XElement("Nullable", "enable"),
                    new XElement("ImplicitUsings", "enable")
                ),
                new XElement(
                    "ItemGroup",
                    new XElement(
                        "FrameworkReference",
                        new XAttribute("Include", "Microsoft.AspNetCore.App")
                    ),
                    // The experimental kernel is non-packable. Only the test consumer references it.
                    new XElement(
                        "Reference",
                        new XAttribute("Include", "HostLoom.Actors"),
                        new XElement(
                            "HintPath",
                            Path.Combine(AppContext.BaseDirectory, "HostLoom.Actors.dll")
                        )
                    ),
                    new XElement(
                        "PackageReference",
                        new XAttribute("Include", "HostLoom"),
                        new XAttribute("Version", TestVersion)
                    ),
                    new XElement(
                        "PackageReference",
                        new XAttribute("Include", "HostLoom.Mapping"),
                        new XAttribute("Version", TestVersion)
                    ),
                    new XElement(
                        "PackageReference",
                        new XAttribute("Include", "HostLoom.Analyzers"),
                        new XAttribute("Version", TestVersion),
                        new XAttribute("PrivateAssets", "all")
                    )
                )
            )
        );
        var nugetConfig = new XDocument(
            new XElement(
                "configuration",
                new XElement(
                    "packageSources",
                    new XElement("clear"),
                    new XElement(
                        "add",
                        new XAttribute("key", "local"),
                        new XAttribute("value", packageDirectory)
                    )
                )
            )
        );
        // Build the net10.0 consumer with a .NET 10 SDK so its bundled targeting packs are
        // used instead of downloading them from the local-only package source.
        await File.WriteAllTextAsync(
                projectPath,
                project.ToString(),
                TestContext.Current.CancellationToken
            )
            .ConfigureAwait(true);
        await File.WriteAllTextAsync(
                nugetConfigPath,
                nugetConfig.ToString(),
                TestContext.Current.CancellationToken
            )
            .ConfigureAwait(true);
        await File.WriteAllTextAsync(
                globalJsonPath,
                ConsumerGlobalJson,
                TestContext.Current.CancellationToken
            )
            .ConfigureAwait(true);
        await File.WriteAllTextAsync(
                sourcePath,
                ConsumerSource,
                TestContext.Current.CancellationToken
            )
            .ConfigureAwait(true);
        return projectPath;
    }

    private static async Task<CommandResult> RunDotnetAsync(
        string workingDirectory,
        IReadOnlyList<string> arguments
    )
    {
        using var process = new Process();
        process.StartInfo = new ProcessStartInfo("dotnet")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            WorkingDirectory = workingDirectory,
        };
        process.StartInfo.Environment["DOTNET_CLI_DO_NOT_USE_MSBUILD_SERVER"] = "1";
        // The test host runs under the repository SDK. Drop inherited MSBuild paths so the
        // consumer's global.json selects its own SDK and bundled targeting packs.
        foreach (string name in process.StartInfo.Environment.Keys.ToArray())
        {
            if (name.StartsWith("MSBuild", StringComparison.OrdinalIgnoreCase))
            {
                process.StartInfo.Environment.Remove(name);
            }
        }
        foreach (string argument in arguments)
        {
            process.StartInfo.ArgumentList.Add(argument);
        }

        process.Start();
        Task<string> outputTask = process.StandardOutput.ReadToEndAsync();
        Task<string> errorTask = process.StandardError.ReadToEndAsync();
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        using CancellationTokenSource cancellation =
            CancellationTokenSource.CreateLinkedTokenSource(
                timeout.Token,
                TestContext.Current.CancellationToken
            );
        await process.WaitForExitAsync(cancellation.Token).ConfigureAwait(true);
        return new CommandResult(
            process.ExitCode,
            await outputTask.ConfigureAwait(true) + await errorTask.ConfigureAwait(true)
        );
    }

    private static void AssertCommandSucceeded(CommandResult result) =>
        Assert.True(result.ExitCode == 0, result.Output);

    private static string FindRepositoryRoot()
    {
        DirectoryInfo? directory = new(AppContext.BaseDirectory);
        while (directory is not null)
        {
            if (File.Exists(Path.Combine(directory.FullName, "HostLoom.slnx")))
            {
                return directory.FullName;
            }

            directory = directory.Parent;
        }

        throw new DirectoryNotFoundException("Could not locate HostLoom.slnx.");
    }

    private const string ConsumerSource = """
        #pragma warning disable HLMEXP001
        using System.Threading;
        using System.Threading.Tasks;
        using HostLoom;
        using HostLoom.Actors;
        using HostLoom.Mapping;

        await using var system = new ActorSystem(1, 1, TimeSpan.FromSeconds(1));
        var owner = system.Spawn<int, int>(() => new Echo());
        var completion = owner.Completion;
        await owner.StopAsync();
        completion.Wait();

        internal sealed class Echo : IActor<int, int>
        {
            private int _last;

            public ValueTask<int> ReceiveAsync(int message, CancellationToken stopping)
            {
                Thread.Sleep(1);
                Record(message);
                _ = UpdateAsync(message);
                return ValueTask.FromResult(message);
            }

            private async void Record(int message) => await Task.Yield();

            private async ValueTask UpdateAsync(int message)
            {
                await Task.Yield();
                _last = message;
            }
        }

        internal sealed record Response(string Text);
        internal sealed record Request : IRequest<Response>;

        internal sealed record ProductEntity(string Name, string ImageUrl);
        internal record NamedModel(string Name);
        internal interface IProductModel
        {
            string Name { get; init; }
            string ImageUrl { get; init; }
        }
        internal sealed record ProductModel(string Name) : NamedModel(Name), IProductModel
        {
            public string ImageUrl { get; init; } = "";
        }

        internal sealed class CompleteMapper : IMapper<ProductEntity, IProductModel>
        {
            public IProductModel Map(ProductEntity source) => new ProductModel(source.Name)
            {
                ImageUrl = string.Concat(source.ImageUrl.Select(character => character.ToString()))
            };
        }

        internal sealed class IncompleteMapper : IMapper<ProductEntity, ProductModel>
        {
            public ProductModel Map(ProductEntity source) => new ProductModel(source.Name);
        }

        internal static class Consumer
        {
            public static void Tell(IActorRef<Update, int> actor) => actor.TryTell(new Update());

            public static async Task SendAsync(
                IRequestClient<Request, Response> client,
                CancellationToken cancellationToken)
            {
                await client.GetResponseAsync("requests", new Request());
            }
        }

        internal sealed class Update
        {
            public int Count { get; set; }
        }
        """;

    private sealed class CommandResult(int exitCode, string output)
    {
        public int ExitCode { get; } = exitCode;

        public string Output { get; } = output;
    }
}
