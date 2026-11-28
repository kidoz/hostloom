using System.Xml.Linq;
using Xunit;

namespace HostLoom.Tests;

public sealed class PackageBoundaryTests
{
    [Fact]
    public void Packable_projects_have_no_transitive_dependency_on_experimental_assemblies()
    {
        var root = new DirectoryInfo(AppContext.BaseDirectory);
        while (root is not null && !File.Exists(Path.Combine(root.FullName, "HostLoom.slnx")))
            root = root.Parent;
        Assert.NotNull(root);

        var projects = Directory
            .EnumerateFiles(
                Path.Combine(root.FullName, "src"),
                "*.csproj",
                SearchOption.AllDirectories
            )
            .ToDictionary(path => path, XDocument.Load, StringComparer.Ordinal);
        foreach (var (project, contents) in projects)
        {
            if (contents.Descendants("IsPackable").Any(property => property.Value == "false"))
                continue;

            var seen = new HashSet<string>(StringComparer.Ordinal);
            var pending = new Stack<string>();
            pending.Push(project);
            while (pending.TryPop(out var dependency))
            {
                if (!seen.Add(dependency))
                    continue;
                var name = Path.GetFileNameWithoutExtension(dependency);
                Assert.False(
                    name.StartsWith("HostLoom.DataGrid", StringComparison.Ordinal)
                        || name.StartsWith("HostLoom.Actors", StringComparison.Ordinal),
                    $"{Path.GetFileName(project)} references experimental project {name}."
                );
                foreach (var edge in projects[dependency].Descendants("ProjectReference"))
                {
                    var relative = (string?)edge.Attribute("Include");
                    if (relative is not null)
                        pending.Push(
                            Path.GetFullPath(relative, Path.GetDirectoryName(dependency)!)
                        );
                }
            }
        }
    }
}
