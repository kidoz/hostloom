# Keep the tested Ubuntu 24.04 userspace and the .NET 10 runtime/targeting packs.
FROM mcr.microsoft.com/dotnet/sdk:11.0.100@sha256:2794448a07118a6eaf00f29ab5d2bf44928517ce5ff86505a63a69230374f599 AS sdk11
FROM mcr.microsoft.com/dotnet/sdk:10.0.404-noble@sha256:8c6edfb26c85153f236d26efebd9ad349aec403583f343f201ee67838b23658d
COPY --from=sdk11 /usr/share/dotnet/ /usr/share/dotnet/
RUN test "$(dotnet --version)" = "11.0.100" \
    && dotnet --list-runtimes | grep -F "Microsoft.NETCore.App 10.0.15 " \
    && dotnet --list-runtimes | grep -F "Microsoft.AspNetCore.App 10.0.15 "
