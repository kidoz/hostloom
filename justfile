# HostLoom developer shortcuts. Run `just` to list them.

solution := "HostLoom.slnx"

# List the available recipes.
default:
    @just --list

# Restore the pinned local tools (CSharpier).
tools:
    dotnet tool restore

# Format every C# source file in place.
format: tools
    dotnet csharpier format .

# Fail when any C# source file is not formatted.
format-check: tools
    dotnet csharpier check .

# Format Python scripts and organize their imports.
python-format:
    uv run --locked ruff check --select I --fix
    uv run --locked ruff format

# Verify Python formatting, lint rules, types and tooling tests.
python-check:
    uv run --locked ruff format --check
    uv run --locked ruff check
    uv run --locked ty check
    uv run --locked python -B scripts/check-time-provider.py
    uv run --locked python -B scripts/test-composition-baseline.py
    uv run --locked python -B scripts/test-chaos-runner.py
    uv run --locked python -B scripts/test-data-grid-environment-checks.py
    uv run --locked python -B scripts/test-data-grid-feasibility-checks.py
    uv run --locked python -B benchmarks/worker-monitor/test_replay.py
    uv run --locked python -B benchmarks/worker-monitor/test_peak.py
    uv run --locked python -B benchmarks/worker-monitor/test_reconcile_changes.py

# Restore the solution's package graph.
restore:
    dotnet restore {{ solution }}

# Build the solution.
build:
    dotnet build {{ solution }}

# Run the test suite.
test:
    dotnet test {{ solution }}

# Start the RabbitMQ and Kafka brokers used by the integration tests.
brokers-up:
    docker compose up -d --wait

# Stop the brokers and remove their volumes.
brokers-down:
    docker compose down -v

# Run the transport integration tests. Requires `just brokers-up` first; they skip otherwise.
test-integration:
    dotnet test tests/HostLoom.IntegrationTests/HostLoom.IntegrationTests.csproj -c Release

# Run TLS/ACL and restart tests against an owned disposable Valkey server (Docker and OpenSSL required).
test-valkey-deployment:
    uv run --locked python scripts/test-valkey-deployment.py

# Crash primaries in an owned three-primary, three-replica Redis Cluster.
test-redis-cluster:
    uv run --locked python scripts/test-redis-cluster.py

# Test HAProxy recovery and reject unsupported single-endpoint Cluster routing.
test-redis-gateway:
    uv run --locked python scripts/test-redis-cluster.py --haproxy

# Qualify the selected local Linux ARM64/overlayfs grid prototype in an owned container.
test-data-grid-environment:
    uv run --locked python -B scripts/test-data-grid-environment.py

# Print the 27-case feasibility plan; use the script --execute flag for one owned run.
data-grid-feasibility-plan:
    uv run --locked python -B scripts/run-data-grid-feasibility.py

# Run all object mapping comparisons and strategy measurements.
benchmark-mapping:
    dotnet run --project benchmarks/HostLoom.Mapping.Benchmarks -c Release -- --filter "*"

# Execute each mapping benchmark once to check setup, execution, and cleanup.
benchmark-mapping-smoke:
    dotnet run --project benchmarks/HostLoom.Mapping.Benchmarks -c Release -- --job Dry --filter "*"

# Produce stable mapping reports (flat/nested maps, collections, MapMany strategies, lifetimes) for the regression gate.
benchmark-mapping-gate:
    dotnet run --project benchmarks/HostLoom.Mapping.Benchmarks -c Release -- --job Short --exporters json --filter "HostLoom.Mapping.Benchmarks.MappingBenchmarks.*" "HostLoom.Mapping.Benchmarks.MappingCollectionBenchmarks.*" "HostLoom.Mapping.Benchmarks.MapManyStrategyBenchmarks.*" "HostLoom.Mapping.Benchmarks.MappingLifetimeBenchmarks.*"

# Fail when a mapping benchmark regresses more than 10% against benchmarks/baselines/mapping.json.
benchmark-mapping-check: benchmark-mapping-gate
    python3 benchmarks/check_mapping_baseline.py

# Rewrite the committed mapping baseline from the current reports.
benchmark-mapping-update: benchmark-mapping-gate
    python3 benchmarks/check_mapping_baseline.py --update

# Compare HostLoom, HybridCache, and FusionCache on process-local cache paths.
benchmark-cache-libraries:
    dotnet run --project benchmarks/HostLoom.Benchmarks -c Release -- --filter "*CacheLibrary*"

# Produce stable HostLoom-only cache and lock reports for the regression gate.
benchmark-cache-lock:
    dotnet run --project benchmarks/HostLoom.Benchmarks -c Release -- --job Short --exporters json --filter "HostLoom.Benchmarks.CachingBenchmarks.*" "HostLoom.Benchmarks.LockingBenchmarks.*"

# Fail when mean time or allocations exceed the committed cache/lock baseline by over 10%.
benchmark-cache-lock-check: benchmark-cache-lock
    python3 benchmarks/check_cache_lock_baseline.py

# Deliberately replace the cache/lock baseline after reviewing an intentional change.
benchmark-cache-lock-update: benchmark-cache-lock
    python3 benchmarks/check_cache_lock_baseline.py --update

# Produce stable bounded WebSocket fan-out reports for the regression gate.
benchmark-websocket-fanout:
    dotnet run --project benchmarks/HostLoom.Benchmarks -c Release -- --job Short --exporters json --filter "HostLoom.Benchmarks.WebSocketFanoutBenchmarks.*"

# Fail when fan-out mean time or allocations exceed the committed baseline by over 10%.
benchmark-websocket-fanout-check: benchmark-websocket-fanout
    python3 benchmarks/check_websocket_fanout_baseline.py

# Deliberately replace the fan-out baseline after reviewing an intentional change.
benchmark-websocket-fanout-update: benchmark-websocket-fanout
    python3 benchmarks/check_websocket_fanout_baseline.py --update

# Compare Redis-backed caches and locks. Configure HOSTLOOM_BENCHMARK_REDIS when not local.
benchmark-redis:
    dotnet run --project benchmarks/HostLoom.Redis.Benchmarks -c Release -- --filter "*"

# Measure composition on the reference machine; preserve raw evidence outside the checkout.
benchmark-composition output:
    dotnet build benchmarks/HostLoom.Composition.Benchmarks -c Release
    python3 scripts/measure-composition.py --output "{{output}}"

# Check existing measurements without changing the reviewed baseline.
benchmark-composition-check results:
    python3 scripts/check-composition-baseline.py --results "{{results}}"
