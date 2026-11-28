# Structured decoder round trips

Run all eight routes against the built-in seeds with
`dotnet run --project tests/HostLoom.Fuzz -c Release -- --smoke`.
To replay a seed file through the SharpFuzz entry point, pass its path in place of
`--smoke`. The file may contain up to 257 bytes.

The first byte modulo eight selects JSON, MessagePack, Protobuf, a messaging envelope,
a tagged cache payload, Redis invalidation keys, a grid read, or a grid vote. The remaining
bytes supply a value, key, or bounded numeric fields. The target constructs valid messages,
encodes them and checks the decoded fields with the same assertions used by the property suites.
The grid routes run entirely in memory. The decoder unit tests exercise the broader
CsCheck properties, including truncation and identity checks.
