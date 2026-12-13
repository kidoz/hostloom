# HostLoom.AspNetCore.DataProtection

Share ASP.NET Core Data Protection keys across replicas using a HostLoom Redis connection.
Microsoft's Redis repository stores the key ring, and ASP.NET Core manages cookie protection and key rotation.

```csharp
using HostLoom.AspNetCore.DataProtection;

builder.Services.AddHostLoomDataProtection(
    applicationName: "catalog-web",
    redisKey: "catalog:production:data-protection",
    keyEncryptionCertificate: certificate,
    redisProfile: "catalog-keys",
    configureRedis: redis => redis.Configuration = builder.Configuration.GetConnectionString("KeyRingRedis"));
```

In production, give `KeyRingRedis` a dedicated Redis identity and restrict it to the ring key
and required operations. Deny cache identities access to that key, including writes and deletion.
A profile name alone grants no isolation. Even with XML encryption, a writer can alter the
ring. Verify the permissions with both identities in a disposable environment.
[Microsoft Data Protection guidance](https://learn.microsoft.com/en-us/aspnet/core/security/data-protection/configuration/overview?view=aspnetcore-10.0)

Version 0.22.0 requires a certificate. In the current source, the certificate is optional.
To encrypt newly generated key-ring entries with an RSA certificate, pass `keyEncryptionCertificate: certificate`
and make its private key available to every replica. Omitting the argument (or passing
`null`) leaves the choice of key encryption to the application. With Redis persistence
alone, Data Protection still protects cookies and writes unencrypted key material to Redis.
[Microsoft key storage guidance](https://learn.microsoft.com/en-us/aspnet/core/security/data-protection/implementation/key-storage-providers?view=aspnetcore-10.0#redis)

Outside Development, startup requires a certificate or an application-configured XML encryptor.
To accept unencrypted Redis key-ring entries explicitly, pass `allowUnencryptedKeyRing: true`.
Without an encryptor the adapter logs warning 4200. Restrict Redis read and write access to the
ring key to the application identity and protect its backups. Hosted applications connect during startup.

Omit `configureRedis` to reuse a profile already configured with `UseRedis`, or omit
`redisProfile` to use the default connection. The profile selects the connection and database.
The supplied Redis key is used verbatim. Use distinct keys and permissions for separate trust domains.
Configure durable Redis persistence and protect the ring from eviction and deletion.

Keep the application name, authentication scheme, key ring, and decryption certificates consistent
across a rolling deployment. When replacing Microsoft's Redis registration, point to the same
database and list key. When moving from a directory, migrate the existing ring before switching
pods. Changing storage alone does not copy keys. Use the returned `IDataProtectionBuilder` with
Microsoft's `UnprotectKeysWithAnyCertificate` to retain access to keys wrapped with prior
certificates during rotation. Keep old private keys available while their protected data is in use.
