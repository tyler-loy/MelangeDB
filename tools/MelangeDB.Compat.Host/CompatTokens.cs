namespace MelangeDB.Compat.Host;

/// <summary>
/// The suite's identity provider: a dev issuer with a symmetric key, shared with the client agents
/// and the driver (each mints its own HS256 tokens from these two values). Not for production.
/// </summary>
public static class CompatTokens
{
    public const string Issuer = "melange-compat";

    public const string SigningKey = "melange-compat-signing-key-not-for-production-0123456789";
}
