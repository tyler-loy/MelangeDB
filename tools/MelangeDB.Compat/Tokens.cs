using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using MelangeDB.Compat.Host;

namespace MelangeDB.Compat;

/// <summary>Mints the suite's HS256 tokens, against the issuer and key every host validates (<see cref="CompatTokens"/>).</summary>
internal static class Tokens
{
    public static string For(string subject, string? role = null)
    {
        var now = DateTimeOffset.UtcNow;
        var claims = new Dictionary<string, object>
        {
            ["iss"] = CompatTokens.Issuer,
            ["sub"] = subject,
            ["iat"] = now.ToUnixTimeSeconds(),
            ["exp"] = now.AddHours(6).ToUnixTimeSeconds(),
        };
        if (role is not null)
            claims["role"] = role;
        var header = Base64Url(JsonSerializer.SerializeToUtf8Bytes(new { alg = "HS256", typ = "JWT" }));
        var payload = Base64Url(JsonSerializer.SerializeToUtf8Bytes(claims));
        var signature = Base64Url(HMACSHA256.HashData(
            Encoding.UTF8.GetBytes(CompatTokens.SigningKey),
            Encoding.ASCII.GetBytes($"{header}.{payload}")));
        return $"{header}.{payload}.{signature}";
    }

    private static string Base64Url(byte[] bytes) =>
        Convert.ToBase64String(bytes).TrimEnd('=').Replace('+', '-').Replace('/', '_');
}
