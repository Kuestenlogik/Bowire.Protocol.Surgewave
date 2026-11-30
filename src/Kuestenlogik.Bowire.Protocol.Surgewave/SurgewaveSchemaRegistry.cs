// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;

namespace Kuestenlogik.Bowire.Protocol.Surgewave;

/// <summary>
/// Reads schemas from a Confluent-wire-compatible Schema Registry over its REST
/// API and decodes wire-format payloads (0x00 magic byte + 4-byte big-endian
/// schema id + body) for the message browser. Loads <c>&lt;topic&gt;-key</c> /
/// <c>&lt;topic&gt;-value</c> subjects and by-id schemas on demand, caching them
/// so per-message decode pays one HTTP round-trip per schema.
/// <para>
/// Surgewave's own schema registry and any Confluent-compatible registry expose
/// the SAME REST surface (<c>GET /schemas/ids/{id}</c>,
/// <c>GET /subjects/{subject}/versions/latest</c>), so browsing typed payloads
/// works against native Surgewave AND a drop-in Confluent registry WITHOUT a
/// hard Confluent library dependency: the fetch is a plain HTTP GET and Avro
/// decoding uses Apache Avro directly. That keeps the native Surgewave plugin
/// free of Confluent so a fully-migrated deployment carries no Confluent
/// baggage — Confluent stays an opt-in adapter, never a mandatory dependency.
/// </para>
/// </summary>
internal sealed class SurgewaveSchemaRegistry : IDisposable
{
    private readonly HttpClient _http;
    private readonly ConcurrentDictionary<int, RegisteredSchema?> _byId = new();
    private readonly ConcurrentDictionary<string, RegisteredSchema?> _bySubject = new(StringComparer.Ordinal);

    public string Url { get; }

    public SurgewaveSchemaRegistry(string url)
    {
        Url = url;
        _http = new HttpClient
        {
            BaseAddress = new Uri(url.TrimEnd('/') + "/"),
            Timeout = TimeSpan.FromSeconds(5),
        };
    }

    /// <summary>A schema fetched from the registry (Confluent-compatible shape).</summary>
    public sealed record RegisteredSchema(int Id, int Version, string SchemaType, string SchemaString);

    /// <summary>
    /// Look up the latest schema registered against <paramref name="subject"/>
    /// (typically <c>&lt;topic&gt;-value</c> / <c>&lt;topic&gt;-key</c>).
    /// Returns <c>null</c> when the subject is missing — schemaless topics are
    /// common in dev clusters and the caller falls back to raw bytes — and
    /// when the registry cannot be reached.
    /// </summary>
    public async Task<RegisteredSchema?> TryGetLatestAsync(string subject, CancellationToken ct = default)
        => (await LookUpLatestAsync(subject, ct).ConfigureAwait(false)).Schema;

    /// <summary>
    /// Look up the latest schema of <paramref name="subject"/> and say whether
    /// the registry answered at all. A produce needs the difference: a subject
    /// the registry does not know is a schemaless topic and goes out as UTF-8,
    /// while a registry it cannot reach must not turn a typed topic's record
    /// into untyped bytes (#85).
    /// </summary>
    public async Task<(RegisteredSchema? Schema, bool Reachable)> LookUpLatestAsync(string subject, CancellationToken ct = default)
    {
        if (_bySubject.TryGetValue(subject, out var cached)) return (cached, true);
        var (schema, reachable) = await FetchAsync($"subjects/{Uri.EscapeDataString(subject)}/versions/latest", ct: ct).ConfigureAwait(false);
        // An unreachable registry is not cached: the next call asks again.
        if (!reachable) return (null, false);
        _bySubject[subject] = schema;
        if (schema is not null) _byId[schema.Id] = schema;
        return (schema, true);
    }

    /// <summary>
    /// Every subject the registry holds, or <c>null</c> when it cannot be
    /// reached. Discovery derives the topics with a schema from them
    /// (<c>&lt;topic&gt;-value</c>, <c>&lt;topic&gt;-key</c>), #85.
    /// </summary>
    public async Task<IReadOnlyList<string>?> TryListSubjectsAsync(CancellationToken ct = default)
    {
        try
        {
            using var response = await _http.GetAsync(new Uri("subjects", UriKind.Relative), ct).ConfigureAwait(false);
            if (!response.IsSuccessStatusCode) return null;
            await using var stream = await response.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
            using var doc = await JsonDocument.ParseAsync(stream, cancellationToken: ct).ConfigureAwait(false);
            if (doc.RootElement.ValueKind != JsonValueKind.Array) return null;
            return [.. doc.RootElement.EnumerateArray()
                .Where(e => e.ValueKind == JsonValueKind.String)
                .Select(e => e.GetString()!)];
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException or JsonException)
        {
            return null;
        }
    }

    /// <summary>
    /// A wire-format payload decoded to JSON, with the schema kind it was
    /// decoded with (<c>avro</c>, <c>json</c>) for the envelope's
    /// <c>encoding</c>.
    /// </summary>
    public sealed record DecodedPayload(string Json, string Encoding);

    /// <summary>
    /// Decode a Confluent wire-format payload (<c>0x00</c> magic + 4-byte
    /// big-endian schema id + Avro/JSON body) into a human-readable string.
    /// Returns <c>null</c> when the bytes don't carry the framing prefix (plain
    /// UTF-8 / opaque binary), so the caller falls back to UTF-8 + base64.
    /// </summary>
    public async Task<string?> TryDecodeAsync(byte[]? payload)
        => (await TryDecodeWithEncodingAsync(payload).ConfigureAwait(false))?.Json;

    /// <summary>
    /// <see cref="TryDecodeAsync"/>, plus the schema kind the payload was
    /// decoded with.
    /// </summary>
    public async Task<DecodedPayload?> TryDecodeWithEncodingAsync(byte[]? payload)
    {
        if (payload is null || payload.Length < 5) return null;
        if (payload[0] != 0x00) return null;
        var schemaId = (payload[1] << 24) | (payload[2] << 16) | (payload[3] << 8) | payload[4];
        var body = new byte[payload.Length - 5];
        Buffer.BlockCopy(payload, 5, body, 0, body.Length);

        var schema = await TryGetByIdAsync(schemaId).ConfigureAwait(false);
        if (schema is null) return null;

        return schema.SchemaType.ToUpperInvariant() switch
        {
            // JSON Schema payloads carry the JSON document straight after the
            // prefix; Protobuf isn't decoded yet.
            "JSON" => TryDecodeJsonBody(body) is { } json ? new DecodedPayload(json, "json") : null,
            "AVRO" or "" => DecodeAvroBody(body, schema.SchemaString) is { } avro ? new DecodedPayload(avro, "avro") : null,
            _ => null,
        };
    }

    private static string? TryDecodeJsonBody(byte[] body)
    {
        var text = BowireSurgewaveProtocol.TryDecodeUtf8(body);
        if (text is null) return null;
        try
        {
            using var _ = JsonDocument.Parse(text);
            return text;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private async Task<RegisteredSchema?> TryGetByIdAsync(int schemaId)
    {
        if (_byId.TryGetValue(schemaId, out var cached)) return cached;
        var (schema, reachable) = await FetchAsync($"schemas/ids/{schemaId}", forcedId: schemaId).ConfigureAwait(false);
        if (reachable) _byId[schemaId] = schema;
        return schema;
    }

    private async Task<(RegisteredSchema? Schema, bool Reachable)> FetchAsync(
        string path, int? forcedId = null, CancellationToken ct = default)
    {
        try
        {
            using var response = await _http.GetAsync(new Uri(path, UriKind.Relative), ct).ConfigureAwait(false);
            // 404 is the registry's answer for a subject or id it does not
            // hold; any other failure says nothing about the schema.
            if (response.StatusCode == System.Net.HttpStatusCode.NotFound) return (null, true);
            if (!response.IsSuccessStatusCode) return (null, false);

            await using var stream = await response.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
            using var doc = await JsonDocument.ParseAsync(stream, cancellationToken: ct).ConfigureAwait(false);
            var root = doc.RootElement;

            var schemaString = root.TryGetProperty("schema", out var s) ? s.GetString() ?? "" : "";
            // Confluent omits schemaType for Avro; treat absence as AVRO.
            var schemaType = root.TryGetProperty("schemaType", out var t) ? t.GetString() ?? "AVRO" : "AVRO";
            var id = forcedId ?? (root.TryGetProperty("id", out var i) ? i.GetInt32() : 0);
            var version = root.TryGetProperty("version", out var v) ? v.GetInt32() : 0;
            return (new RegisteredSchema(id, version, schemaType, schemaString), true);
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException or JsonException)
        {
            return (null, false);
        }
    }

    private static string? DecodeAvroBody(byte[] body, string schemaJson)
    {
        try
        {
            var schema = Avro.Schema.Parse(schemaJson);
            using var ms = new MemoryStream(body);
            var decoder = new Avro.IO.BinaryDecoder(ms);
            var reader = new Avro.Generic.GenericDatumReader<object>(schema, schema);
            var obj = reader.Read(reuse: null!, decoder);
            return AvroValueToJson.Serialize(obj);
        }
        catch
        {
            return null;
        }
    }

    public void Dispose() => _http.Dispose();
}
