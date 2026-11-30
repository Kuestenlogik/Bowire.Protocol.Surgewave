// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Buffers.Binary;
using System.Text;
using System.Text.Json;

namespace Kuestenlogik.Bowire.Protocol.Surgewave;

/// <summary>
/// Encodes a produce's JSON with the subject's registered schema in the
/// registry's wire format (#85): the magic byte <c>0x00</c>, the schema id
/// as four big-endian bytes, then the body — Avro's binary encoding for an
/// Avro schema, the JSON document itself for a JSON Schema. It is the
/// framing <see cref="SurgewaveSchemaRegistry.TryDecodeAsync"/> reads on
/// consume, so a typed produce decodes back to the value it was given.
/// </summary>
internal static class SurgewaveSchemaEncoder
{
    /// <summary>The <c>encoding</c> a produce reports for a schemaless record.</summary>
    public const string Utf8Encoding = "utf-8";

    /// <summary>
    /// Encode <paramref name="text"/> with <paramref name="schema"/>.
    /// </summary>
    /// <param name="schema">The subject's schema.</param>
    /// <param name="text">The value as the user entered it.</param>
    /// <param name="isKey">
    /// A key arrives as metadata text, not as JSON: for a schema whose
    /// values are strings it is the string itself.
    /// </param>
    /// <exception cref="FormatException">The value does not fit the schema.</exception>
    /// <exception cref="NotSupportedException">The schema is of a kind the plugin does not encode yet.</exception>
    public static byte[] Encode(SurgewaveSchemaRegistry.RegisteredSchema schema, string text, bool isKey = false)
    {
        ArgumentNullException.ThrowIfNull(schema);
        var body = EncodingOf(schema) switch
        {
            "avro" => EncodeAvro(schema.SchemaString, text, isKey),
            "json" => EncodeJson(schema.SchemaString, text, isKey),
            _ => throw new NotSupportedException(
                $"The subject's schema is {schema.SchemaType}; a typed produce encodes Avro and JSON Schema so far, " +
                "Protobuf is Kuestenlogik/Bowire.Protocol.Surgewave#97."),
        };

        var payload = new byte[5 + body.Length];
        payload[0] = 0x00;
        BinaryPrimitives.WriteInt32BigEndian(payload.AsSpan(1, 4), schema.Id);
        body.CopyTo(payload, 5);
        return payload;
    }

    /// <summary>
    /// The envelope's name for the kind of <paramref name="schema"/>:
    /// <c>avro</c>, <c>json</c> or <c>protobuf</c>. Confluent leaves the
    /// type out for Avro.
    /// </summary>
    public static string EncodingOf(SurgewaveSchemaRegistry.RegisteredSchema schema)
    {
        ArgumentNullException.ThrowIfNull(schema);
        return schema.SchemaType.ToUpperInvariant() switch
        {
            "" or "AVRO" => "avro",
            "JSON" => "json",
            "PROTOBUF" => "protobuf",
            _ => schema.SchemaType,
        };
    }

    private static byte[] EncodeAvro(string schemaJson, string text, bool isKey)
    {
        var schema = Avro.Schema.Parse(schemaJson);
        object? value;
        if (isKey && TakesText(schema))
        {
            value = schema is Avro.LogicalSchema logical
                ? logical.LogicalType.ConvertToLogicalValue(text, logical)
                : text;
        }
        else
        {
            using var doc = ParseJson(text);
            value = AvroJsonToValue.Convert(doc.RootElement, schema);
        }

        using var ms = new MemoryStream();
        var encoder = new Avro.IO.BinaryEncoder(ms);
        new Avro.Generic.GenericDatumWriter<object?>(schema).Write(value, encoder);
        encoder.Flush();
        return ms.ToArray();
    }

    private static bool TakesText(Avro.Schema schema)
        => schema.Tag == Avro.Schema.Type.String
           || (schema is Avro.LogicalSchema logical && logical.BaseSchema.Tag == Avro.Schema.Type.String);

    private static byte[] EncodeJson(string schemaJson, string text, bool isKey)
    {
        if (isKey && IsStringSchema(schemaJson))
            return JsonSerializer.SerializeToUtf8Bytes(text);

        // The document itself is the body. It is parsed so that what goes
        // out is JSON; checking it against the schema's rules is #98.
        using var doc = ParseJson(text);
        return Encoding.UTF8.GetBytes(doc.RootElement.GetRawText());
    }

    private static bool IsStringSchema(string schemaJson)
    {
        try
        {
            using var doc = JsonDocument.Parse(schemaJson);
            return doc.RootElement.ValueKind == JsonValueKind.Object
                && doc.RootElement.TryGetProperty("type", out var type)
                && type.ValueKind == JsonValueKind.String
                && type.GetString() == "string";
        }
        catch (JsonException)
        {
            return false;
        }
    }

    private static JsonDocument ParseJson(string text)
    {
        try
        {
            return JsonDocument.Parse(text);
        }
        catch (JsonException ex)
        {
            throw new FormatException("The value is not JSON: " + ex.Message, ex);
        }
    }
}
