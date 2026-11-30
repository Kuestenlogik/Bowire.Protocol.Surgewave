// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Globalization;
using System.Numerics;
using System.Text.Json;
using Avro;
using Avro.Generic;

namespace Kuestenlogik.Bowire.Protocol.Surgewave;

/// <summary>
/// The way back of <see cref="AvroValueToJson"/>: turns the JSON a user
/// types into the Avro generic value <c>GenericDatumWriter</c> writes, for a
/// typed produce (#85). It reads the same shape consume shows — records as
/// objects, enums as their symbol, bytes and fixed as base64, maps as
/// objects, a union as the plain value of one of its branches — so a value
/// copied from a consumed record produces the same record again.
/// </summary>
/// <remarks>
/// A union also takes Avro's own JSON encoding, an object with the branch
/// name as its only key (<c>{"string": "x"}</c>). Logical types take their
/// base value (a number for <c>timestamp-millis</c>) or the text consume
/// shows for them (a date, a decimal, a uuid).
/// </remarks>
internal static class AvroJsonToValue
{
    /// <summary>
    /// Convert <paramref name="json"/> to a value of <paramref name="schema"/>.
    /// </summary>
    /// <exception cref="FormatException">The JSON does not fit the schema; the message names where.</exception>
    public static object? Convert(JsonElement json, Schema schema) => Convert(json, schema, "$");

    private static object? Convert(JsonElement json, Schema schema, string path)
    {
        switch (schema)
        {
            case LogicalSchema logical:
                return ConvertLogical(json, logical, path);
            case UnionSchema union:
                return ConvertUnion(json, union, path);
            case RecordSchema record:
                return ConvertRecord(json, record, path);
            case EnumSchema enumSchema:
                {
                    var symbol = json.ValueKind == JsonValueKind.String ? json.GetString()! : null;
                    if (symbol is null || !enumSchema.Contains(symbol))
                        throw Mismatch(path, "one of " + string.Join(", ", enumSchema.Symbols));
                    return new GenericEnum(enumSchema, symbol);
                }
            case FixedSchema fixedSchema:
                {
                    var bytes = Base64(json, path);
                    if (bytes.Length != fixedSchema.Size)
                        throw new FormatException($"{path}: expected {fixedSchema.Size} bytes, got {bytes.Length}.");
                    return new GenericFixed(fixedSchema, bytes);
                }
            case ArraySchema array:
                {
                    if (json.ValueKind != JsonValueKind.Array) throw Mismatch(path, "an array");
                    var items = new object?[json.GetArrayLength()];
                    var i = 0;
                    foreach (var item in json.EnumerateArray())
                    {
                        items[i] = Convert(item, array.ItemSchema, $"{path}[{i}]");
                        i++;
                    }
                    return items;
                }
            case MapSchema map:
                {
                    if (json.ValueKind != JsonValueKind.Object) throw Mismatch(path, "an object");
                    var entries = new Dictionary<string, object?>(StringComparer.Ordinal);
                    foreach (var property in json.EnumerateObject())
                        entries[property.Name] = Convert(property.Value, map.ValueSchema, $"{path}.{property.Name}");
                    return entries;
                }
            default:
                return ConvertPrimitive(json, schema, path);
        }
    }

    private static object? ConvertPrimitive(JsonElement json, Schema schema, string path)
    {
        switch (schema.Tag)
        {
            case Schema.Type.Null:
                if (json.ValueKind != JsonValueKind.Null) throw Mismatch(path, "null");
                return null;
            case Schema.Type.Boolean:
                return json.ValueKind switch
                {
                    JsonValueKind.True => true,
                    JsonValueKind.False => false,
                    _ => throw Mismatch(path, "true or false"),
                };
            case Schema.Type.Int:
                if (json.ValueKind == JsonValueKind.Number && json.TryGetInt32(out var i)) return i;
                throw Mismatch(path, "a 32-bit integer");
            case Schema.Type.Long:
                if (json.ValueKind == JsonValueKind.Number && json.TryGetInt64(out var l)) return l;
                throw Mismatch(path, "a 64-bit integer");
            case Schema.Type.Float:
                if (json.ValueKind == JsonValueKind.Number) return json.GetSingle();
                throw Mismatch(path, "a number");
            case Schema.Type.Double:
                if (json.ValueKind == JsonValueKind.Number) return json.GetDouble();
                throw Mismatch(path, "a number");
            case Schema.Type.String:
                if (json.ValueKind == JsonValueKind.String) return json.GetString();
                throw Mismatch(path, "a string");
            case Schema.Type.Bytes:
                return Base64(json, path);
            default:
                throw new FormatException($"{path}: the Avro type '{schema.Tag}' is not supported.");
        }
    }

    private static GenericRecord ConvertRecord(JsonElement json, RecordSchema schema, string path)
    {
        if (json.ValueKind != JsonValueKind.Object) throw Mismatch(path, "an object (record " + schema.Fullname + ")");
        foreach (var property in json.EnumerateObject())
        {
            if (!schema.Contains(property.Name))
                throw new FormatException($"{path}: '{property.Name}' is not a field of {schema.Fullname}.");
        }

        var record = new GenericRecord(schema);
        foreach (var field in schema.Fields)
        {
            var fieldPath = path + "." + field.Name;
            if (json.TryGetProperty(field.Name, out var value))
            {
                record.Add(field.Name, Convert(value, field.Schema, fieldPath));
            }
            else if (field.DefaultValue is not null)
            {
                // Avro keeps defaults as Newtonsoft tokens; a default is
                // written in Avro's JSON, which for every type but bytes and
                // fixed is the shape this converter reads.
                using var defaultJson = JsonDocument.Parse(field.DefaultValue.ToString(Newtonsoft.Json.Formatting.None));
                record.Add(field.Name, Convert(defaultJson.RootElement, field.Schema, fieldPath));
            }
            else
            {
                throw new FormatException($"{fieldPath}: the field is required.");
            }
        }
        return record;
    }

    private static object? ConvertUnion(JsonElement json, UnionSchema union, string path)
    {
        // The plain value first: that is what consume shows.
        foreach (var branch in union.Schemas)
        {
            if (TryConvert(json, branch, path, out var value)) return value;
        }

        // Then Avro's own JSON for a union: {"<branch name>": value}.
        if (json.ValueKind == JsonValueKind.Object)
        {
            using var properties = json.EnumerateObject();
            var only = properties.Take(2).ToList();
            if (only.Count == 1)
            {
                var branch = union.Schemas.FirstOrDefault(s =>
                    string.Equals(BranchName(s), only[0].Name, StringComparison.Ordinal));
                if (branch is not null) return Convert(only[0].Value, branch, path + "." + only[0].Name);
            }
        }

        throw Mismatch(path, "a value of " + string.Join(" | ", union.Schemas.Select(BranchName)));
    }

    private static bool TryConvert(JsonElement json, Schema schema, string path, out object? value)
    {
        try
        {
            value = Convert(json, schema, path);
            return true;
        }
        catch (FormatException)
        {
            value = null;
            return false;
        }
    }

    private static string BranchName(Schema schema) => schema switch
    {
        NamedSchema named => named.Fullname,
        LogicalSchema logical => logical.BaseSchema.Name,
        _ => schema.Name,
    };

    private static object ConvertLogical(JsonElement json, LogicalSchema schema, string path)
    {
        var name = schema.LogicalTypeName;
        if (name == "decimal") return ConvertDecimal(json, schema, path);

        // The base value — a number of days, millis or micros, the uuid's text.
        if (TryConvert(json, schema.BaseSchema, path, out var baseValue))
            return schema.LogicalType.ConvertToLogicalValue(baseValue, schema);

        // The text consume shows for the logical value.
        if (json.ValueKind == JsonValueKind.String)
        {
            var text = json.GetString()!;
            switch (name)
            {
                case "date":
                case "timestamp-millis":
                case "timestamp-micros":
                case "local-timestamp-millis":
                case "local-timestamp-micros":
                    if (DateTime.TryParse(text, CultureInfo.InvariantCulture,
                            name.StartsWith("local-", StringComparison.Ordinal)
                                ? DateTimeStyles.None
                                : DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal,
                            out var dateTime))
                        return dateTime;
                    break;
                case "time-millis":
                case "time-micros":
                    if (TimeSpan.TryParse(text, CultureInfo.InvariantCulture, out var time)) return time;
                    break;
            }
        }
        throw Mismatch(path, $"a {name} value");
    }

    private static AvroDecimal ConvertDecimal(JsonElement json, LogicalSchema schema, string path)
    {
        decimal value;
        if (json.ValueKind == JsonValueKind.Number && json.TryGetDecimal(out var number)) value = number;
        else if (json.ValueKind == JsonValueKind.String &&
                 decimal.TryParse(json.GetString(), NumberStyles.Number, CultureInfo.InvariantCulture, out var parsed)) value = parsed;
        else throw Mismatch(path, "a decimal");

        // The writer insists on the schema's scale.
        var scaleText = schema.GetProperty("scale");
        var scale = scaleText is null ? 0 : int.Parse(scaleText, CultureInfo.InvariantCulture);
        var unscaled = new BigInteger(decimal.Round(value * Pow10(scale), MidpointRounding.ToEven));
        if (decimal.Round(value, scale) != value)
            throw new FormatException($"{path}: {value.ToString(CultureInfo.InvariantCulture)} has more than {scale} decimal places.");
        return new AvroDecimal(unscaled, scale);
    }

    private static decimal Pow10(int scale)
    {
        var result = 1m;
        for (var i = 0; i < scale; i++) result *= 10m;
        return result;
    }

    private static byte[] Base64(JsonElement json, string path)
    {
        if (json.ValueKind == JsonValueKind.String && json.TryGetBytesFromBase64(out var bytes)) return bytes;
        throw Mismatch(path, "base64 text");
    }

    private static FormatException Mismatch(string path, string expected)
        => new($"{path}: expected {expected}.");
}
