// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using Kuestenlogik.Bowire.Models;

namespace Kuestenlogik.Bowire.Protocol.Surgewave;

/// <summary>
/// Describes a produce's input from the subject's registered schema (#85),
/// so the workbench renders a form with the record's fields instead of one
/// free text box. Avro records and JSON Schema objects become fields; the
/// form's JSON is then exactly the value <see cref="SurgewaveSchemaEncoder"/>
/// encodes.
/// </summary>
/// <remarks>
/// A schema whose value is not a record or object (a bare <c>string</c>, an
/// array) has no fields to show: the body editor takes the value as JSON.
/// Nesting stops at <see cref="MaxDepth"/>, and a recursive Avro record is
/// shown once; both are marked <see cref="BowireMessageInfo.Truncated"/>.
/// </remarks>
internal static class SurgewaveSchemaFields
{
    private const int MaxDepth = 8;
    private const string Optional = "LABEL_OPTIONAL";
    private const string Repeated = "LABEL_REPEATED";

    /// <summary>
    /// The produce input for <paramref name="schema"/>, or <c>null</c> when
    /// the schema has no fields to describe or cannot be read.
    /// </summary>
    public static BowireMessageInfo? Describe(SurgewaveSchemaRegistry.RegisteredSchema schema)
    {
        ArgumentNullException.ThrowIfNull(schema);
        try
        {
            return SurgewaveSchemaEncoder.EncodingOf(schema) switch
            {
                "avro" => Avro.Schema.Parse(schema.SchemaString) is Avro.RecordSchema record
                    ? DescribeAvroRecord(record, [], 0)
                    : null,
                "json" => DescribeJsonSchema(schema.SchemaString),
                _ => null,
            };
        }
        catch (Exception ex) when (ex is Avro.AvroException or JsonException)
        {
            return null;
        }
    }

    private static BowireMessageInfo DescribeAvroRecord(Avro.RecordSchema record, HashSet<string> path, int depth)
    {
        if (depth >= MaxDepth || !path.Add(record.Fullname))
            return new BowireMessageInfo(record.Name, record.Fullname, []) { Truncated = true };
        try
        {
            var fields = record.Fields
                .Select((f, i) => DescribeAvroField(f.Name, i + 1, f.Schema, f.Documentation, f.DefaultValue is null, path, depth))
                .ToList();
            return new BowireMessageInfo(record.Name, record.Fullname, fields);
        }
        finally
        {
            path.Remove(record.Fullname);
        }
    }

    private static BowireFieldInfo DescribeAvroField(
        string name, int number, Avro.Schema schema, string? doc, bool noDefault, HashSet<string> path, int depth)
    {
        // ["null", T] is an optional T, the common Avro idiom.
        var nullable = false;
        if (schema is Avro.UnionSchema union)
        {
            var branches = union.Schemas.Where(s => s.Tag != Avro.Schema.Type.Null).ToList();
            nullable = branches.Count < union.Schemas.Count;
            if (branches.Count == 1) schema = branches[0];
        }

        var field = DescribeAvroType(name, number, schema, path, depth);
        return field with
        {
            Required = noDefault && !nullable,
            Description = doc,
        };
    }

    private static BowireFieldInfo DescribeAvroType(string name, int number, Avro.Schema schema, HashSet<string> path, int depth)
    {
        switch (schema)
        {
            case Avro.LogicalSchema logical:
                {
                    // Decimal and uuid are entered as text; the others take
                    // their base number or the text consume shows.
                    var type = logical.LogicalTypeName is "decimal" or "uuid"
                        ? "string"
                        : PrimitiveType(logical.BaseSchema.Tag);
                    return Field(name, number, type) with { SchemaType = logical.LogicalTypeName };
                }
            case Avro.RecordSchema record:
                return new BowireFieldInfo(name, number, "message", Optional, false, false,
                    DescribeAvroRecord(record, path, depth + 1), null) { SchemaType = record.Fullname };
            case Avro.EnumSchema enumSchema:
                return new BowireFieldInfo(name, number, "enum", Optional, false, false, null,
                    [.. enumSchema.Symbols.Select((s, i) => new BowireEnumValue(s, i))]) { SchemaType = enumSchema.Fullname };
            case Avro.ArraySchema array:
                {
                    var item = DescribeAvroType(name, number, array.ItemSchema, path, depth + 1);
                    return item with { Label = Repeated, IsRepeated = true };
                }
            case Avro.MapSchema map:
                {
                    var value = DescribeAvroType("value", 2, map.ValueSchema, path, depth + 1);
                    var entry = new BowireMessageInfo(name + "Entry", name + "Entry", [Field("key", 1, "string"), value]);
                    return new BowireFieldInfo(name, number, "message", Repeated, true, false, entry, null);
                }
            case Avro.FixedSchema fixedSchema:
                return Field(name, number, "bytes") with { SchemaType = $"fixed({fixedSchema.Size})" };
            case Avro.UnionSchema union:
                // A union of several types: the body editor takes any branch.
                return Field(name, number, "string") with
                {
                    SchemaType = string.Join(" | ", union.Schemas.Select(s => s.Name)),
                };
            default:
                return Field(name, number, PrimitiveType(schema.Tag));
        }
    }

    private static string PrimitiveType(Avro.Schema.Type tag) => tag switch
    {
        Avro.Schema.Type.Boolean => "bool",
        Avro.Schema.Type.Int => "int32",
        Avro.Schema.Type.Long => "int64",
        Avro.Schema.Type.Float => "float",
        Avro.Schema.Type.Double => "double",
        Avro.Schema.Type.Bytes => "bytes",
        _ => "string",
    };

    private static BowireFieldInfo Field(string name, int number, string type)
        => new(name, number, type, Optional, false, false, null, null);

    private static BowireMessageInfo? DescribeJsonSchema(string schemaJson)
    {
        using var doc = JsonDocument.Parse(schemaJson);
        var root = doc.RootElement;
        if (!IsObjectSchema(root)) return null;
        var title = root.TryGetProperty("title", out var t) && t.ValueKind == JsonValueKind.String ? t.GetString()! : "Value";
        return DescribeJsonObject(title, root, 0);
    }

    private static bool IsObjectSchema(JsonElement schema)
        => schema.ValueKind == JsonValueKind.Object
           && schema.TryGetProperty("properties", out var p) && p.ValueKind == JsonValueKind.Object;

    private static BowireMessageInfo DescribeJsonObject(string name, JsonElement schema, int depth)
    {
        if (depth >= MaxDepth) return new BowireMessageInfo(name, name, []) { Truncated = true };
        var required = schema.TryGetProperty("required", out var r) && r.ValueKind == JsonValueKind.Array
            ? r.EnumerateArray().Where(e => e.ValueKind == JsonValueKind.String).Select(e => e.GetString()!).ToHashSet(StringComparer.Ordinal)
            : [];
        var fields = schema.GetProperty("properties").EnumerateObject()
            .Select((p, i) => DescribeJsonProperty(p.Name, i + 1, p.Value, depth) with { Required = required.Contains(p.Name) })
            .ToList();
        return new BowireMessageInfo(name, name, fields);
    }

    private static BowireFieldInfo DescribeJsonProperty(string name, int number, JsonElement schema, int depth)
    {
        var description = schema.ValueKind == JsonValueKind.Object && schema.TryGetProperty("description", out var d)
            && d.ValueKind == JsonValueKind.String ? d.GetString() : null;

        if (schema.ValueKind == JsonValueKind.Object && schema.TryGetProperty("enum", out var e) && e.ValueKind == JsonValueKind.Array)
        {
            var symbols = e.EnumerateArray().Where(v => v.ValueKind == JsonValueKind.String).Select(v => v.GetString()!).ToList();
            return new BowireFieldInfo(name, number, "enum", Optional, false, false, null,
                [.. symbols.Select((s, i) => new BowireEnumValue(s, i))]) { Description = description };
        }

        var type = JsonType(schema);
        if (type == "array")
        {
            var item = schema.TryGetProperty("items", out var items)
                ? DescribeJsonProperty(name, number, items, depth + 1)
                : Field(name, number, "string");
            return item with { Label = Repeated, IsRepeated = true, Description = description };
        }
        if (type == "object" && IsObjectSchema(schema))
        {
            return new BowireFieldInfo(name, number, "message", Optional, false, false,
                DescribeJsonObject(name, schema, depth + 1), null) { Description = description };
        }

        return Field(name, number, type switch
        {
            "integer" => "int64",
            "number" => "double",
            "boolean" => "bool",
            _ => "string",
        }) with
        {
            Description = description,
            SchemaType = schema.ValueKind == JsonValueKind.Object && schema.TryGetProperty("format", out var f)
                && f.ValueKind == JsonValueKind.String ? f.GetString() : null,
        };
    }

    /// <summary>The schema's <c>type</c>; of <c>["null", T]</c> the <c>T</c>.</summary>
    private static string? JsonType(JsonElement schema)
    {
        if (schema.ValueKind != JsonValueKind.Object || !schema.TryGetProperty("type", out var type)) return null;
        if (type.ValueKind == JsonValueKind.String) return type.GetString();
        if (type.ValueKind == JsonValueKind.Array)
        {
            return type.EnumerateArray()
                .Where(v => v.ValueKind == JsonValueKind.String && v.GetString() != "null")
                .Select(v => v.GetString())
                .FirstOrDefault();
        }
        return null;
    }
}
