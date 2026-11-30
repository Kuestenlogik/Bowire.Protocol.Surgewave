// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text;
using Avro.Generic;
using Avro.IO;

namespace Kuestenlogik.Bowire.Protocol.Surgewave.Tests;

/// <summary>
/// #85 — the encoding half of a typed produce, without a broker: the JSON a
/// user enters, encoded with a registered schema in the registry's wire
/// format, and the field shapes discovery derives from a schema.
/// </summary>
public sealed class SurgewaveSchemaEncoderTests
{
    private const string LogicalAvro = """
        {
          "type": "record", "name": "Payment",
          "fields": [
            { "name": "at", "type": { "type": "long", "logicalType": "timestamp-millis" } },
            { "name": "day", "type": { "type": "int", "logicalType": "date" } },
            { "name": "amount", "type": { "type": "bytes", "logicalType": "decimal", "precision": 10, "scale": 2 } },
            { "name": "ref", "type": { "type": "string", "logicalType": "uuid" } },
            { "name": "note", "type": ["null", "string"], "default": null }
          ]
        }
        """;

    private static SurgewaveSchemaRegistry.RegisteredSchema Avro(string schema, int id = 7)
        => new(id, 1, "AVRO", schema);

    private static GenericRecord DecodeAvro(byte[] payload, string schemaJson, int expectedId)
    {
        Assert.Equal(0x00, payload[0]);
        Assert.Equal(expectedId, System.Buffers.Binary.BinaryPrimitives.ReadInt32BigEndian(payload.AsSpan(1, 4)));
        var schema = global::Avro.Schema.Parse(schemaJson);
        using var ms = new MemoryStream(payload, 5, payload.Length - 5);
        return (GenericRecord)new GenericDatumReader<object>(schema, schema).Read(null!, new BinaryDecoder(ms));
    }

    [Fact]
    public void Logical_Types_Take_Their_Base_Value()
    {
        var payload = SurgewaveSchemaEncoder.Encode(Avro(LogicalAvro),
            """{"at":1700000000000,"day":19000,"amount":"19.95","ref":"0f8fad5b-d9cb-469f-a165-70867728950e"}""");

        var record = DecodeAvro(payload, LogicalAvro, 7);
        Assert.Equal(DateTime.UnixEpoch.AddMilliseconds(1700000000000), (DateTime)record["at"]);
        Assert.Equal(DateTime.UnixEpoch.AddDays(19000), (DateTime)record["day"]);
        Assert.Equal("19.95", AvroValueToJson.FormatDecimal((global::Avro.AvroDecimal)record["amount"]));
        Assert.Equal(Guid.Parse("0f8fad5b-d9cb-469f-a165-70867728950e"), (Guid)record["ref"]);
        Assert.Null(record["note"]);
    }

    [Fact]
    public void A_Timestamp_Also_Takes_Its_Text()
    {
        var payload = SurgewaveSchemaEncoder.Encode(Avro(LogicalAvro),
            """{"at":"2026-11-30T10:00:00Z","day":"2026-11-30","amount":5,"ref":"0f8fad5b-d9cb-469f-a165-70867728950e"}""");

        var record = DecodeAvro(payload, LogicalAvro, 7);
        Assert.Equal(new DateTime(2026, 11, 30, 10, 0, 0, DateTimeKind.Utc), (DateTime)record["at"]);
        Assert.Equal("5.00", AvroValueToJson.FormatDecimal((global::Avro.AvroDecimal)record["amount"]));
    }

    [Fact]
    public void What_Consume_Shows_Produces_The_Same_Record_Again()
    {
        // #99 - a decimal is shown without overflowing the stack; and the
        // shown text of every logical type encodes to the same bytes.
        const string entered = """{"at":1700000000123,"day":19000,"amount":"-0.05","ref":"0f8fad5b-d9cb-469f-a165-70867728950e","note":"n"}""";
        var first = SurgewaveSchemaEncoder.Encode(Avro(LogicalAvro), entered);
        var shown = AvroValueToJson.Serialize(DecodeAvro(first, LogicalAvro, 7));

        Assert.Contains("\"amount\":\"-0.05\"", shown, StringComparison.Ordinal);
        Assert.Contains("2023-11-14T22:13:20.1230000Z", shown, StringComparison.Ordinal);
        Assert.Equal(first, SurgewaveSchemaEncoder.Encode(Avro(LogicalAvro), shown));
    }

    [Fact]
    public void A_Union_Takes_Avros_Own_Json_Too()
    {
        var payload = SurgewaveSchemaEncoder.Encode(Avro(LogicalAvro),
            """{"at":0,"day":0,"amount":"1","ref":"0f8fad5b-d9cb-469f-a165-70867728950e","note":{"string":"x"}}""");

        Assert.Equal("x", DecodeAvro(payload, LogicalAvro, 7)["note"]);
    }

    [Theory]
    [InlineData("""{"at":0,"day":0,"amount":"1.234","ref":"0f8fad5b-d9cb-469f-a165-70867728950e"}""", "$.amount")]
    [InlineData("""{"at":0,"day":0,"amount":"1","ref":"0f8fad5b-d9cb-469f-a165-70867728950e","extra":1}""", "'extra'")]
    [InlineData("""{"day":0,"amount":"1","ref":"0f8fad5b-d9cb-469f-a165-70867728950e"}""", "$.at")]
    [InlineData("not json", "not JSON")]
    public void A_Value_That_Does_Not_Fit_Says_Where(string json, string where)
    {
        var ex = Assert.Throws<FormatException>(() => SurgewaveSchemaEncoder.Encode(Avro(LogicalAvro), json));
        Assert.Contains(where, ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void A_String_Key_Is_The_Text_Itself()
    {
        var avro = SurgewaveSchemaEncoder.Encode(Avro("\"string\"", id: 3), "order-1", isKey: true);
        Assert.Equal("order-1", DecodeAvroString(avro));

        var json = SurgewaveSchemaEncoder.Encode(new(4, 1, "JSON", """{"type":"string"}"""), "order-1", isKey: true);
        Assert.Equal("\"order-1\"", Encoding.UTF8.GetString(json, 5, json.Length - 5));
    }

    private static string DecodeAvroString(byte[] payload)
    {
        var schema = global::Avro.Schema.Parse("\"string\"");
        using var ms = new MemoryStream(payload, 5, payload.Length - 5);
        return (string)new GenericDatumReader<object>(schema, schema).Read(null!, new BinaryDecoder(ms));
    }

    [Fact]
    public void A_Protobuf_Schema_Is_Not_Encoded_Yet()
    {
        var ex = Assert.Throws<NotSupportedException>(() =>
            SurgewaveSchemaEncoder.Encode(new(5, 1, "PROTOBUF", "syntax = \"proto3\";"), "{}"));
        Assert.Contains("#97", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void A_Json_Schema_Describes_Its_Properties()
    {
        var input = SurgewaveSchemaFields.Describe(new(6, 1, "JSON", """
            {
              "title": "Order", "type": "object", "required": ["id"],
              "properties": {
                "id": { "type": "string", "description": "Order number" },
                "quantity": { "type": ["null", "integer"] },
                "status": { "enum": ["NEW", "SHIPPED"] },
                "lines": { "type": "array", "items": { "type": "object", "properties": { "sku": { "type": "string" } } } },
                "placed": { "type": "string", "format": "date-time" }
              }
            }
            """));

        Assert.NotNull(input);
        Assert.Equal("Order", input!.Name);
        var fields = input.Fields.ToDictionary(f => f.Name);
        Assert.Equal(("string", true, "Order number"), (fields["id"].Type, fields["id"].Required, fields["id"].Description));
        Assert.Equal(("int64", false), (fields["quantity"].Type, fields["quantity"].Required));
        Assert.Equal(["NEW", "SHIPPED"], fields["status"].EnumValues!.Select(e => e.Name));
        Assert.True(fields["lines"].IsRepeated);
        Assert.Equal("sku", Assert.Single(fields["lines"].MessageType!.Fields).Name);
        Assert.Equal("date-time", fields["placed"].SchemaType);
    }

    [Fact]
    public void A_Recursive_Avro_Record_Is_Shown_Once()
    {
        var input = SurgewaveSchemaFields.Describe(Avro("""
            { "type": "record", "name": "Node", "fields": [
                { "name": "value", "type": "int" },
                { "name": "next", "type": ["null", "Node"], "default": null } ] }
            """));

        var next = input!.Fields.Single(f => f.Name == "next");
        Assert.Equal("message", next.Type);
        Assert.True(next.MessageType!.Truncated);
    }

    [Fact]
    public void A_Schema_Without_Fields_Has_No_Input_To_Describe()
    {
        Assert.Null(SurgewaveSchemaFields.Describe(Avro("\"string\"")));
        Assert.Null(SurgewaveSchemaFields.Describe(new(8, 1, "JSON", """{"type":"string"}""")));
    }
}
