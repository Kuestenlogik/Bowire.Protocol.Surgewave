// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Net;
using System.Net.Http.Json;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Confluent.Kafka;
using Kuestenlogik.Surgewave.Hosting;
using Kuestenlogik.Surgewave.Schema.Registry;
using Kuestenlogik.Surgewave.Schema.Registry.Handlers;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Bowire.Protocol.Surgewave.Tests;

/// <summary>
/// #85 — typed produce through the Schema Registry, against Surgewave's own
/// broker and Schema Registry, both in process. The plugin produces with a
/// <c>?schema-registry=</c> URL, the record is read back over the broker's
/// Kafka wire at the offset the produce reported, and the plugin's consume
/// envelope decodes it to the value that was produced.
/// </summary>
public sealed class SurgewaveTypedProduceTests : IAsyncLifetime
{
    private const string OrderAvro = """
        {
          "type": "record", "name": "Order", "namespace": "shop",
          "fields": [
            { "name": "id", "type": "string" },
            { "name": "quantity", "type": "int" },
            { "name": "total", "type": "double" },
            { "name": "paid", "type": "boolean" },
            { "name": "status", "type": { "type": "enum", "name": "Status", "symbols": ["NEW", "SHIPPED"] } },
            { "name": "note", "type": ["null", "string"], "default": null },
            { "name": "tags", "type": { "type": "array", "items": "string" } },
            { "name": "attributes", "type": { "type": "map", "values": "long" } },
            { "name": "customer", "type": { "type": "record", "name": "Customer",
                "fields": [ { "name": "name", "type": "string" } ] } }
          ]
        }
        """;

    private const string OrderJsonSchema = """
        {
          "$schema": "http://json-schema.org/draft-07/schema#",
          "title": "Order",
          "type": "object",
          "properties": {
            "id": { "type": "string" },
            "quantity": { "type": "integer" },
            "lines": { "type": "array", "items": { "type": "object", "properties": { "sku": { "type": "string" } } } }
          },
          "required": ["id"]
        }
        """;

    private WebApplication _broker = null!;
    private WebApplication _registry = null!;
    private HttpClient _registryHttp = null!;
    private int _port;
    private string _registryUrl = null!;

    public async ValueTask InitializeAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        _port = FreePort();
        var broker = WebApplication.CreateSlimBuilder();
        broker.Logging.ClearProviders();
        broker.WebHost.ConfigureKestrel(o => o.Listen(IPAddress.Loopback, 0));
        broker.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Surgewave:Host"] = "127.0.0.1",
            ["Surgewave:Storage"] = "Memory",
            ["Surgewave:AutoCreateTopics"] = "true",
            ["Surgewave:Port"] = _port.ToString(System.Globalization.CultureInfo.InvariantCulture),
            // The cluster id lives on disk even with memory storage; each
            // broker of the run gets its own directory.
            ["Surgewave:DataDirectory"] = Directory.CreateTempSubdirectory("bowire-surgewave-").FullName,
        });
        broker.AddSurgewave();
        _broker = broker.Build();
        await _broker.StartAsync(ct);

        var registry = WebApplication.CreateSlimBuilder();
        registry.Logging.ClearProviders();
        registry.WebHost.ConfigureKestrel(o => o.Listen(IPAddress.Loopback, 0));
        registry.Services.AddSurgewaveSchemaRegistry(new SchemaRegistryConfig
        {
            DataPath = Directory.CreateTempSubdirectory("bowire-surgewave-sr-").FullName,
        });
        registry.Services.AddAvroSchemaHandler();
        registry.Services.AddJsonSchemaHandler();
        registry.Services.AddProtobufSchemaHandler();
        // The REST API maps these endpoints whatever is enabled; the shipped
        // registry host registers them switched off, and so does this one.
        registry.Services.AddSurgewaveSchemaInference(new Kuestenlogik.Surgewave.Schema.Registry.Inference.SchemaInferenceConfig { Enabled = false });
        registry.Services.AddSurgewaveSchemaEvolution(new Kuestenlogik.Surgewave.Schema.Registry.Evolution.SchemaEvolutionConfig { Enabled = false });
        registry.Services.AddSurgewaveSchemaMigration(new Kuestenlogik.Surgewave.Schema.Registry.Migration.SchemaMigrationConfig { Enabled = false });
        _registry = registry.Build();
        _registry.MapSurgewaveSchemaRegistry(mapBowireWorkbench: false);
        await _registry.StartAsync(ct);
        _registryUrl = _registry.Urls.First();
        _registryHttp = new HttpClient { BaseAddress = new Uri(_registryUrl) };
    }

    public async ValueTask DisposeAsync()
    {
        _registryHttp.Dispose();
        await _registry.DisposeAsync();
        await _broker.DisposeAsync();
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private string Url => $"surgewave://127.0.0.1:{_port}?schema-registry={_registryUrl}";

    private static string Topic() => "typed-" + Guid.NewGuid().ToString("N")[..12];

    private async Task<int> RegisterAsync(string subject, string schema, string? schemaType = null)
    {
        using var response = await _registryHttp.PostAsJsonAsync(
            new Uri($"subjects/{subject}/versions", UriKind.Relative),
            schemaType is null ? new { schema } : (object)new { schema, schemaType },
            TestContext.Current.CancellationToken);
        var body = await response.Content.ReadAsStringAsync(TestContext.Current.CancellationToken);
        Assert.True(response.IsSuccessStatusCode, $"{(int)response.StatusCode}: {body}");
        using var doc = JsonDocument.Parse(body);
        return doc.RootElement.GetProperty("id").GetInt32();
    }

    private static async Task<InvokeResult> ProduceAsync(string url, string topic, string value, string? key = null)
    {
        var metadata = key is null ? null : new Dictionary<string, string> { ["key"] = key };
        return await new BowireSurgewaveProtocol().InvokeAsync(
            url, topic, BowireSurgewaveProtocol.ProduceMethodName, [value], false, metadata,
            TestContext.Current.CancellationToken);
    }

    /// <summary>The produced record, read back over the Kafka wire at the reported offset.</summary>
    private Message<byte[]?, byte[]> ReadBack(string topic, InvokeResult produced)
    {
        Assert.True(produced.Status == "OK", $"{produced.Status}: {produced.Response}");
        var offset = long.Parse(produced.Metadata["offset"], System.Globalization.CultureInfo.InvariantCulture);
        var partition = int.Parse(produced.Metadata["partition"], System.Globalization.CultureInfo.InvariantCulture);
        using var reader = new ConsumerBuilder<byte[]?, byte[]>(new ConsumerConfig
        {
            BootstrapServers = $"127.0.0.1:{_port}",
            GroupId = "bowire-surgewave-typed-" + Guid.NewGuid().ToString("N"),
            EnableAutoCommit = false,
        }).Build();
        reader.Assign(new TopicPartitionOffset(topic, partition, offset));
        var record = reader.Consume(TimeSpan.FromSeconds(20));
        Assert.NotNull(record);
        return record!.Message;
    }

    /// <summary>The plugin's consume envelope for <paramref name="message"/>.</summary>
    private async Task<JsonElement> EnvelopeAsync(string topic, Message<byte[]?, byte[]> message)
    {
        using var registry = new SurgewaveSchemaRegistry(_registryUrl);
        var json = await BowireSurgewaveProtocol.BuildEnvelopeAsync(
            new Kuestenlogik.Surgewave.Client.Consumer.ConsumeResult<byte[]?, byte[]>
            {
                Topic = topic,
                Partition = 0,
                Offset = 0,
                Key = message.Key,
                Value = message.Value,
            },
            registry);
        using var doc = JsonDocument.Parse(json);
        return doc.RootElement.Clone();
    }

    private static int SchemaIdOf(byte[] payload)
    {
        Assert.Equal(0x00, payload[0]);
        return System.Buffers.Binary.BinaryPrimitives.ReadInt32BigEndian(payload.AsSpan(1, 4));
    }

    [Fact]
    public async Task An_Avro_Value_And_Key_Are_Produced_Typed_And_Consume_Decodes_Them_Back()
    {
        var topic = Topic();
        var valueId = await RegisterAsync(topic + "-value", OrderAvro);
        var keyId = await RegisterAsync(topic + "-key", "\"string\"");
        const string value = """
            {"id":"o-1","quantity":3,"total":19.95,"paid":true,"status":"SHIPPED","note":"leave at door",
             "tags":["gift","express"],"attributes":{"weight":1200},"customer":{"name":"Ada"}}
            """;

        var produced = await ProduceAsync(Url, topic, value, key: "order-1");
        var message = ReadBack(topic, produced);

        Assert.Equal(valueId, SchemaIdOf(message.Value));
        Assert.Equal(keyId, SchemaIdOf(message.Key!));
        Assert.Equal("avro", produced.Metadata["encoding"]);

        var envelope = await EnvelopeAsync(topic, message);
        Assert.Equal("avro", envelope.GetProperty("encoding").GetString());
        Assert.True(JsonNode.DeepEquals(JsonNode.Parse(value), JsonNode.Parse(envelope.GetProperty("value").GetString()!)),
            envelope.GetProperty("value").GetString());
        Assert.Equal("order-1", envelope.GetProperty("key").GetString());
        Assert.Equal("avro", envelope.GetProperty("keyEncoding").GetString());
    }

    [Fact]
    public async Task An_Omitted_Avro_Field_Takes_Its_Default()
    {
        var topic = Topic();
        await RegisterAsync(topic + "-value", OrderAvro);
        const string value = """
            {"id":"o-2","quantity":1,"total":1.5,"paid":false,"status":"NEW",
             "tags":[],"attributes":{},"customer":{"name":"Grace"}}
            """;

        var envelope = await EnvelopeAsync(topic, ReadBack(topic, await ProduceAsync(Url, topic, value)));

        var decoded = JsonNode.Parse(envelope.GetProperty("value").GetString()!)!;
        Assert.Null(decoded["note"]);
        Assert.Equal("Grace", (string?)decoded["customer"]!["name"]);
    }

    [Fact]
    public async Task A_Json_Schema_Value_Is_Produced_Typed_And_Consume_Decodes_It_Back()
    {
        var topic = Topic();
        var id = await RegisterAsync(topic + "-value", OrderJsonSchema, "JSON");
        const string value = """{"id":"o-3","quantity":2,"lines":[{"sku":"A-1"}]}""";

        var produced = await ProduceAsync(Url, topic, value);
        var message = ReadBack(topic, produced);

        Assert.Equal(id, SchemaIdOf(message.Value));
        Assert.Equal("json", produced.Metadata["encoding"]);
        var envelope = await EnvelopeAsync(topic, message);
        // #96 - a JSON Schema payload is tagged json, not avro.
        Assert.Equal("json", envelope.GetProperty("encoding").GetString());
        Assert.True(JsonNode.DeepEquals(JsonNode.Parse(value), JsonNode.Parse(envelope.GetProperty("value").GetString()!)));
    }

    [Fact]
    public async Task A_Topic_Without_A_Subject_Stays_Utf8()
    {
        var topic = Topic();
        const string value = """{"free":"text"}""";

        var produced = await ProduceAsync(Url, topic, value, key: "k");
        var message = ReadBack(topic, produced);

        Assert.Equal(value, Encoding.UTF8.GetString(message.Value));
        Assert.Equal("k", Encoding.UTF8.GetString(message.Key!));
        Assert.Equal("utf-8", produced.Metadata["encoding"]);
    }

    [Fact]
    public async Task A_Value_That_Does_Not_Fit_The_Schema_Is_Refused_With_Where()
    {
        var topic = Topic();
        await RegisterAsync(topic + "-value", OrderAvro);

        var produced = await ProduceAsync(Url, topic, """{"id":"o-4","quantity":"three"}""");

        Assert.StartsWith("Error:", produced.Status, StringComparison.Ordinal);
        Assert.Contains("$.quantity", produced.Status, StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_Protobuf_Subject_Is_Refused_Rather_Than_Sent_As_Text()
    {
        var topic = Topic();
        await RegisterAsync(topic + "-value", "syntax = \"proto3\"; message Order { string id = 1; }", "PROTOBUF");

        var produced = await ProduceAsync(Url, topic, """{"id":"o-5"}""");

        Assert.StartsWith("Error:", produced.Status, StringComparison.Ordinal);
        Assert.Contains("#97", produced.Status, StringComparison.Ordinal);
    }

    [Fact]
    public async Task An_Unreachable_Registry_Produces_Nothing()
    {
        var url = $"surgewave://127.0.0.1:{_port}?schema-registry=http://127.0.0.1:{FreePort()}";

        var produced = await ProduceAsync(url, Topic(), """{"id":"o-6"}""");

        Assert.StartsWith("Error:", produced.Status, StringComparison.Ordinal);
        Assert.Contains("did not answer", produced.Status, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Discovery_Describes_The_Produce_Input_From_The_Value_Schema()
    {
        var topic = Topic();
        await RegisterAsync(topic + "-value", OrderAvro);
        await RegisterAsync(topic + "-key", "\"string\"");

        var services = await new BowireSurgewaveProtocol().DiscoverAsync(Url, false, TestContext.Current.CancellationToken);

        var service = Assert.Single(services, s => s.Name == topic);
        Assert.Contains("key: avro", service.Description, StringComparison.Ordinal);
        var produce = Assert.Single(service.Methods, m => m.Name == BowireSurgewaveProtocol.ProduceMethodName);
        Assert.Equal("Unary", produce.MethodType);
        var fields = produce.InputType.Fields.ToDictionary(f => f.Name);
        Assert.Equal(
            ["id", "quantity", "total", "paid", "status", "note", "tags", "attributes", "customer"],
            produce.InputType.Fields.Select(f => f.Name));
        Assert.Equal(("string", true), (fields["id"].Type, fields["id"].Required));
        Assert.Equal("int32", fields["quantity"].Type);
        Assert.Equal("double", fields["total"].Type);
        Assert.Equal("bool", fields["paid"].Type);
        Assert.Equal(["NEW", "SHIPPED"], fields["status"].EnumValues!.Select(e => e.Name));
        Assert.Equal(("string", false), (fields["note"].Type, fields["note"].Required));
        Assert.True(fields["tags"].IsRepeated);
        Assert.True(fields["attributes"].IsMap);
        Assert.Equal("int64", fields["attributes"].MessageType!.Fields.Single(f => f.Name == "value").Type);
        Assert.Equal("name", Assert.Single(fields["customer"].MessageType!.Fields).Name);
        Assert.Contains(services, s => s.Name == BowireSurgewaveProtocol.ClusterServiceName);
    }
}
