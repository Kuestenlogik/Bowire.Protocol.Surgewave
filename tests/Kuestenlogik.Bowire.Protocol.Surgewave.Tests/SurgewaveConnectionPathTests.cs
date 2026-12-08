// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

namespace Kuestenlogik.Bowire.Protocol.Surgewave.Tests;

/// <summary>
/// #110: a local path is not a broker. <c>C:/docs/api.yaml</c> used to
/// parse as the host <c>C</c> on port 9092, so a workbench started on a
/// local document listed a phantom Surgewave broker.
/// </summary>
public sealed class SurgewaveConnectionPathTests
{
    [Theory]
    [InlineData("C:/docs/harbor.asyncapi.yaml")]
    [InlineData(@"C:\docs\harbor.asyncapi.yaml")]
    [InlineData("./harbor.asyncapi.yaml")]
    [InlineData("../specs/harbor.proto")]
    [InlineData("/home/me/harbor.yaml")]
    [InlineData("docs/harbor.yaml")]
    [InlineData("surgewave://C:/docs/harbor.yaml")]
    [InlineData("broker:notaport")]
    [InlineData("broker:0")]
    [InlineData("broker:70000")]
    [InlineData("broker:9092,C:/docs/harbor.yaml")]
    [InlineData("-broker:9092")]
    [InlineData("bro ker:9092")]
    public void A_Path_Or_A_Malformed_Entry_Is_Not_A_Broker(string target)
    {
        Assert.Null(SurgewaveConnection.TryParse(target));
    }

    [Fact]
    public void A_File_That_Exists_Is_Not_A_Broker_Even_When_Its_Name_Reads_As_A_Host()
    {
        var file = Path.Combine(Path.GetTempPath(), $"surgewave-path-{Guid.NewGuid():N}.yaml");
        File.WriteAllText(file, "asyncapi: 3.0.0");
        var cwd = Directory.GetCurrentDirectory();
        try
        {
            // Relative and bare: the shape `harbor.yaml` that would otherwise
            // pass as a host name.
            Assert.Null(SurgewaveConnection.TryParse(Path.GetRelativePath(cwd, file)));
            Assert.Null(SurgewaveConnection.TryParse(file));
        }
        finally
        {
            File.Delete(file);
        }
    }

    [Theory]
    [InlineData("broker:9092", "broker:9092")]
    [InlineData("broker", "broker:9092")]
    [InlineData("broker.example.com:19092", "broker.example.com:19092")]
    [InlineData("kafka_1:9092", "kafka_1:9092")]
    [InlineData("10.0.0.7:9092", "10.0.0.7:9092")]
    [InlineData("[::1]:9093", "[::1]:9093")]
    [InlineData("[::1]", "[::1]:9092")]
    [InlineData("surgewave://b1:9092, b2:9093/", "b1:9092,b2:9093")]
    [InlineData("  broker:9092  ", "broker:9092")]
    // A Kafka cluster reached through the Surgewave client's Kafka wire.
    [InlineData("surgewave://kafka-1:9092,kafka-2:9092?protocol=kafka", "kafka-1:9092,kafka-2:9092")]
    [InlineData("kafka-1.prod.internal:9093", "kafka-1.prod.internal:9093")]
    public void A_Real_Address_Still_Parses(string target, string bootstrap)
    {
        var endpoint = SurgewaveConnection.TryParse(target);
        Assert.NotNull(endpoint);
        Assert.Equal(bootstrap, endpoint.Value.BootstrapServers);
    }

    [Fact]
    public void A_Kafka_Cluster_Keeps_The_Kafka_Wire()
    {
        var endpoint = SurgewaveConnection.TryParse("surgewave://kafka-1:9092?protocol=kafka&schema-registry=http://sr:8081");
        Assert.NotNull(endpoint);
        Assert.Equal(Kuestenlogik.Surgewave.Client.Abstractions.ProtocolType.Kafka, endpoint.Value.Protocol);
        Assert.Equal("http://sr:8081", endpoint.Value.SchemaRegistryUrl);
    }

    [Fact]
    public async Task Discovery_Of_A_Windows_Path_Lists_No_Broker()
    {
        var services = await new BowireSurgewaveProtocol().DiscoverAsync(
            "C:/docs/harbor.asyncapi.yaml", false, TestContext.Current.CancellationToken);
        Assert.Empty(services);
    }
}
