// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Net;
using System.Text.Json;
using Kuestenlogik.Bowire.ManualEntry;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Bowire.Protocol.Surgewave.Tests;

/// <summary>
/// #87 — the hand-entry form, as a Bowire host serves it. The host does not
/// serve a form it finds wrong, so being listed is the proof that the form
/// passes the host's own check.
/// </summary>
public sealed class SurgewaveManualEntryTests : IAsyncLifetime
{
    private WebApplication _app = null!;
    private HttpClient _http = null!;

    public async ValueTask InitializeAsync()
    {
        // The endpoint contribution and the protocol scan read loaded assemblies.
        _ = typeof(BowireManualEntryEndpointContribution).Assembly;
        _ = typeof(BowireSurgewaveProtocol).Assembly;
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(o => o.Listen(IPAddress.Loopback, 0));
        builder.Services.AddBowire();
        _app = builder.Build();
        _app.MapBowire("bowire");
        await _app.StartAsync(TestContext.Current.CancellationToken);
        _http = new HttpClient { BaseAddress = new Uri(_app.Urls.First()) };
    }

    public async ValueTask DisposeAsync()
    {
        _http.Dispose();
        await _app.DisposeAsync();
    }

    private async Task<JsonElement> SurgewaveForm()
    {
        using var response = await _http.GetAsync(
            new Uri("/bowire/api/v1/manual-entry-forms?pageSize=200", UriKind.Relative),
            TestContext.Current.CancellationToken);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        using var json = JsonDocument.Parse(await response.Content.ReadAsStringAsync(TestContext.Current.CancellationToken));
        var form = json.RootElement.GetProperty("forms").EnumerateArray()
            .Where(f => f.GetProperty("protocol").GetString() == "surgewave")
            .Select(f => f.Clone())
            .ToList();
        Assert.True(form.Count == 1, "the Surgewave form was not served: the host found it wrong");
        return form[0];
    }

    [Fact]
    public async Task Produce_And_Consume_Are_Offered_With_Their_Method_Types()
    {
        var form = await SurgewaveForm();

        var kinds = form.GetProperty("callKinds").EnumerateArray()
            .Select(k => $"{k.GetProperty("id").GetString()}:{k.GetProperty("methodType").GetString()}");
        Assert.Equal("produce:Unary,consume:ServerStreaming", string.Join(",", kinds));

        foreach (var kind in form.GetProperty("callKinds").EnumerateArray())
        {
            Assert.Equal("{topic}", kind.GetProperty("service").GetString());
            Assert.Equal(kind.GetProperty("id").GetString(), kind.GetProperty("method").GetString());
        }
    }

    [Fact]
    public async Task Topic_Feeds_The_Template_And_Key_And_Partition_Belong_To_Produce()
    {
        var fields = (await SurgewaveForm()).GetProperty("fields").EnumerateArray()
            .ToDictionary(f => f.GetProperty("key").GetString()!, f => f.Clone());

        Assert.Equal(["topic", "key", "partition"], fields.Keys);
        Assert.EndsWith("TEMPLATE", fields["topic"].GetProperty("placement").GetString(), StringComparison.Ordinal);
        Assert.True(fields["topic"].GetProperty("required").GetBoolean());
        foreach (var key in new[] { "key", "partition" })
        {
            Assert.EndsWith("METADATA", fields[key].GetProperty("placement").GetString(), StringComparison.Ordinal);
            Assert.Equal(["produce"], fields[key].GetProperty("callKinds").EnumerateArray().Select(k => k.GetString()));
        }
        Assert.Equal("number", fields["partition"].GetProperty("type").GetString());
    }

    [Fact]
    public async Task The_Produce_Body_Example_Is_Json()
    {
        var produce = (await SurgewaveForm()).GetProperty("callKinds").EnumerateArray()
            .Single(k => k.GetProperty("id").GetString() == "produce");
        using var _ = JsonDocument.Parse(produce.GetProperty("bodyExample").GetString()!);
    }
}
