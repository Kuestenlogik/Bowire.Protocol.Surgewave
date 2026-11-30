// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

namespace Kuestenlogik.Bowire.Protocol.Surgewave;

/// <summary>
/// How a Surgewave call is entered by hand (#87, Kuestenlogik/Bowire#995):
/// the topic as the service and <c>produce</c> or <c>consume</c> as the
/// method, the same shape as the Kafka plugin. Discovery lists no topics
/// of the broker, so this form is how a user reaches one.
/// </summary>
/// <remarks>
/// <c>key</c> and <c>partition</c> go into the call's metadata, which is
/// where <see cref="BowireSurgewaveProtocol.InvokeAsync"/> reads them; the
/// rest of the metadata goes out as record headers (#86).
/// </remarks>
internal static class SurgewaveManualEntry
{
    public static readonly BowireManualEntryForm Form = new(
    [
        new BowireManualCallKind("produce", "Produce", "Unary")
        {
            Service = "{topic}",
            Method = BowireSurgewaveProtocol.ProduceMethodName,
            Description = "Send one record to the topic.",
            BodyExample = "{\"orderId\": 42}",
        },
        new BowireManualCallKind("consume", "Consume", "ServerStreaming")
        {
            Service = "{topic}",
            Method = BowireSurgewaveProtocol.ConsumeMethodName,
            Description = "Follow the records arriving on the topic.",
        },
    ])
    {
        UrlPlaceholder = "surgewave://localhost:9092",
        Fields =
        [
            new BowireManualField("topic", "Topic", BowireManualFieldPlacement.Template)
            {
                Required = true,
                Placeholder = "orders",
            },
            new BowireManualField("key", "Key", BowireManualFieldPlacement.Metadata)
            {
                Placeholder = "order-42",
                Description = "Empty: the record has no key.",
                CallKinds = ["produce"],
            },
            new BowireManualField("partition", "Partition", BowireManualFieldPlacement.Metadata)
            {
                Type = "number",
                Placeholder = "0",
                Description = "Empty: the producer's partitioner picks one.",
                CallKinds = ["produce"],
            },
        ],
    };
}
