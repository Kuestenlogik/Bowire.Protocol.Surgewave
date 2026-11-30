# Bowire.Protocol.Surgewave — Roadmap

## Shipped

- **v0.1 — Initial client-based plugin**. `surgewave://host:port` URLs connect via `Kuestenlogik.Surgewave.Client.SurgewaveClient`. `consume` / `produce` methods per topic with the same JSON envelope shape as `Bowire.Protocol.Kafka` so recordings round-trip between the two by swapping the step's `protocol` string. `SurgewaveMockEmitter` re-publishes recorded traffic on the broker for mock-server replay.
- **Embedded broker-observability hook (plugin side)**. `surgewave://embedded` URLs route past the TCP client and resolve `Kuestenlogik.Surgewave.Core.Observability.ISurgewaveBrokerObservability` from the host DI container. Discovery surfaces a synthetic `BrokerTap` service whose `consume` method streams every `SurgewaveBrokerEvent` (Produced / Consumed / Rejected / Rebalanced) as a superset of the normal consume envelope — adds `event` kind, `principal`, `reason`, `consumers[]`. Pairs with the Surgewave-side `SurgewaveBrokerObservability` service, which now publishes all four event kinds: Produced + Rejected from `DataApiHandler.HandleProduceAsync`, Consumed from `HandleFetchAsync` (one event per non-empty partition fetch), and Rebalanced from `ConsumerGroupCoordinator.HandleSyncGroup` (one event per rebalance, carrying the group id in `Consumers`).
- **Schema-registry-aware payload decoding (Kafka-wire mode)**. When the URL carries `?schema-registry=…` and consumed messages are framed in the Confluent wire format (`0x00` magic byte + 4-byte big-endian schema id + body), `BowireSurgewaveProtocol` decodes Avro on the fly via the `KafkaSchemaRegistry` + `AvroValueToJson` helpers. The envelope's `value` field then carries the JSON projection plus an `encoding: "avro"` tag. JSON-Schema-registered bodies decode the same way but are returned as raw text without an `encoding` tag (v0 limitation — Protobuf payloads still hit the base64 fallback). Schemaless topics, plain UTF-8, and opaque binary keep the original fallback path.
- **Hand-entry form (#87)**. `BowireSurgewaveProtocol` implements `IBowireManualEntry`: call kinds `produce` (Unary) and `consume` (ServerStreaming), both with `{topic}` as the service, and the fields `topic`, `key` and `partition`. Compose renders a form for the plugin, and the freeform form offers only its two method types.
- **Typed produce through the Schema Registry, Avro and JSON Schema (#85)**. Produce encodes the value and key with the `<topic>-value` / `<topic>-key` subject's schema in the registry's wire format; consume decodes key and value back to the same JSON and tags `encoding` with the real schema kind (#96). Discovery lists the registry's topics and describes the produce input from the value schema. A consumed Avro decimal no longer overflows the stack (#99). Protobuf (#97) and checking a JSON Schema produce against its rules (#98) follow.

## Planned

### Topic discovery via admin metadata

Currently the plugin surfaces a synthetic `Cluster` service but doesn't enumerate topics — the `Kuestenlogik.Surgewave.Client` SDK doesn't yet expose a `GetMetadata` equivalent to Confluent's `IAdminClient.GetMetadata`. Once that lands upstream, discovery populates topics the same way the Kafka plugin does.

### Protobuf through the Schema Registry (#97)

Avro and JSON Schema produce typed and decode on consume. Protobuf subjects are refused on produce and still fall back to base64 on consume; #97 adds the `.proto` parsing, the message indexes of the wire format, and both directions.
