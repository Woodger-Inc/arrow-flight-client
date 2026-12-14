# Public API Design

> Type: Design. This document records the boundary and stability decisions for the Node.js Arrow Flight client.

The package entrypoint map is defined by [`package.json`](../package.json). The root source surface and its curated low-level protocol namespace are [`src/index.ts`](https://github.com/Woodger-Inc/arrow-flight-client/blob/0.0.20/src/index.ts) and [`src/flight-protocol.ts`](https://github.com/Woodger-Inc/arrow-flight-client/blob/0.0.20/src/flight-protocol.ts). Observable stream behavior is protected by tests colocated with [`src/client/`](https://github.com/Woodger-Inc/arrow-flight-client/tree/0.0.20/src/client), while the wire contract remains [`contracts/Flight.proto`](../contracts/Flight.proto).

## API Boundary

The package root exposes project-owned descriptors, metadata values, response objects, and Arrow JS objects. Generated protobuf requirements such as enum members, empty `Buffer` fields, `dataHeader`, and `dataBody` are not part of the high-level calling convention.

Low-level protobuf contracts are intentionally grouped under the `flightProtocol` namespace instead of being flattened into the high-level surface. The namespace exports an explicit set of Flight messages, codecs, enums, the service definition, and the project-owned `FlightRawClient` type; generator helpers and server implementation types remain internal.

`FlightClient.raw` exposes that low-level client on the existing channel. This escape hatch is intended for Flight operations or application extensions that do not yet have a high-level wrapper.

Raw calls intentionally retain transport-level semantics. Their `FlightRawCallOptions` accept `flightProtocol.RawMetadata`, cancellation, and header/trailer callbacks, but do not apply the facade's deadline normalization or closed-client guard. `FlightServiceDefinition` remains available for custom construction with a compatible direct `nice-grpc` dependency.

## Low-Level Migration

The former `arrow-flight-client/raw` named imports move under the root namespace:

```ts
import { flightProtocol } from 'arrow-flight-client';

const message = flightProtocol.FlightData.create({ dataHeader, dataBody });
type RawClient = flightProtocol.FlightRawClient;
```

Generated nested names use curated aliases:

- `FlightDescriptor_DescriptorType` becomes `flightProtocol.FlightDescriptorType`;
- `CloseSessionResult_Status` becomes `flightProtocol.CloseSessionStatus`;
- `SessionOptionValue_StringListValue` becomes `flightProtocol.SessionOptionStringListValue`;
- `SetSessionOptionsResult_Error` becomes `flightProtocol.SetSessionOptionsError`;
- `SetSessionOptionsResult_ErrorValue` becomes `flightProtocol.SetSessionOptionsErrorValue`.

The former `FlightGrpcClient` alias and generated `FlightServiceClient` type both become `flightProtocol.FlightRawClient`. `flightProtocol.FlightProtocolInput<T>` provides the recursive request shape accepted by that client and the curated codecs. Generator helpers and server implementation types have no public replacement.

`apache-arrow@^21.1.0` is a required peer dependency. The application and client must resolve the same physical installation. `DoPut` supports inputs from both entry points of that installation and selects the IPC writer that matches each batch. Downloaded tables and record batches use the client's CommonJS entry point.

## Streaming Model

Flight response streams remain `AsyncIterable` values. `listFlights()`, `doPut()`, `doAction()`, and `listActions()` do not collect responses. `doGet()` returns a single-use `FlightStreamReader` so a record batch and its application metadata remain associated and metadata-only messages are not discarded. During iteration, metadata-only messages are read incrementally at the consumer's pace. `FlightStreamReader.cancel()` aborts an active `DoGet` and resolves after its stream resources are released. An in-progress read rejects with `AbortError`.

Collection is explicit: `getTable()` creates a complete Arrow `Table`, and `putTable()` collects all server `PutResult` messages.

## IPC Ownership

The client owns the conversion between Flight framing and Arrow IPC:

- every non-empty `FlightData.dataHeader` contains one raw Arrow IPC `Message` flatbuffer; metadata-only messages have empty `dataHeader` and `dataBody`;
- `FlightData.dataBody` contains only the corresponding Arrow body buffers;
- a `DoPut` descriptor is attached only to the first message;
- non-empty client application metadata is sent as a metadata-only message immediately after the `DoPut` schema so server readers can observe it even without data;
- a `DoGet` stream reconstructs encapsulated IPC framing before Arrow JS reads the schema, dictionary messages, and record batches;
- body lengths are validated before data reaches the Arrow reader.

Callers should not construct these fields when using the package root. The IPC adapter preserves caller-provided batch boundaries and does not split an oversized `RecordBatch` automatically.

## Lifecycle And Calls

`FlightClient` owns one gRPC channel. `close()` is idempotent, aborts active high-level calls with `AbortError`, and rejects new high-level calls after closure. This also cancels an opened `DoGet` whose reader has not started iteration. Client metadata applies to every call; per-call metadata replaces matching configured keys, and an empty value array removes a configured key for that call. High-level calls support an `AbortSignal` and an absolute `Date` deadline. Caller cancellation rejects with `AbortError`; high-level deadline expiry rejects with a nice-grpc `ClientError` whose code is `DEADLINE_EXCEEDED`.

`FlightCallOptions.onTrailer` exposes received trailing metadata, including for failed calls, as project-owned `FlightResponseMetadata`. Values are arrays of strings or copied `Uint8Array` values. Transport errors retain their existing `ClientError` type, `code`, and `details`. See the [error detail example](./guides/index.md#read-error-details) for accessing PyArrow `FlightError.extra_info` without decoding application payloads in the transport layer.

TLS uses platform roots by default and accepts custom roots plus an optional mutual-TLS identity. A private key and certificate chain form one identity and must be configured together.

`maxReceiveMessageLength` and `maxSendMessageLength` configure the corresponding gRPC message limits in bytes. A limit applies to each serialized `FlightData` message, not to the complete stream, so large logical payloads should use multiple bounded record batches with transport-envelope headroom.

## Current Scope

The high-level API covers discovery, `GetFlightInfo`, `PollFlightInfo`, `GetSchema`, `DoGet`, `DoPut`, and actions. Handshake flows and `DoExchange` require `FlightClient.raw`; callers of raw `DoExchange` also own Arrow IPC framing. Automatic endpoint location routing is not implemented. Transport failures remain nice-grpc errors; deadline expiry is explicitly reported with the `DEADLINE_EXCEEDED` status for high-level calls.
