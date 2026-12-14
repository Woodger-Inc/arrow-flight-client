/**
 * The Flight IPC adapter translates between Arrow IPC streams and FlightData messages.
 *
 * Allowed here:
 * - separating IPC message metadata from record data for DoPut;
 * - restoring encapsulated IPC framing for DoGet;
 * - validating message body lengths and stream schemas.
 *
 * This file must not create gRPC channels or expose generated types publicly.
 */

import * as arrow from 'apache-arrow';
import type { Message, Schema, Table } from 'apache-arrow';
import type {
  FlightData,
  FlightDescriptor as ProtocolFlightDescriptor
} from '../generated/Flight';
import type { FlightDataSource } from './types';

export class FlightProtocolError extends Error {
  override readonly name = 'FlightProtocolError';
}

export interface FlightIpcEvent {
  readonly type: 'batch' | 'metadata'
  readonly appMetadata?: Uint8Array
}

export interface EncodeFlightDataOptions {
  readonly schema?: Schema
  readonly appMetadata?: Uint8Array
}

export async function* encodeFlightData(
  descriptor: ProtocolFlightDescriptor,
  source: FlightDataSource,
  options: EncodeFlightDataOptions = {}
): AsyncIterable<FlightData> {
  let messageIndex = 0;
  let appMetadataSent = false;

  const emitIpc = function* (
    ipc: Uint8Array,
    includeSchema: boolean
  ): Iterable<FlightData> {
    const reader = new arrow.MessageReader(ipc);
    let message = reader.readMessage();

    while (message) {
      const body = reader.readMessageBody(message.bodyLength);

      if (includeSchema || !message.isSchema()) {
        // Flight identifies a DoPut stream with a descriptor only on its first message.
        const firstMessage = messageIndex === 0;

        yield {
          flightDescriptor: firstMessage ? descriptor : undefined,
          // MessageReader removes stream framing; Flight expects the raw flatbuffer here.
          dataHeader: Buffer.from(arrow.Message.encode(message)),
          appMetadata: Buffer.alloc(0),
          dataBody: Buffer.from(
            body.buffer,
            body.byteOffset,
            body.byteLength
          )
        };
        messageIndex++;

        if (
          message.isSchema() &&
          options.appMetadata !== undefined &&
          options.appMetadata.byteLength !== 0 &&
          !appMetadataSent
        ) {
          // Arrow C++/PyArrow consumes the schema while opening its IPC reader,
          // so send metadata separately, including when no batches follow.
          yield {
            flightDescriptor: undefined,
            dataHeader: Buffer.alloc(0),
            appMetadata: Buffer.from(options.appMetadata),
            dataBody: Buffer.alloc(0)
          };
          messageIndex++;
          appMetadataSent = true;
        }
      }

      message = reader.readMessage();
    }
  };

  let esmArrow: typeof arrow | undefined;
  let table: Table | undefined;

  if (source instanceof arrow.Table) {
    table = source;
  }
  else if ('batches' in source) {
    esmArrow = await import('apache-arrow');

    if (source instanceof esmArrow.Table) {
      table = source;
    }
  }

  const batches = table?.batches ?? source;
  let schema = table?.schema ?? options.schema;
  let convertedSchema: Schema | undefined;
  let batchCount = 0;

  const runtimeForSchema = async (value: Schema) => {
    const runtime = hasPrototype(value, arrow.Schema.prototype)
      ? arrow
      : (esmArrow ??= await import('apache-arrow'));

    if (!hasPrototype(value, runtime.Schema.prototype)) {
      throw new TypeError('DoPut requires a schema from the installed apache-arrow package');
    }

    return runtime;
  };

  for await (const batch of batches) {
    // Arrow can recognize objects from either module format with instanceof,
    // but its IPC writer needs the runtime that created the batch.
    let runtime = arrow;

    if (!hasPrototype(batch, runtime.RecordBatch.prototype)) {
      runtime = esmArrow ??= await import('apache-arrow');

      if (!hasPrototype(batch, runtime.RecordBatch.prototype)) {
        throw new TypeError('DoPut sources must contain Arrow RecordBatch values');
      }
    }

    schema ??= batch.schema;
    let writerSchema = schema;

    if (!hasPrototype(schema, runtime.Schema.prototype)) {
      if (!convertedSchema) {
        const schemaRuntime = await runtimeForSchema(schema);
        const ipc = schemaRuntime.tableToIPC(new schemaRuntime.Table(schema, []), 'stream');
        const decodedSchema = new runtime.MessageReader(ipc).readSchema(true);

        if (!decodedSchema) {
          throw new FlightProtocolError('Could not convert the DoPut schema between Arrow runtimes');
        }

        convertedSchema = decodedSchema;
      }

      writerSchema = convertedSchema;
    }

    const usesBatchSchema = writerSchema === batch.schema;

    if (!usesBatchSchema && (
      !runtime.util.compareSchemas(writerSchema, batch.schema) ||
      !matchingDecimals(writerSchema.fields, batch.schema.fields)
    )) {
      throw new FlightProtocolError('All DoPut record batches must use the same schema');
    }

    const firstBatch = batchCount === 0;

    if (firstBatch && !usesBatchSchema) {
      // Emit the supplied schema separately so Arrow can write each batch
      // with the schema and data type constructors it was created with.
      const schemaTable = new runtime.Table(writerSchema, []);
      yield* emitIpc(runtime.tableToIPC(schemaTable, 'stream'), true);
    }

    // Arrow JS exposes an IPC stream writer, but not a public Flight payload
    // encoder. Encode one batch at a time and omit repeated schema messages so
    // iterable uploads remain incremental.
    const batchTable = new runtime.Table(batch.schema, [batch]);
    yield* emitIpc(runtime.tableToIPC(batchTable, 'stream'), firstBatch && usesBatchSchema);
    batchCount++;
  }

  if (batchCount === 0) {
    if (!schema) {
      throw new FlightProtocolError(
        'An empty DoPut iterable requires FlightPutOptions.schema'
      );
    }

    const runtime = await runtimeForSchema(schema);
    yield* emitIpc(runtime.tableToIPC(new runtime.Table(schema, []), 'stream'), true);
  }
}

// Arrow JS 21 compares Decimal constructors without checking their parameters.
// Flight sends only the first schema, so a scale mismatch changes the value.
function matchingDecimals(
  left: readonly { type: arrow.DataType }[],
  right: readonly { type: arrow.DataType }[]
): boolean {
  return left.every(({ type }, index) => {
    const other = right[index];
    return other !== undefined && matchingDecimalTypes(type, other.type);
  });
}

function matchingDecimalTypes(left: arrow.DataType, right: arrow.DataType): boolean {
  if (left === right) {
    return true;
  }
  if (arrow.DataType.isDecimal(left)) {
    return arrow.DataType.isDecimal(right)
      && left.scale === right.scale
      && left.precision === right.precision
      && left.bitWidth === right.bitWidth;
  }
  if (arrow.DataType.isDictionary(left)) {
    return arrow.DataType.isDictionary(right)
      && matchingDecimalTypes(left.dictionary as arrow.DataType, right.dictionary as arrow.DataType);
  }

  return !left.children?.length || matchingDecimals(left.children, right.children);
}

function hasPrototype<T extends object>(value: unknown, prototype: T): value is T {
  return typeof value === 'object'
    && value !== null
    && Object.prototype.isPrototypeOf.call(prototype, value);
}

export async function* decodeFlightData(
  source: AsyncIterable<FlightData>,
  onEvent: (event: FlightIpcEvent) => void | Promise<void>
): AsyncIterable<Uint8Array> {
  let schemaSeen = false;

  for await (const message of source) {
    const ipcMessage = decodeFlightIpcMessage(message);

    if (!ipcMessage) {
      if (message.appMetadata.byteLength !== 0) {
        // Let Arrow's byte-stream look-ahead finish the preceding batch before
        // waiting for the consumer to accept this metadata-only message.
        yield Buffer.alloc(0);
        await onEvent({
          type: 'metadata',
          appMetadata: Uint8Array.from(message.appMetadata)
        });
      }

      continue;
    }

    if (ipcMessage.isSchema()) {
      if (schemaSeen) {
        throw new FlightProtocolError('The Flight response contains a second Arrow schema');
      }
      schemaSeen = true;
    }

    const appMetadata = message.appMetadata.byteLength === 0
      ? undefined
      : Uint8Array.from(message.appMetadata);

    if (ipcMessage.isRecordBatch()) {
      await onEvent({ type: 'batch', ...(appMetadata ? { appMetadata } : {}) });
    }
    else if (appMetadata) {
      yield Buffer.alloc(0);
      await onEvent({ type: 'metadata', appMetadata });
    }

    yield encapsulateMessage(message.dataHeader);

    if (message.dataBody.byteLength !== 0) {
      yield message.dataBody;
    }
  }
}

export function decodeFlightIpcMessage(
  message: FlightData
): Message | undefined {
  if (message.dataHeader.byteLength === 0) {
    if (message.dataBody.byteLength !== 0) {
      throw new FlightProtocolError(
        'FlightData contains a data body without an IPC message header'
      );
    }

    return undefined;
  }

  const ipcMessage = arrow.Message.decode(message.dataHeader);

  if (ipcMessage.bodyLength !== message.dataBody.byteLength) {
    throw new FlightProtocolError(
      `FlightData body length ${message.dataBody.byteLength} does not match ` +
      `the IPC header length ${ipcMessage.bodyLength}`
    );
  }

  return ipcMessage;
}

function encapsulateMessage(dataHeader: Uint8Array): Uint8Array {
  // Flight removes the IPC continuation prefix and metadata length. Arrow's
  // stream reader requires both fields and metadata padded to 8-byte alignment.
  const paddingLength = (8 - dataHeader.byteLength % 8) % 8;
  const result = Buffer.alloc(8 + dataHeader.byteLength + paddingLength);

  result.writeInt32LE(-1, 0);
  result.writeInt32LE(dataHeader.byteLength + paddingLength, 4);
  Buffer.from(dataHeader).copy(result, 8);

  return result;
}
