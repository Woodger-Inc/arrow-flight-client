import { describe, test } from 'node:test';
import { strict as assert } from 'node:assert';
import {
  Decimal,
  makeData,
  Message,
  RecordBatch,
  RecordBatchReader,
  Table,
  tableFromArrays,
  tableFromIPC
} from 'apache-arrow';
import type { Float64 } from 'apache-arrow';
import { decodeFlightData, encodeFlightData, FlightProtocolError } from './ipc';
import { encodeDescriptor } from './protocol';
import { pathDescriptor } from './types';
import type { FlightData } from '../generated/Flight';

describe('Flight IPC adapter', () => {
  test('rejects incompatible decimal scales, precisions and widths before sending the batch', async () => {
    const batch = (type: Decimal) => new RecordBatch({
      price: makeData({ type, length: 1, data: new Uint32Array(type.bitWidth / 32) })
    });
    const first = batch(new Decimal(2, 10, 128));
    const descriptor = encodeDescriptor(pathDescriptor('prices'));

    for (const type of [new Decimal(3, 10, 128), new Decimal(2, 11, 128), new Decimal(2, 10, 256)]) {
      const second = batch(type);

      for (const source of [
        [first, second],
        [new RecordBatch({ item: first.data }), new RecordBatch({ item: second.data })]
      ]) {
        let sent = 0;

        await assert.rejects(async () => {
          for await (const message of encodeFlightData(descriptor, source)) {
            if (Message.decode(message.dataHeader).isRecordBatch()) {
              sent++;
            }
          }
        }, FlightProtocolError);
        assert.strictEqual(sent, 1);
      }
    }
  });

  test('round-trips schema and batches through FlightData framing', async () => {
    const expected = tableFromArrays({ id: [1, 2], active: [true, false] });
    const messages: FlightData[] = [];

    for await (const message of encodeFlightData(
      encodeDescriptor(pathDescriptor('example')),
      expected
    )) {
      messages.push(message);
    }

    assert.ok(Message.decode(messages[0]?.dataHeader ?? []).isSchema());
    assert.ok(messages.some(({ dataHeader }) => (
      Message.decode(dataHeader).isRecordBatch()
    )));
    assert.ok(messages.every(({ dataHeader }) => dataHeader.byteLength !== 0));

    const reader = await RecordBatchReader.from(
      decodeFlightData(asAsync(messages), () => undefined)
    );
    const batches = [];

    for await (const batch of reader) {
      batches.push(batch);
    }

    const actual = new Table(reader.schema, batches);
    assert.deepStrictEqual(actual.toArray(), expected.toArray());
  });

  test('encodes tables from the Arrow ESM entry point', async () => {
    const arrowEsm = await import('apache-arrow');
    const source = arrowEsm.tableFromArrays({ id: [1, 2], name: ['one', 'two'] });
    const messages = encodeFlightData(encodeDescriptor(pathDescriptor('esm')), source);
    const table = await tableFromIPC(decodeFlightData(messages, () => undefined));

    assert.notStrictEqual(arrowEsm.Table, Table);
    assert.deepStrictEqual(table.getChild('name')?.toArray(), ['one', 'two']);
    assert.deepStrictEqual(Array.from(table.getChild('id') ?? []), [1, 2]);
  });

  test('preserves the supplied schema when batches use both Arrow entry points', async () => {
    const arrowEsm = await import('apache-arrow');
    const commonTable = tableFromArrays({ id: [1, 2] });
    const esmTable = arrowEsm.tableFromArrays({ id: [3, 4] });
    commonTable.schema.metadata.set('source', 'test');
    const messages = encodeFlightData(
      encodeDescriptor(pathDescriptor('mixed')),
      asAsync([...esmTable.batches, ...commonTable.batches]),
      { schema: commonTable.schema }
    );
    const table = await tableFromIPC(decodeFlightData(messages, () => undefined));

    assert.strictEqual(table.schema.metadata.get('source'), 'test');
    assert.deepStrictEqual(table.batches.map(({ numRows }) => numRows), [2, 2]);
    assert.deepStrictEqual(Array.from(table.getChild('id') ?? []), [3, 4, 1, 2]);
  });

  test('rejects a body whose size differs from its IPC header', async () => {
    const table = tableFromArrays({ id: [1] });
    const messages: FlightData[] = [];

    for await (const message of encodeFlightData(
      encodeDescriptor(pathDescriptor('example')),
      table
    )) {
      messages.push(message);
    }

    const batch = messages.find(({ dataHeader }) => (
      Message.decode(dataHeader).isRecordBatch()
    ));
    assert.ok(batch);
    batch.dataBody = Buffer.alloc(0);

    await assert.rejects(
      async () => {
        for await (const unused of decodeFlightData(asAsync(messages), () => undefined)) {
          void unused;
        }
      },
      FlightProtocolError
    );
  });

  test('streams multiple dictionary batches under one schema', async () => {
    const table = tableFromArrays({ name: ['one', 'two'] });
    const batch = table.batches[0];

    assert.ok(batch);
    const firstBatch = batch.slice(0, 1);
    const secondBatch = batch.slice(1, 2);

    const messages: FlightData[] = [];

    for await (const message of encodeFlightData(
      encodeDescriptor(pathDescriptor('example')),
      asAsync([firstBatch, secondBatch])
    )) {
      messages.push(message);
    }

    const schemaCount = messages.filter(({ dataHeader }) => (
      Message.decode(dataHeader).isSchema()
    )).length;
    const batchCount = messages.filter(({ dataHeader }) => (
      Message.decode(dataHeader).isRecordBatch()
    )).length;

    assert.strictEqual(schemaCount, 1);
    assert.strictEqual(batchCount, 2);
    assert.ok(messages.slice(1).every(({ flightDescriptor }) => !flightDescriptor));

    const reader = await RecordBatchReader.from(
      decodeFlightData(asAsync(messages), () => undefined)
    );
    const batches = [];

    for await (const batch of reader) {
      batches.push(batch);
    }

    const actual = new Table(reader.schema, batches);
    assert.deepStrictEqual(actual.getChild('name')?.toArray(), ['one', 'two']);
  });

  test('keeps record batch boundaries when streaming a Table', async () => {
    const source = tableFromArrays({ id: [1, 2] });
    const batch = source.batches[0];

    assert.ok(batch);
    const table = new Table(source.schema, [
      batch.slice(0, 1),
      batch.slice(1, 2)
    ]);
    const messages: FlightData[] = [];

    for await (const message of encodeFlightData(
      encodeDescriptor(pathDescriptor('table')),
      table
    )) {
      messages.push(message);
    }

    const reader = await RecordBatchReader.from<{ id: Float64 }>(
      decodeFlightData(asAsync(messages), () => undefined)
    );
    const batches = [];

    for await (const decodedBatch of reader) {
      batches.push(decodedBatch);
    }

    assert.deepStrictEqual(batches.map(({ numRows }) => numRows), [1, 1]);
    assert.deepStrictEqual(
      batches.map((decodedBatch) => Array.from(decodedBatch.getChild('id') ?? [])),
      [[1], [2]]
    );
  });

  test('writes application metadata separately after the schema', async () => {
    const table = tableFromArrays({ id: [1] });
    const messages: FlightData[] = [];

    for await (const message of encodeFlightData(
      encodeDescriptor(pathDescriptor('metadata')),
      table,
      { appMetadata: Buffer.from('manifest') }
    )) {
      messages.push(message);
    }

    const schemaMessage = messages[0];
    const metadataMessage = messages[1];

    assert.ok(schemaMessage);
    assert.ok(metadataMessage);
    assert.ok(Message.decode(schemaMessage.dataHeader).isSchema());
    assert.deepStrictEqual(schemaMessage.flightDescriptor?.path, ['metadata']);
    assert.strictEqual(schemaMessage.appMetadata.byteLength, 0);
    assert.strictEqual(metadataMessage.flightDescriptor, undefined);
    assert.strictEqual(metadataMessage.dataHeader.byteLength, 0);
    assert.strictEqual(metadataMessage.dataBody.byteLength, 0);
    assert.strictEqual(metadataMessage.appMetadata.toString(), 'manifest');
    assert.ok(messages.slice(2).some(({ dataHeader }) => (
      Message.decode(dataHeader).isRecordBatch()
    )));
  });

  test('writes an Arrow ESM schema for an empty iterable', async () => {
    const arrowEsm = await import('apache-arrow');
    const table = arrowEsm.tableFromArrays({ id: [1] });
    const messages: FlightData[] = [];

    for await (const message of encodeFlightData(
      encodeDescriptor(pathDescriptor('empty')),
      asAsync([]),
      { schema: table.schema }
    )) {
      messages.push(message);
    }

    assert.strictEqual(messages.length, 1);
    assert.ok(Message.decode(messages[0]?.dataHeader ?? []).isSchema());
  });

  test('writes application metadata for an empty iterable', async () => {
    const table = tableFromArrays({ id: [1] });
    const messages: FlightData[] = [];

    for await (const message of encodeFlightData(
      encodeDescriptor(pathDescriptor('empty')),
      asAsync([]),
      {
        schema: table.schema,
        appMetadata: Buffer.from('empty-manifest')
      }
    )) {
      messages.push(message);
    }

    assert.strictEqual(messages.length, 2);
    assert.ok(Message.decode(messages[0]?.dataHeader ?? []).isSchema());
    assert.strictEqual(messages[1]?.dataHeader.byteLength, 0);
    assert.strictEqual(messages[1]?.dataBody.byteLength, 0);
    assert.strictEqual(
      messages[1]?.appMetadata.toString(),
      'empty-manifest'
    );
  });

  test('does not write an empty metadata-only message', async () => {
    const table = tableFromArrays({ id: [1] });
    const messages: FlightData[] = [];

    for await (const message of encodeFlightData(
      encodeDescriptor(pathDescriptor('empty-metadata')),
      table,
      { appMetadata: new Uint8Array(0) }
    )) {
      messages.push(message);
    }

    assert.ok(messages.every(({ dataHeader }) => dataHeader.byteLength !== 0));
  });
});

async function* asAsync<T>(values: Iterable<T>): AsyncIterable<T> {
  yield* values;
}
