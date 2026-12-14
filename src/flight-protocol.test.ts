import { strict as assert } from 'node:assert';
import { describe, test } from 'node:test';
import { BinaryReader } from '@bufbuild/protobuf/wire';
import * as flightProtocol from './flight-protocol';
import { Timestamp } from './generated/google/protobuf/timestamp';

describe('Flight protocol facade', () => {
  test('exposes the curated runtime values', () => {
    const publicValues = [
      'Action',
      'ActionType',
      'BasicAuth',
      'CancelFlightInfoRequest',
      'CancelFlightInfoResult',
      'CancelStatus',
      'CloseSessionRequest',
      'CloseSessionResult',
      'CloseSessionStatus',
      'Criteria',
      'Empty',
      'FlightData',
      'FlightDescriptor',
      'FlightDescriptorType',
      'FlightEndpoint',
      'FlightInfo',
      'FlightServiceDefinition',
      'GetSessionOptionsRequest',
      'GetSessionOptionsResult',
      'HandshakeRequest',
      'HandshakeResponse',
      'Location',
      'PollInfo',
      'PutResult',
      'RawMetadata',
      'RenewFlightEndpointRequest',
      'Result',
      'SchemaResult',
      'SessionOptionStringListValue',
      'SessionOptionValue',
      'SetSessionOptionsError',
      'SetSessionOptionsErrorValue',
      'SetSessionOptionsRequest',
      'SetSessionOptionsResult',
      'Ticket'
    ];

    assert.deepStrictEqual(Object.keys(flightProtocol).sort(), publicValues);
  });

  test('exports functional message codecs', () => {
    const request: flightProtocol.FlightProtocolInput<
      flightProtocol.HandshakeRequest
    > = {
      payload: Buffer.from('credentials')
    };
    const message = flightProtocol.HandshakeRequest.create(request);
    const encoded = flightProtocol.HandshakeRequest.encode(message).finish();
    const decoded = flightProtocol.HandshakeRequest.decode(encoded);

    assert.strictEqual(decoded.protocolVersion, 0);
    assert.strictEqual(decoded.payload.toString(), 'credentials');
  });

  test('preserves special session option keys across codecs', () => {
    const codec = flightProtocol.GetSessionOptionsResult;
    const json = JSON.parse('{"sessionOptions":{"__proto__":{"stringValue":"value"}}}') as unknown;
    const message = codec.fromJSON(json);
    const recreated = codec.create(message);
    const decoded = codec.decode(codec.encode(recreated).finish());

    assert.deepStrictEqual(Object.keys(message.sessionOptions), ['__proto__']);
    assert.strictEqual(message.sessionOptions['__proto__']?.stringValue, 'value');
    assert.strictEqual(Object.getPrototypeOf(message.sessionOptions), Object.prototype);
    assert.deepStrictEqual(decoded, message);
    assert.deepStrictEqual(codec.toJSON(decoded), json);
  });

  test('rejects out-of-range 64-bit integers in protobuf JSON', () => {
    const { SessionOptionValue, FlightInfo } = flightProtocol;

    assert.strictEqual(
      SessionOptionValue.fromJSON({ int64Value: '9007199254740991' }).int64Value,
      Number.MAX_SAFE_INTEGER
    );
    assert.throws(() => SessionOptionValue.fromJSON({ int64Value: '9007199254740993' }), /SAFE_INTEGER/);
    assert.throws(() => FlightInfo.fromJSON({ total_bytes: '-9007199254740993' }), /SAFE_INTEGER/);
  });

  test('validates integer syntax and signedness in protobuf JSON', () => {
    const { FlightInfo, HandshakeRequest, HandshakeResponse, SessionOptionValue } = flightProtocol;

    for (const value of [1.5, '1.5', 'abc', '', ' ', '0x10', true, [], NaN, '1e-400', '9007199254740990.9']) {
      assert.throws(() => FlightInfo.fromJSON({ totalRecords: value }));
      assert.throws(() => SessionOptionValue.fromJSON({ int64_value: value }));
      assert.throws(() => Timestamp.fromJSON({ seconds: value }));
    }

    assert.throws(() => HandshakeRequest.fromJSON({ protocol_version: '-1' }));
    assert.throws(() => HandshakeResponse.fromJSON({ protocolVersion: -1 }));
    assert.throws(() => Timestamp.fromJSON({ nanos: -1 }));
    assert.throws(() => Timestamp.fromJSON({ nanos: '1000000000' }));
    assert.strictEqual(FlightInfo.fromJSON({ total_records: '-1' }).totalRecords, -1);
    assert.strictEqual(FlightInfo.fromJSON({ totalBytes: '1.25e2' }).totalBytes, 125);
    assert.strictEqual(SessionOptionValue.fromJSON({ int64Value: '10e-1' }).int64Value, 1);
    assert.strictEqual(HandshakeRequest.fromJSON({ protocolVersion: '1.0' }).protocolVersion, 1);
  });

  test('encodes pre-epoch dates with non-negative timestamp nanos', () => {
    const { FlightEndpoint } = flightProtocol;
    const endpoint = FlightEndpoint.create({ expirationTime: new Date(-1) });
    const reader = new BinaryReader(FlightEndpoint.encode(endpoint).finish());

    assert.strictEqual(reader.uint32(), 26);
    assert.deepStrictEqual(Timestamp.decode(reader.bytes()), { seconds: -1, nanos: 999_000_000 });
  });

  test('accepts protocol field names when decoding JSON', () => {
    const message = flightProtocol.FlightData.fromJSON({
      data_header: Buffer.from('header').toString('base64'),
      app_metadata: Buffer.from('metadata').toString('base64'),
      data_body: Buffer.from('body').toString('base64')
    });

    assert.strictEqual(message.dataHeader.toString(), 'header');
    assert.strictEqual(message.appMetadata.toString(), 'metadata');
    assert.strictEqual(message.dataBody.toString(), 'body');
  });

  test('exports the raw metadata constructor', () => {
    const metadata = flightProtocol.RawMetadata({
      authorization: 'Bearer token'
    });

    assert.strictEqual(metadata.get('authorization'), 'Bearer token');
  });

  test('keeps raw client methods aligned with the service definition', () => {
    const rawClientMethods = {
      handshake: true,
      listFlights: true,
      getFlightInfo: true,
      pollFlightInfo: true,
      getSchema: true,
      doGet: true,
      doPut: true,
      doExchange: true,
      doAction: true,
      listActions: true
    } satisfies Record<keyof flightProtocol.FlightRawClient, true>;

    assert.deepStrictEqual(
      Object.keys(rawClientMethods).sort(),
      Object.keys(flightProtocol.FlightServiceDefinition.methods).sort()
    );
  });
});
