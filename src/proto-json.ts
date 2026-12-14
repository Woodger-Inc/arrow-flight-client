/** Shared by the generated Flight and Timestamp JSON codecs. */
export function parseJsonInteger(
  value: unknown,
  kind: 'int64' | 'uint64' | 'nanos' = 'int64'
): number {
  if (typeof value === 'string') {
    // Check the decimal digits before Number can round a fraction or underflow to zero.
    const match = /^-?(\d+)(?:\.(\d+))?(?:[eE]([+-]?\d+))?$/.exec(value);

    if (!match) {
      throw new TypeError('Expected a decimal integer');
    }

    const fraction = match[2] ?? '';
    const places = fraction.length - Number(match[3] ?? 0);

    if (places > 0 && /[1-9]/.test((match[1] + fraction).slice(-places))) {
      throw new RangeError('Expected an integer without a fractional part');
    }
  }
  else if (typeof value !== 'number') {
    throw new TypeError('Expected an integer or a decimal string');
  }

  const number = Number(value);

  if (!Number.isSafeInteger(number)) {
    throw new RangeError('Expected an integer between Number.MIN_SAFE_INTEGER and Number.MAX_SAFE_INTEGER');
  }
  if (kind !== 'int64' && number < 0) {
    throw new RangeError('Expected a non-negative integer');
  }
  if (kind === 'nanos' && number >= 1_000_000_000) {
    throw new RangeError('Timestamp nanos must be below 1000000000');
  }

  return number;
}
