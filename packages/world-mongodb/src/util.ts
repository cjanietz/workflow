import type { Binary } from 'mongodb';

export function compact<T extends Record<string, unknown>>(obj: T): T {
  const result: Record<string, unknown> = {};
  for (const key of Object.keys(obj)) {
    const value = obj[key];
    if (value !== null) {
      result[key] = value;
    }
  }
  return result as T;
}

export function map<T, R>(
  value: T | null | undefined,
  fn: (input: T) => R
): R | undefined {
  return value == null ? undefined : fn(value);
}

export function inferDatabaseName(uri: string): string | undefined {
  const match = uri.match(/^[\w+]+:\/\/[^/]+\/([^?]+)/);
  if (!match) {
    return undefined;
  }
  const candidate = match[1];
  return candidate && candidate !== ''
    ? decodeURIComponent(candidate)
    : undefined;
}

export function getChunkBytes(
  value: Uint8Array | Buffer | Binary | null | undefined
): Uint8Array {
  if (!value) {
    return new Uint8Array();
  }
  if (value instanceof Uint8Array) {
    return value;
  }
  if (typeof Buffer !== 'undefined' && Buffer.isBuffer(value)) {
    return new Uint8Array(value);
  }
  if (typeof value === 'object' && 'buffer' in value) {
    const binary = value as Binary;
    return new Uint8Array(binary.buffer);
  }
  return new Uint8Array();
}
