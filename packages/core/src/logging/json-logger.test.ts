import { describe, expect, test } from 'bun:test';

import { parseJsonLine as parseLine } from 'mud-framework-test-support';

import { JsonLogger, createJsonLogger } from './json-logger.ts';
import type { LogFields, LogLevel } from './types.ts';

interface Captured {
  lines: string[];
  logger: JsonLogger;
  parsed: () => Record<string, unknown>[];
}

function capture(
  options: {
    level?: 'debug' | 'info' | 'warn' | 'error';
    bindings?: LogFields;
  } = {},
): Captured {
  const lines: string[] = [];
  const logger = new JsonLogger({
    ...options,
    sink: (line) => {
      lines.push(line);
    },
  });
  return {
    lines,
    logger,
    parsed: () => lines.map((line) => parseLine(line)),
  };
}

describe('JsonLogger', () => {
  test('filters below the configured level', () => {
    const { logger, parsed } = capture({ level: 'warn' });

    logger.debug({ a: 1 }, 'debug');
    logger.info({ a: 2 }, 'info');
    logger.warn({ a: 3 }, 'warn');
    logger.error({ a: 4 }, 'error');

    expect(parsed().map((entry) => entry.level)).toEqual(['warn', 'error']);
  });

  test('defaults to info', () => {
    const { logger, parsed } = capture();

    logger.debug({}, 'hidden');
    logger.info({}, 'shown');

    expect(parsed()).toHaveLength(1);
    expect(parsed()[0]?.msg).toBe('shown');
  });

  test('writes one line of valid JSON per event with level, time and msg', () => {
    const { logger, lines, parsed } = capture();

    logger.info({}, 'hello');

    expect(lines).toHaveLength(1);
    expect(lines[0]).not.toContain('\n');
    const entry = parsed()[0];
    expect(entry).toMatchObject({ level: 'info', msg: 'hello' });
    expect(typeof entry?.time).toBe('string');
    expect(Number.isNaN(Date.parse(String(entry?.time)))).toBe(false);
  });

  test.each([
    ['root bindings', 'values'],
    ['child bindings', 'values'],
    ['call fields', 'values'],
    ['root bindings', 'undefined'],
    ['child bindings', 'undefined'],
    ['call fields', 'undefined'],
  ] as const)('protects the envelope from %s with %s', (source, kind) => {
    const metadata: LogFields =
      kind === 'values'
        ? {
            level: 'error',
            time: '2000-01-01T00:00:00.000Z',
            msg: 'overridden',
          }
        : { level: undefined, time: undefined, msg: undefined };
    const { logger, lines, parsed } = capture({
      bindings: source === 'root bindings' ? metadata : {},
    });
    const target =
      source === 'child bindings' ? logger.child(metadata) : logger;
    const before = Date.now();

    target.info(source === 'call fields' ? metadata : {}, 'original message');

    const after = Date.now();
    expect(lines).toHaveLength(1);
    const entry = parsed()[0];
    expect(entry).toEqual({
      level: 'info',
      time: expect.stringMatching(
        /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/,
      ),
      msg: 'original message',
    });
    const emittedAt = Date.parse(String(entry?.time));
    expect(emittedAt).toBeGreaterThanOrEqual(before);
    expect(emittedAt).toBeLessThanOrEqual(after);
  });

  test.each([
    ['root bindings', 'string'],
    ['child bindings', 'string'],
    ['call fields', 'string'],
    ['root bindings', 'object'],
    ['child bindings', 'object'],
    ['call fields', 'object'],
    ['root bindings', 'undefined'],
    ['child bindings', 'undefined'],
    ['call fields', 'undefined'],
  ] as const)('ignores root toJSON from %s returning %s', (source, kind) => {
    const replacement =
      kind === 'string'
        ? 'replaced'
        : kind === 'object'
          ? { replaced: true }
          : undefined;
    const metadata: LogFields = { event: 'kept', toJSON: () => replacement };
    const { logger, lines } = capture({
      bindings: source === 'root bindings' ? metadata : {},
    });
    const target =
      source === 'child bindings' ? logger.child(metadata) : logger;

    target.info(source === 'call fields' ? metadata : {}, 'original message');

    expect(lines).toHaveLength(1);
    expect(typeof lines[0]).toBe('string');
    const entry: unknown = JSON.parse(lines[0] ?? 'null');
    expect(entry).toEqual({
      level: 'info',
      time: expect.any(String),
      msg: 'original message',
      event: 'kept',
    });
  });

  test.each([
    ['root bindings', 'inherited'],
    ['child bindings', 'inherited'],
    ['call fields', 'inherited'],
    ['root bindings', 'non-enumerable'],
    ['child bindings', 'non-enumerable'],
    ['call fields', 'non-enumerable'],
  ] as const)('does not copy %s properties that are %s', (source, kind) => {
    const metadata: LogFields = { event: 'kept' };
    if (kind === 'inherited') {
      Object.setPrototypeOf(metadata, {
        toJSON: () => 'not copied',
        hidden: 'not copied',
      });
    } else {
      Object.defineProperties(metadata, {
        toJSON: { value: () => 'not copied', enumerable: false },
        hidden: { value: 'not copied', enumerable: false },
      });
    }
    const { logger, parsed } = capture({
      bindings: source === 'root bindings' ? metadata : {},
    });
    const target =
      source === 'child bindings' ? logger.child(metadata) : logger;

    target.info(source === 'call fields' ? metadata : {}, 'original message');

    expect(parsed()).toEqual([
      {
        level: 'info',
        time: expect.any(String),
        msg: 'original message',
        event: 'kept',
      },
    ]);
  });

  test('call fields override ordinary root and child metadata', () => {
    const { logger, parsed } = capture({
      bindings: {
        component: 'root',
        event: 'root',
        error: 'root',
        rootOnly: 1,
        removable: 'root',
        toJSON: () => 'replaced',
      },
    });
    const child = logger.child({
      component: 'child',
      event: 'child',
      error: 'child',
      childOnly: 2,
      removable: 'child',
      toJSON: 'child metadata',
    });

    child.info(
      {
        component: 'call',
        event: 'call',
        error: 'call',
        removable: undefined,
        toJSON: 'call metadata',
      },
      'merged',
    );

    expect(parsed()).toEqual([
      {
        level: 'info',
        time: expect.any(String),
        msg: 'merged',
        component: 'call',
        event: 'call',
        error: 'call',
        rootOnly: 1,
        childOnly: 2,
        toJSON: 'call metadata',
      },
    ]);
  });

  test('retains nested metadata serialization', () => {
    const { logger, parsed } = capture();

    logger.info({ payload: { toJSON: () => ({ id: 'converted' }) } }, 'nested');

    expect(parsed()[0]).toMatchObject({
      level: 'info',
      msg: 'nested',
      payload: { id: 'converted' },
    });
  });

  test('merges bindings with call fields, call fields winning', () => {
    const { logger, parsed } = capture({ bindings: { a: 1, b: 2 } });

    logger.info({ b: 3, c: 4 }, 'merged');

    expect(parsed()[0]).toMatchObject({ a: 1, b: 3, c: 4 });
  });

  test('child inherits parent bindings and lets its own override them', () => {
    const { logger, parsed } = capture({ bindings: { a: 1, b: 2 } });

    const child = logger.child({ b: 9, c: 3 });
    child.info({}, 'from child');
    logger.info({}, 'from parent');

    expect(parsed()[0]).toMatchObject({ a: 1, b: 9, c: 3 });
    expect(parsed()[1]).toMatchObject({ a: 1, b: 2 });
    expect(parsed()[1]?.c).toBeUndefined();
  });

  test('child keeps the parent level', () => {
    const { logger, parsed } = capture({ level: 'error' });

    logger.child({ a: 1 }).warn({}, 'dropped');

    expect(parsed()).toHaveLength(0);
  });

  test('root setLevel reaches an existing child and later children', () => {
    const { logger, parsed } = capture();
    const child = logger.child({ scope: 'existing' });

    child.debug({}, 'before');
    logger.setLevel('debug');
    child.debug({}, 'existing child');
    logger.child({ scope: 'future' }).debug({}, 'future child');

    expect(parsed().map((entry) => entry.msg)).toEqual([
      'existing child',
      'future child',
    ]);
  });

  test('child setLevel reaches the root and siblings', () => {
    const { logger, parsed } = capture({ level: 'warn' });
    const left = logger.child({ scope: 'left' });
    const right = logger.child({ scope: 'right' });

    left.setLevel('debug');
    logger.debug({}, 'root');
    right.debug({}, 'sibling');
    left.debug({}, 'child');

    expect(parsed().map((entry) => entry.msg)).toEqual([
      'root',
      'sibling',
      'child',
    ]);
  });

  test('rejects an invalid runtime level and keeps the current one', () => {
    const { logger, parsed } = capture({ level: 'warn' });

    expect(() => {
      logger.setLevel('trace' as unknown as LogLevel);
    }).toThrow(TypeError);
    expect(() => {
      logger.setLevel('trace' as unknown as LogLevel);
    }).toThrow(/trace/);

    logger.info({}, 'filtered');
    logger.warn({}, 'kept');

    expect(parsed().map((entry) => entry.level)).toEqual(['warn']);
  });

  test('degrades to a simplified line when fields cannot be serialized', () => {
    const { logger, lines, parsed } = capture();
    const cyclic: LogFields = { name: 'cycle' };
    cyclic.self = cyclic;

    expect(() => {
      logger.info(cyclic, 'cyclic fields');
    }).not.toThrow();

    expect(lines).toHaveLength(1);
    const entry = parsed()[0];
    expect(entry).toMatchObject({ level: 'info', msg: 'cyclic fields' });
    expect(String(entry?.logError)).toMatch(/could not be serialized/);
    expect(entry?.self).toBeUndefined();
  });

  test('degrades on a BigInt field instead of throwing', () => {
    const { logger, parsed } = capture();

    expect(() => {
      logger.info({ big: 1n }, 'bigint field');
    }).not.toThrow();

    expect(String(parsed()[0]?.logError)).toMatch(/could not be serialized/);
  });

  test('createJsonLogger returns a logger using the injected sink', () => {
    const lines: string[] = [];
    const logger = createJsonLogger({ sink: (line) => lines.push(line) });

    logger.warn({ x: 1 }, 'via factory');

    expect(parseLine(lines[0] ?? '')).toMatchObject({ level: 'warn', x: 1 });
  });
});
