import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import {
  mkdirSync,
  mkdtempSync,
  readFileSync,
  realpathSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, relative } from 'node:path';

import * as wireCodes from './wire-codes.ts';
import {
  AUTH_REQUIRED,
  AuthenticationRequiredError,
  BusinessError,
  FORBIDDEN,
  ForbiddenError,
  FrameworkTimeoutError,
  INTERNAL_ERROR,
  RequestCancelledError,
  UnknownHandlerError,
  WIRE_CODES,
  describeFailure,
  failureLogLevel,
  isFrameworkCode,
} from './wire-codes.ts';

const codeValues: readonly string[] = WIRE_CODES;

/**
 * The named constants as the module exports them. `WIRE_CODES` derives from the
 * same object, so the table cannot drift from it; what can still drift is a new
 * table entry without a named export, which is what the guard below checks.
 */
const exportedCodeValues = new Set<string>();
for (const value of Object.values(wireCodes)) {
  if (typeof value === 'string') {
    exportedCodeValues.add(value);
  }
}

const sourceRoot = dirname(import.meta.dir);
const transpiler = new Bun.Transpiler({ loader: 'ts' });
const javascript = new Bun.Transpiler({ loader: 'js' });
const runtimeLoad =
  /(?<![\p{ID_Continue}$])(import|require)\s*(?:\?\.\s*)?\(/gu;

/**
 * The callee of the first call in `code` that loads a module at runtime.
 * Blanking a callee that is code breaks the parse, while the same text inside a
 * string, template, regex or comment still parses, so the transpiler's own
 * parser tells the two apart.
 */
function runtimeLoader(code: string): string | undefined {
  for (const match of code.matchAll(runtimeLoad)) {
    const [, callee] = match;
    const blanked =
      code.slice(0, match.index) +
      '\0'.repeat(callee.length) +
      code.slice(match.index + callee.length);
    try {
      javascript.transformSync(blanked);
    } catch {
      return callee;
    }
  }
  return undefined;
}

/**
 * The package sources `file` loads at runtime, itself included, resolved the
 * way Bun resolves them. Type-only imports are erased, so they load nothing.
 * The guarded graph is a leaf with no reason to load lazily, so any call that
 * loads a module at runtime throws, whatever its specifier: `import()`, or
 * `require()`, `module.require()` and `import.meta.require()`, optional calls
 * (`?.()`) included. Loads that never spell such a call go unseen: an alias
 * (`const load = require`), `createRequire(...)`, `globalThis['require']`,
 * `new Function(...)`, or an indirect call such as `require.call(...)`,
 * `(0, require)(...)` or `eval(...)`.
 */
function loadedSources(file: string, root = sourceRoot): Set<string> {
  const loaded = new Set<string>();
  const visit = (current: string): void => {
    if (loaded.has(current)) {
      return;
    }
    loaded.add(current);
    const emitted = transpiler.transformSync(readFileSync(current, 'utf8'));
    const callee = runtimeLoader(emitted);
    if (callee !== undefined) {
      throw new Error(
        `${relative(root, current)} calls ${callee}() at runtime; the guard only follows static imports`,
      );
    }
    for (const { path } of javascript.scanImports(emitted)) {
      const resolved = Bun.resolveSync(path, dirname(current));
      if (resolved.startsWith(`${root}/`)) {
        visit(resolved);
      }
    }
  };
  visit(file);
  return loaded;
}

describe('wire code table', () => {
  test('matches the wire code snapshot exactly, in order', () => {
    // The external wire contract, written out rather than
    // derived from the table: a deletion, rename or reorder breaks downstream
    // clients, so it must fail here until someone edits this snapshot on
    // purpose. Adding a code appends it here.
    const snapshot = [
      'FRAMEWORK_TIMEOUT',
      'FRAMEWORK_QUEUE_FULL',
      'FRAMEWORK_SHUTDOWN',
      'FRAMEWORK_REPLAY_EXHAUSTED',
      'TRANSPORT_CLOSED',
      'TRANSPORT_SEND_FAILED',
      'INVALID_ENVELOPE',
      'UNKNOWN_METHOD',
      'INTERNAL_ERROR',
      'AUTH_REQUIRED',
      'FORBIDDEN',
    ];

    expect(WIRE_CODES).toEqual(snapshot);
  });

  test('every code in the table has a named export', () => {
    // A table entry with no constant would be unaddressable from the call sites
    // that emit it.
    expect(codeValues.length).toBeGreaterThan(0);
    for (const code of codeValues) {
      expect({ code, exported: exportedCodeValues.has(code) }).toEqual({
        code,
        exported: true,
      });
    }
  });

  test('no two codes share a value', () => {
    // A second name for an existing string is a silent alias: both would appear
    // distinct in code while downstream sees one code.
    expect(new Set(codeValues).size).toBe(codeValues.length);
  });

  test('wire-codes does not depend on dispatcher', () => {
    // The error types used to live in `dispatcher.ts` and be imported here,
    // while dispatcher imported the codes: a cycle that only worked because the
    // classes were used inside function bodies. Guard the direction that keeps
    // the module a leaf, whichever import path would reach dispatcher.
    const entry = Bun.resolveSync('./wire-codes.ts', import.meta.dir);
    const dispatcher = Bun.resolveSync(
      '../server/dispatcher.ts',
      import.meta.dir,
    );

    expect([...loadedSources(entry)]).not.toContain(dispatcher);
  });
});

describe('the dependency guard', () => {
  let fixtures = '';
  let made = 0;

  beforeAll(() => {
    fixtures = realpathSync(mkdtempSync(join(tmpdir(), 'wire-codes-guard-')));
  });

  afterAll(() => {
    rmSync(fixtures, { recursive: true, force: true });
  });

  /**
   * A package of its own, so a regression in the real sources fails only the
   * test above: `shared/entry.ts` holds `source`, and `shared/relay.ts` reaches
   * dispatcher by a specifier without an extension.
   */
  function fixture(source: string) {
    made += 1;
    const root = join(fixtures, String(made));
    const files = {
      'shared/entry.ts': source,
      'shared/relay.ts': "import '../server/dispatcher';\n",
      'server/dispatcher.ts': 'export class Dispatcher {}\n',
    };
    for (const [path, text] of Object.entries(files)) {
      mkdirSync(dirname(join(root, path)), { recursive: true });
      writeFileSync(join(root, path), text);
    }
    return {
      root,
      entry: join(root, 'shared/entry.ts'),
      dispatcher: join(root, 'server/dispatcher.ts'),
    };
  }

  test.each([
    ['a re-export', "export { Dispatcher } from '../server/dispatcher.ts';"],
    ['an extensionless import in a dependency', "import './relay.ts';"],
  ])('sees dispatcher behind %s', (_name, source) => {
    const { root, entry, dispatcher } = fixture(source);

    expect([...loadedSources(entry, root)]).toContain(dispatcher);
  });

  test.each([
    [
      'a type-only import',
      "import type { Dispatcher } from '../server/dispatcher.ts';",
    ],
    [
      'comments',
      '// import(target)\n/* require(target) */\n/*! import(target) */',
    ],
    [
      'strings',
      "export const probe = ['import(target)', `require(${String(1)})`];",
    ],
    [
      'a Node builtin',
      "import { readFileSync } from 'node:fs';\nexport { readFileSync };",
    ],
  ])('ignores %s', (_name, source) => {
    const { root, entry } = fixture(source);

    expect([...loadedSources(entry, root)]).toEqual([entry]);
  });

  test.each([
    [
      'a literal dynamic import',
      "void import('../server/dispatcher.ts');",
      'import',
    ],
    [
      'a non-literal dynamic import',
      "const target = '../server/dispatcher.ts';\nvoid import(target);",
      'import',
    ],
    ['require()', "void require('../server/dispatcher.ts');", 'require'],
    [
      'require?.(), which Bun emits as require()',
      "void require?.('../server/dispatcher.ts');",
      'require',
    ],
    [
      'module.require()',
      "void module.require('../server/dispatcher.ts');",
      'require',
    ],
    [
      'import.meta.require()',
      "void import.meta.require('../server/dispatcher.ts');",
      'require',
    ],
    [
      'import.meta.require?.()',
      "void import.meta.require?.('../server/dispatcher.ts');",
      'require',
    ],
  ])('refuses %s', (_name, source, callee) => {
    const { root, entry } = fixture(source);

    expect(() => loadedSources(entry, root)).toThrow(
      `shared/entry.ts calls ${callee}()`,
    );
  });
});

describe('isFrameworkCode', () => {
  test('returns true for every code in the table', () => {
    for (const code of codeValues) {
      expect(isFrameworkCode(code)).toBe(true);
    }
  });

  test('returns false for business codes, lookalikes and the empty code', () => {
    // A prefix rule would classify `FRAMEWORK_LOOKALIKE` as framework and
    // silently downgrade a real failure to a warning; the list is the judgement.
    for (const code of ['PLAYER_NOT_FOUND', 'FRAMEWORK_LOOKALIKE', '']) {
      expect(isFrameworkCode(code)).toBe(false);
    }
  });
});

describe('failureLogLevel', () => {
  test('logs framework failures at error', () => {
    for (const code of codeValues) {
      if (code === AUTH_REQUIRED || code === FORBIDDEN) {
        continue;
      }
      expect(failureLogLevel({ code })).toBe('error');
    }
  });

  test('logs the expected access refusals at warn', () => {
    // They are framework codes, but a refusal is an expected outcome and must
    // not page anyone.
    for (const code of [AUTH_REQUIRED, FORBIDDEN]) {
      expect(isFrameworkCode(code)).toBe(true);
      expect(failureLogLevel({ code })).toBe('warn');
    }
  });

  test('logs business codes at warn', () => {
    for (const code of ['PLAYER_NOT_FOUND', 'FRAMEWORK_LOOKALIKE', '']) {
      expect(failureLogLevel({ code })).toBe('warn');
    }
  });
});

describe('describeFailure', () => {
  test('passes an AuthenticationRequiredError code through', () => {
    const error = new AuthenticationRequiredError('look');

    expect(describeFailure(error)).toEqual({
      code: AUTH_REQUIRED,
      message: error.message,
    });
  });

  test('passes a ForbiddenError code through', () => {
    const error = new ForbiddenError('look');

    expect(describeFailure(error)).toEqual({
      code: FORBIDDEN,
      message: error.message,
    });
  });

  test('passes a FrameworkTimeoutError code through', () => {
    const error = new FrameworkTimeoutError('req-1', 15);

    expect(describeFailure(error)).toEqual({
      code: 'FRAMEWORK_TIMEOUT',
      message: error.message,
    });
  });

  test('passes an UnknownHandlerError code through', () => {
    const error = new UnknownHandlerError('missing');

    expect(describeFailure(error)).toEqual({
      code: 'UNKNOWN_METHOD',
      message: error.message,
    });
  });

  test('passes a RequestCancelledError code through', () => {
    const error = new RequestCancelledError('req-1', 'TRANSPORT_CLOSED');

    expect(describeFailure(error)).toEqual({
      code: 'TRANSPORT_CLOSED',
      message: error.message,
    });
  });

  test('passes a non-empty BusinessError code through', () => {
    expect(
      describeFailure(new BusinessError('PLAYER_NOT_FOUND', 'gone')),
    ).toEqual({ code: 'PLAYER_NOT_FOUND', message: 'gone' });
  });

  test('degrades a BusinessError with an empty code', () => {
    expect(describeFailure(new BusinessError('', 'unclassifiable'))).toEqual({
      code: INTERNAL_ERROR,
      message: 'unclassifiable',
    });
  });

  test('degrades an ordinary Error, including a duck-typed code', () => {
    // A driver code such as `ENOENT` must not become part of the protocol.
    const error = Object.assign(new Error('no such file'), { code: 'ENOENT' });

    expect(describeFailure(error)).toEqual({
      code: INTERNAL_ERROR,
      message: 'no such file',
    });
  });

  test('degrades a non-Error value', () => {
    expect(describeFailure('boom')).toEqual({
      code: INTERNAL_ERROR,
      message: 'boom',
    });
  });

  test('degrades a Proxy that rejects classification', () => {
    const error = new Proxy(
      {},
      {
        getPrototypeOf() {
          throw new Error('prototype unavailable');
        },
      },
    );

    expect(describeFailure(error)).toEqual({
      code: INTERNAL_ERROR,
      message: 'Unknown error',
    });
  });

  test.each([
    new BusinessError('PLAYER_NOT_FOUND', 'gone'),
    new FrameworkTimeoutError('req-1', 15),
  ])('degrades an unreadable code on %p', (error) => {
    Object.defineProperty(error, 'code', {
      get() {
        throw new Error('code unavailable');
      },
    });

    expect(describeFailure(error)).toEqual({
      code: INTERNAL_ERROR,
      message: error.message,
    });
  });

  test.each([null, 42])('degrades a non-string classified code %p', (code) => {
    const error = Object.defineProperty(
      new BusinessError('PLAYER_NOT_FOUND', 'gone'),
      'code',
      { value: code },
    );

    expect(describeFailure(error)).toEqual({
      code: INTERNAL_ERROR,
      message: 'gone',
    });
  });

  test('retains a legal business code when the message getter throws', () => {
    const error = Object.defineProperty(
      new BusinessError('PLAYER_NOT_FOUND', 'gone'),
      'message',
      {
        get() {
          throw new Error('message unavailable');
        },
      },
    );

    expect(describeFailure(error)).toEqual({
      code: 'PLAYER_NOT_FOUND',
      message: 'Unknown error',
    });
  });

  test('describes a value whose string conversion throws', () => {
    const error = {
      [Symbol.toPrimitive]() {
        throw new Error('coercion failed');
      },
    };

    expect(describeFailure(error)).toEqual({
      code: INTERNAL_ERROR,
      message: 'Unknown error',
    });
  });
});
