import { expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

const worktree = join(import.meta.dir, '../..');
const fixturePrefix = join(tmpdir(), 'lint-disable-reason-');
const oxlint = join(worktree, 'node_modules/.bin/oxlint');
const config = join(worktree, '.oxlintrc.json');

function runLint(source: string) {
  const fixture = mkdtempSync(fixturePrefix);
  try {
    const file = join(fixture, 'fixture.ts');
    writeFileSync(file, source);
    const result = Bun.spawnSync(
      [
        oxlint,
        '-c',
        config,
        '--deny-warnings',
        '--report-unused-disable-directives-severity',
        'off',
        file,
      ],
      {
        cwd: worktree,
        stdout: 'pipe',
        stderr: 'pipe',
      },
    );
    return {
      exitCode: result.exitCode,
      output: result.stdout.toString() + result.stderr.toString(),
    };
  } finally {
    rmSync(fixture, { recursive: true, force: true });
  }
}

test.each([
  ['disable', '// oxlint-disable no-console'],
  ['disable-line', '// eslint-disable-line no-console'],
  ['disable-next-line', '// oxlint-disable-next-line no-console'],
  ['only separator', '// eslint-disable no-console --'],
  ['only separator markers', '// eslint-disable no-console -- --'],
  ['only star marker', '// oxlint-disable-line no-console -- *'],
  ['only dash markers', '// eslint-disable-next-line no-console -- - -'],
  [
    'U+200B zero-width space',
    `// oxlint-disable no-console -- ${String.fromCodePoint(0x200b)}`,
  ],
  [
    'U+200C zero-width non-joiner',
    `// eslint-disable-line no-console -- ${String.fromCodePoint(0x200c)}`,
  ],
  [
    'U+200D zero-width joiner',
    `// oxlint-disable-next-line no-console -- ${String.fromCodePoint(0x200d)}`,
  ],
  [
    'U+2060 word joiner',
    `// eslint-disable no-console -- ${String.fromCodePoint(0x2060)}`,
  ],
  [
    'fullwidth whitespace',
    `// oxlint-disable-line no-console -- ${String.fromCodePoint(0x3000)}`,
  ],
  ['whitespace reason', '// oxlint-disable-line no-console -- \t'],
  [
    'decorated empty block reason',
    '/*\n * eslint-disable-next-line no-console --\n *\n */',
  ],
  [
    'decorated marker block reason',
    '/*\n * oxlint-disable-next-line no-console --\n * *\n * ***\n */',
  ],
] as const)('rejects %s without a reason', (_name, comment) => {
  const result = runLint(`${comment}\nexport const value = 1;\n`);
  expect(result.exitCode).not.toBe(0);
  expect(result.output).toContain('require-disable-reason');
});

test('rejects a marker-only reason even when it suppresses console.log', () => {
  const result = runLint(
    ['// eslint-disable no-console -- --', "console.log('fixture');"].join(
      '\n',
    ),
  );
  expect(result.exitCode).toBe(1);
  expect(result.output).toContain('require-disable-reason');
});

test('accepts a reason on each directive and across decorated block lines', () => {
  const result = runLint(
    [
      '// eslint-disable no-console -- fix the retry loop',
      '// oxlint-disable-line no-console -- - bullet reason',
      '// eslint-disable-next-line no-console -- keep -- separator',
      '// eslint-disable no-console -- .',
      '// oxlint-disable-line no-console -- x',
      '// eslint-disable-next-line no-console -- 修',
      `// oxlint-disable no-console -- ${String.fromCodePoint(0x200c)}visible${String.fromCodePoint(0x2060)}`,
      '/*',
      ' * oxlint-disable-next-line no-console --',
      ' * reason on another line',
      ' */',
      'export const value = 1;',
    ].join('\n'),
  );
  expect(result.exitCode).toBe(0);
  expect(result.output).not.toContain('require-disable-reason');
});

test('ignores directive-shaped text in strings and template bodies', () => {
  const result = runLint(
    [
      'export const text = "// eslint-disable no-console";',
      'export const template = `/* oxlint-disable-next-line no-console */`;',
      'export const pattern = /oxlint-disable-next-line no-console -- reason/;',
      'export const value = 1;',
    ].join('\n'),
  );
  expect(result.exitCode).toBe(0);
  expect(result.output).not.toContain('require-disable-reason');
});
