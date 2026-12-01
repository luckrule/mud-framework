import { expect, test } from 'bun:test';
import {
  existsSync,
  lstatSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  symlinkSync,
} from 'node:fs';
import { dirname, join } from 'node:path';
import { fixture } from './verify.support.ts';

// 自扫描只覆盖此列表；verify 的源码、fixture 和测试须放在 scripts/ 下且以 verify 开头，否则不进自扫描。
const ownFiles = [
  'verify.ts',
  'verify/command.ts',
  'verify/environment.ts',
  'verify/gates.ts',
  'verify/scan.ts',
  'verify/snapshot.ts',
  'verify.support.ts',
  'verify.test.ts',
  'verify.gates.test.ts',
  'verify.scan.test.ts',
  'verify.worktree.test.ts',
];

// 登记了却不存在的文件只由 scripts/ 枚举比对用例报出；其余用例跳过它，免得一处漂移连带多个用例失败。
const presentFiles = ownFiles.filter((path) =>
  existsSync(join(import.meta.dir, path)),
);

test('ownFiles lists every verify file under scripts/ and none is a symlink', () => {
  const paths = readdirSync(import.meta.dir, {
    encoding: 'utf8',
    recursive: true,
  }).filter((path) => path.startsWith('verify'));
  const links: string[] = [];
  const files: string[] = [];
  for (const path of paths) {
    const stat = lstatSync(join(import.meta.dir, path));
    if (stat.isSymbolicLink()) links.push(path);
    else if (stat.isFile()) files.push(path);
  }
  expect(links).toEqual([]);
  expect(files.toSorted()).toEqual(ownFiles.toSorted());
});

test('ownFiles covers every relative import made by its files', () => {
  // 只识别行首 import/export … from 的相对路径，单双引号都认，不依赖 oxfmt 的 singleQuote 配置；动态 import()、require() 和无 from 的副作用 import 不在检测内，解析到 scripts/verify* 的路径交给枚举比对用例。
  const imports =
    /^(?:import|export)\b[^;]*?\bfrom\s*['"](\.{1,2}\/[^'"]+)['"]/gm;
  const outside = presentFiles.flatMap((file) =>
    [...readFileSync(join(import.meta.dir, file), 'utf8').matchAll(imports)]
      .map(([, specifier]) => join(dirname(file), specifier))
      .filter((path) => !path.startsWith('verify') && !ownFiles.includes(path))
      .map((path) => `${file} -> ${path}`),
  );
  expect(outside).toEqual([]);
});

test.each(['untracked', 'staged'] as const)(
  'CLI verifies its own source and regression fixtures without exemptions (%s)',
  async (state) => {
    const repo = fixture();
    try {
      for (const path of presentFiles) {
        mkdirSync(join(repo.root, dirname(path)), { recursive: true });
        repo.write(path, readFileSync(join(import.meta.dir, path), 'utf8'));
      }
      if (state === 'staged') repo.git('add', ...presentFiles);
      const result = await repo.run('--expect', presentFiles.join(','));
      expect(result.output).toContain(
        `预期 ${presentFiles.length}，实际 ${presentFiles.length}；完全一致`,
      );
      expect(result.output).toContain('命中 0 项');
      expect(result.exitCode).toBe(0);
    } finally {
      repo.cleanup();
    }
  },
);

test('CLI ignores prose and syntax examples inside strings and comments', async () => {
  const repo = fixture();
  try {
    const examples = [
      '// core names only its own close causes',
      '// before any request on it is read',
      "const label = 'only one';",
      'const secretLabel = "this token is a label";',
      ['// example: value: an', 'y; test.on', 'ly("x");'].join(''),
      [
        'const sample = "value: an',
        'y; test.',
        'skip(); @ts-',
        'ignore";',
      ].join(''),
      ['const template = `value as an', 'y; test.', 'skipIf(true)`;'].join(''),
      ['const pattern = /test\\.on', 'ly\\(/;'].join(''),
      ['test.', 'todo("pending");'].join(''),
    ];
    repo.write('prose.ts', examples.join('\n'));
    const result = await repo.run('--expect', 'prose.ts');
    expect(result.output).toContain('命中 0 项');
    expect(result.output).toContain('不存在未验证项');
    expect(result.exitCode).toBe(0);
  } finally {
    repo.cleanup();
  }
});

test('CLI leaves reasoned lint disables to Oxlint while retaining other suppression findings', async () => {
  const repo = fixture();
  try {
    repo.write(
      'suppressions.ts',
      [
        '// eslint-disable-next-line no-console -- reason',
        '// oxlint-disable no-console -- reason',
        '// @ts-expect-error reason',
        '// biome-ignore lint: reason',
        '// prettier-ignore',
      ].join('\n'),
    );
    const result = await repo.run(
      '--expect',
      'suppressions.ts',
      '--allow-unverified',
    );
    expect(result.output).not.toContain('[eslint/oxlint-disable]');
    expect(result.output).not.toContain('eslint-disable');
    expect(result.output).not.toContain('oxlint-disable');
    expect(result.output).toContain(
      'eslint/oxlint lint 豁免由 Oxlint 插件校验',
    );
    expect(result.output).toContain('[suppression]');
    expect(result.output).toContain('命中 3 项');
    expect(result.exitCode).toBe(1);
  } finally {
    repo.cleanup();
  }
});

test.each([
  ['annotation', ['const x: an', 'y = 1;'].join(''), 'type-escape'],
  ['assertion', ['const y = z as an', 'y;'].join(''), 'type-escape'],
  ['angle assertion', ['const y = <an', 'y>z;'].join(''), 'type-escape'],
  ['array shorthand', ['const x: an', 'y[] = [];'].join(''), 'type-escape'],
  ['generic array', ['const x: Array<an', 'y> = [];'].join(''), 'type-escape'],
  [
    'generic record',
    ['const x: Record<string, an', 'y> = {};'].join(''),
    'type-escape',
  ],
  ['line directive', ['// @ts-', 'ignore'].join(''), 'suppression'],
  ['error directive', ['// @ts-', 'expect-error'].join(''), 'suppression'],
  ['file directive', ['// @ts-', 'nocheck'].join(''), 'suppression'],
  [
    'biome directive',
    ['// biome-', 'ignore lint: reason'].join(''),
    'suppression',
  ],
  ['prettier directive', ['// prettier-', 'ignore'].join(''), 'suppression'],
  ['focused test', ['test.on', "ly('x', () => {});"].join(''), 'test-marker'],
  ['disabled test', ['test.', "skip('x', () => {});"].join(''), 'test-marker'],
  [
    'credential assignment',
    ['password', " = 'hunter2'"].join(''),
    'credential',
  ],
  ['secret assignment', ['sec', "ret: 'fixture'"].join(''), 'credential'],
  ['token assignment', ['to', "ken = 'fixture'"].join(''), 'credential'],
  ['API assignment', ['api_', "key = 'fixture'"].join(''), 'credential'],
  [
    'quoted credential',
    ['const label = "sec', "ret = 'fixture'\";"].join(''),
    'credential',
  ],
  [
    'private key',
    ['-----BE', 'GIN RSA PRIVATE KEY-----'].join(''),
    'credential',
  ],
  [
    'connection URI',
    ['const uri = "database://', 'user:fixture@localhost/db";'].join(''),
    'credential',
  ],
] as const)(
  'CLI blocks syntax independently with and without acceptance (%s)',
  async (_name, text, rule) => {
    const repo = fixture();
    try {
      repo.write('positive.ts', text);
      const results = await Promise.all(
        [false, true].map((accept) =>
          repo.run(
            '--expect',
            'positive.ts',
            ...(accept ? ['--allow-unverified'] : []),
          ),
        ),
      );
      for (const result of results) {
        expect(result.output).toContain(`"positive.ts":1 [${rule}]`);
        expect(result.output).toContain('结论: 未通过');
        expect(result.exitCode).toBe(1);
      }
    } finally {
      repo.cleanup();
    }
  },
);

test.each([false, true])(
  'CLI discloses each conditional test without treating it as a violation (accepted=%p)',
  async (accept) => {
    const repo = fixture();
    try {
      repo.write(
        'conditional.ts',
        [
          ['test.', 'skipIf(true)("not run", () => {});'].join(''),
          ['test.', 'skipIf(false)("run", () => {});'].join(''),
        ].join('\n'),
      );
      const result = await repo.run(
        '--expect',
        'conditional.ts',
        ...(accept ? ['--allow-unverified'] : []),
      );
      expect(result.output).toContain('命中 0 项');
      expect(result.output).toContain(
        '"conditional.ts":1:5 [conditional-test]',
      );
      expect(result.output).toContain(
        '"conditional.ts":2:5 [conditional-test]',
      );
      expect(result.output).toContain('静态扫描未求值，是否执行及覆盖未验证');
      expect(result.output).toContain(
        `存在 2 项未验证，${accept ? '已由调用方接受' : '未获调用方接受'}`,
      );
      expect(result.output).not.toContain('结论: 已验证');
      expect(result.exitCode).toBe(accept ? 0 : 1);
    } finally {
      repo.cleanup();
    }
  },
);

test('CLI keeps full-file string context and scans nested template expressions', async () => {
  const repo = fixture({
    trackedText: 'const label = `\nold text\n`;\nexport const value = 1;\n',
  });
  try {
    repo.write(
      'tracked.ts',
      [
        'const label = `',
        ['value: an', 'y; test.on', 'ly("x"); @ts-', 'ignore'].join(''),
        '`;',
        'export const value = 1;',
        ['const actual = `outer ${`inner ${value as an', 'y}`}`;'].join(''),
        'test.',
        ['on', 'ly('].join(''),
        '"x", () => {});',
      ].join('\n'),
    );
    const result = await repo.run(
      '--expect',
      'tracked.ts',
      '--allow-unverified',
    );
    expect(result.output).not.toContain('"tracked.ts":2 [');
    expect(result.output).toContain('"tracked.ts":5 [type-escape]');
    expect(result.output).toContain('"tracked.ts":6 [test-marker]');
    expect(result.output).toContain('命中 2 项');
    expect(result.exitCode).toBe(1);
  } finally {
    repo.cleanup();
  }
});

test.each(['untracked', 'modified', 'staged'] as const)(
  'CLI scans added patterns and redacts credentials (%s)',
  async (state) => {
    const repo = fixture();
    try {
      const value = crypto.randomUUID();
      const credential = ['pass', 'word'].join('');
      const access = ['access', 'To', 'ken'].join('');
      const hidden = ['sec', 'ret'].join('');
      const bearer = crypto.randomUUID();
      const lines = [
        `prefix const ${access} = "${value}";`,
        `prefix const ${credential} = "${value}";`,
        ['prefix const value: an', 'y = 1;'].join(''),
        ['prefix // @ts-', 'ignore'].join(''),
        ['prefix // @ts-', 'expect-error'].join(''),
        ['prefix // @ts-', 'nocheck'].join(''),
        ['prefix // eslint-', 'disable-next-line example'].join(''),
        ['prefix // oxlint-', 'disable example'].join(''),
        ['prefix test.', 'skip("case", () => {});'].join(''),
        ['prefix describe.', 'skip("suite", () => {});'].join(''),
        ['prefix test.on', 'ly("focused", () => {});'].join(''),
        ['prefix -----BE', 'GIN PRIVATE KEY-----'].join(''),
        ['prefix database://', `user:${value}@localhost/db`].join(''),
        `prefix const ${hidden} = "${value}";`,
        ['prefix const value: an', `y = 1; // ${access} = "${bearer}";`].join(
          '',
        ),
        ['prefix // biome-', 'ignore example'].join(''),
        ['prefix // prettier-', 'ignore'].join(''),
        ['prefix const pass', `wd = "${value}";`].join(''),
        ['prefix const p', `wd = "${value}";`].join(''),
        ['prefix const api_', `key = "${value}";`].join(''),
        ['prefix const API-', `KEY = "${value}";`].join(''),
      ];
      const path = state === 'untracked' ? 'patterns.txt' : 'tracked.ts';
      repo.write(path, lines.join('\n'));
      if (state === 'staged') repo.git('add', path);
      const results = await Promise.all(
        [false, true].map((accepted) =>
          repo.run(
            '--expect',
            path,
            ...(accepted ? ['--allow-unverified'] : []),
          ),
        ),
      );
      for (const result of results) {
        for (let line = 1; line <= lines.length; line++) {
          const finding = `${JSON.stringify(path)}:${line} [`;
          if (line === 7 || line === 8)
            expect(result.output).not.toContain(finding);
          else expect(result.output).toContain(finding);
        }
        expect(result.output).not.toContain(value);
        expect(result.output).not.toContain(bearer);
        expect(result.output).toContain('## 测试计数汇总');
        expect(result.exitCode).toBe(1);
      }
    } finally {
      repo.cleanup();
    }
  },
);

test('CLI does not hide calls behind division after a type assertion', async () => {
  const repo = fixture();
  try {
    repo.write(
      'division.ts',
      ['const n = value as number / test.on', 'ly("x", () => {}) / 2;'].join(
        '',
      ),
    );
    const result = await repo.run(
      '--expect',
      'division.ts',
      '--allow-unverified',
    );
    expect(result.output).toContain('"division.ts":1 [test-marker]');
    expect(result.exitCode).toBe(1);
  } finally {
    repo.cleanup();
  }
});

test('CLI maps Git line numbers independently of Unicode line separators', async () => {
  const repo = fixture();
  try {
    repo.write(
      'unicode.ts',
      ['const label = "a\u2028b"; const value: an', 'y = 1;'].join(''),
    );
    const result = await repo.run(
      '--expect',
      'unicode.ts',
      '--allow-unverified',
    );
    expect(result.output).toContain('"unicode.ts":1 [type-escape]');
    expect(result.exitCode).toBe(1);
  } finally {
    repo.cleanup();
  }
});

test('CLI scans Markdown headings without stalling or skipping later findings', async () => {
  const repo = fixture();
  try {
    repo.write(
      'notes.md',
      '# Notes\n## Coverage\ncore names only its own close causes\n',
    );
    const clean = await repo.run('--expect', 'notes.md');
    expect(clean.output).toContain('命中 0 项');
    expect(clean.exitCode).toBe(0);
    repo.write(
      'notes.md',
      ['# Notes\n## Coverage\n', 'sec', 'ret = "fixture"\n'].join(''),
    );
    const blocked = await repo.run(
      '--expect',
      'notes.md',
      '--allow-unverified',
    );
    expect(blocked.output).toContain('"notes.md":3 [credential]');
    expect(blocked.exitCode).toBe(1);
  } finally {
    repo.cleanup();
  }
});

test('CLI marks binary and symlink scans as unverified', async () => {
  const repo = fixture();
  try {
    repo.write('binary.dat', '\0binary');
    symlinkSync('tracked.ts', join(repo.root, 'link.ts'));
    const result = await repo.run('--expect', 'binary.dat,link.ts');
    expect(result.output).toContain('"binary.dat": 未验证 — 二进制文件');
    expect(result.output).toContain('"link.ts": 未验证 — 不是普通文件');
    expect(result.exitCode).toBe(1);
  } finally {
    repo.cleanup();
  }
});

test.each(['modified', 'staged'] as const)(
  'CLI ignores historical findings and maps added lines across hunks (%s)',
  async (state) => {
    const historical = ['const accessTo', 'ken = "historical";'].join('');
    const fresh = ['const fresh: an', 'y = 2;'].join('');
    const marker = ['test.on', 'ly("new", () => {});'].join('');
    const repo = fixture({
      trackedText: [
        'keep-a',
        historical,
        'keep-b',
        'remove',
        'keep-c',
        'keep-d',
        'keep-e',
        'keep-f',
        '',
      ].join('\n'),
    });
    try {
      repo.write(
        'tracked.ts',
        [
          'keep-a',
          historical,
          'keep-b',
          fresh,
          'keep-c',
          'keep-d',
          'keep-e',
          marker,
          'keep-f',
          '',
        ].join('\n'),
      );
      if (state === 'staged') repo.git('add', 'tracked.ts');
      const result = await repo.run(
        '--expect',
        'tracked.ts',
        '--allow-unverified',
      );
      expect(result.output).toContain('"tracked.ts":4 [type-escape]');
      expect(result.output).toContain('"tracked.ts":8 [test-marker]');
      expect(result.output).not.toContain('"tracked.ts":2 [');
      expect(result.output).toContain('命中 2 项');
      expect(result.exitCode).toBe(1);
    } finally {
      repo.cleanup();
    }
  },
);

test('CLI passes a safe edit beside historical findings', async () => {
  const historical = ['const accessTo', 'ken = "historical";'].join('');
  const repo = fixture({
    trackedText: historical + '\nexport const value = 1;\n',
  });
  try {
    repo.write('tracked.ts', historical + '\nexport const value = 2;\n');
    const result = await repo.run('--expect', 'tracked.ts');
    expect(result.output).toContain('命中 0 项');
    expect(result.exitCode).toBe(0);
  } finally {
    repo.cleanup();
  }
});
