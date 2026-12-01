import { expect, test } from 'bun:test';
import {
  chmodSync,
  existsSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

const verifier = join(import.meta.dir, 'verify.ts');
// 钩子环境中的 GIT_DIR（linked worktree 导出）、GIT_INDEX_FILE 等优先于 cwd，fixture 继承后会改写调用方仓库。
const listing = Bun.spawnSync(['git', 'rev-parse', '--local-env-vars']);
const repositoryVariableNames = new Set(
  listing.stdout.toString().trim().split('\n'),
);
if (listing.exitCode !== 0 || !repositoryVariableNames.has('GIT_DIR')) {
  throw new Error(
    `git rev-parse --local-env-vars 未返回含 GIT_DIR 的清单（exit=${listing.exitCode}）: ${listing.stderr.toString().trim()}`,
  );
}

interface FixtureOptions {
  trackedText?: string;
  testOutput?: string;
  failGate?: string;
  gateAction?: { gate: string; command: string };
  env?: Record<string, string | undefined>;
  dependencies?: Record<string, string>;
}

function fixture(options: FixtureOptions = {}) {
  const root = mkdtempSync(join(tmpdir(), 'mud-verify-'));
  const env = Object.fromEntries(
    Object.entries({
      ...process.env,
      MUD_TEST_POSTGRES_URL: 'fixture-present',
      ...options.env,
    }).filter(([name]) => !repositoryVariableNames.has(name)),
  );
  const write = (path: string, text: string) =>
    writeFileSync(join(root, path), text);
  const git = (...args: string[]) => {
    const result = Bun.spawnSync(['git', ...args], { cwd: root, env });
    if (result.exitCode !== 0) throw new Error(result.stderr.toString());
    return result.stdout.toString();
  };
  mkdirSync(join(root, 'node_modules'));
  write('.gitignore', 'node_modules/\n');
  write('.bun-version', Bun.version);
  write('tracked.ts', options.trackedText ?? 'export const value = 1;\n');
  write(
    'gate.ts',
    `const gate = process.argv[2];
process.stdout.write('executed: ' + gate + '\\n');
if (gate === ${JSON.stringify(options.gateAction?.gate ?? '')}) {
  const action = Bun.spawnSync(['sh', '-c', ${JSON.stringify(options.gateAction?.command ?? '')}], { stderr: 'pipe' });
  if (action.exitCode !== 0) {
    process.stderr.write('fixture action failed: ' + action.stderr.toString());
    process.exitCode = 9;
  }
}
if (gate === 'test') process.stdout.write(${JSON.stringify(options.testOutput ?? ' 2 pass\n 0 fail\nRan 2 tests across 1 file. [1.00ms]\n')});
if (gate === ${JSON.stringify(options.failGate ?? '')}) {
  process.stderr.write('fixture diagnostic: ' + gate + ' failed\\n');
  process.exitCode = 7;
}
`,
  );
  write(
    'package.json',
    JSON.stringify({
      dependencies: options.dependencies,
      scripts: Object.fromEntries(
        ['fmt:check', 'lint', 'typecheck', 'test'].map((gate) => [
          gate,
          `${JSON.stringify(process.execPath)} gate.ts ${gate}`,
        ]),
      ),
    }),
  );
  git('init', '-q');
  git('add', '.');
  git(
    '-c',
    'user.name=Fixture',
    '-c',
    'user.email=fixture@example.invalid',
    '-c',
    'core.hooksPath=/dev/null',
    'commit',
    '-qm',
    'fixture',
  );
  const run = async (...args: string[]) => {
    const child = Bun.spawn([process.execPath, verifier, ...args], {
      cwd: root,
      env,
      stdout: 'pipe',
      stderr: 'pipe',
    });
    const [stdout, stderr, exitCode] = await Promise.all([
      new Response(child.stdout).text(),
      new Response(child.stderr).text(),
      child.exited,
    ]);
    return { output: stdout + stderr, exitCode };
  };
  return {
    root,
    write,
    git,
    run,
    cleanup: () => rmSync(root, { recursive: true, force: true }),
  };
}

function snapshot(dir: string) {
  return Object.fromEntries(
    readdirSync(dir, { encoding: 'utf8', recursive: true })
      .filter((path) => lstatSync(join(dir, path)).isFile())
      .map((path) => [
        path,
        Bun.hash(readFileSync(join(dir, path))).toString(16),
      ]),
  );
}

test('CLI reports extra and missing paths and exits nonzero', async () => {
  const repo = fixture();
  try {
    repo.write('tracked.ts', 'export const value = 2;\n');
    repo.write('new file.ts', 'export {};\n');
    const result = await repo.run('--expect', 'tracked.ts,missing.ts');
    expect(result.output).toContain('多出: "new file.ts"');
    expect(result.output).toContain('缺少: "missing.ts"');
    expect(result.exitCode).toBe(1);
  } finally {
    repo.cleanup();
  }
});

test.each(['untracked', 'staged'] as const)(
  'CLI verifies its own source and regression fixtures without exemptions (%s)',
  async (state) => {
    const repo = fixture();
    try {
      repo.write('verify.ts', readFileSync(verifier, 'utf8'));
      repo.write('verify.test.ts', readFileSync(import.meta.filename, 'utf8'));
      if (state === 'staged') repo.git('add', 'verify.ts', 'verify.test.ts');
      const result = await repo.run('--expect', 'verify.ts,verify.test.ts');
      expect(result.output).toContain('预期 2，实际 2；完全一致');
      expect(result.output).toContain('命中 0 项');
      expect(result.exitCode).toBe(0);
    } finally {
      repo.cleanup();
    }
  },
);

test('CLI refuses a clean working copy hiding a prohibited staged version', async () => {
  const repo = fixture();
  try {
    repo.write('tracked.ts', ['export const value: an', 'y = 2;\n'].join(''));
    repo.git('add', 'tracked.ts');
    repo.write('tracked.ts', 'export const value = 2;\n');
    const result = await repo.run('--expect', 'tracked.ts');
    expect(result.output).toContain('暂存区与工作树不一致');
    expect(result.output).not.toContain('结论: 已验证');
    expect(result.exitCode).toBe(1);
  } finally {
    repo.cleanup();
  }
});

test('CLI refuses a staged deletion recreated as an untracked file', async () => {
  const repo = fixture();
  try {
    repo.git('rm', 'tracked.ts');
    repo.write('tracked.ts', 'export const value = 2;\n');
    const result = await repo.run('--expect', 'tracked.ts');
    expect(result.output).toContain('暂存区与工作树不一致');
    expect(result.exitCode).toBe(1);
  } finally {
    repo.cleanup();
  }
});

const lateText = ['export const late: an', 'y = 3;'].join('');

test.each([
  [
    'an unstaged file appears',
    '',
    `printf '%s' '${lateText}' > fresh.ts`,
    '"fresh.ts"',
  ],
  [
    'a scanned file is rewritten',
    'tracked.ts',
    `printf '%s' '${lateText}' > tracked.ts`,
    '"tracked.ts"',
  ],
  [
    'the executable bit is set',
    'tracked.ts',
    'chmod 744 tracked.ts',
    '"tracked.ts"',
  ],
  [
    'a symlink is retargeted',
    'link.ts',
    'ln -sfn gate.ts link.ts',
    '"link.ts"',
  ],
  [
    'HEAD moves',
    '',
    'git -c user.name=Fixture -c user.email=fixture@example.invalid -c core.hooksPath=/dev/null commit --allow-empty -qm gate',
    'HEAD',
  ],
] as const)(
  'CLI refuses a verdict when the worktree changes during gates (%s)',
  async (_name, path, command, change) => {
    const repo = fixture({
      gateAction: {
        gate: 'lint',
        command: `${command} && printf ignored > node_modules/cache.txt`,
      },
    });
    try {
      if (path === 'tracked.ts') {
        repo.write(path, 'export const value = 2;\n');
        chmodSync(join(repo.root, path), 0o644);
      }
      if (path === 'link.ts') symlinkSync('tracked.ts', join(repo.root, path));
      const result = await repo.run('--expect', path, '--allow-unverified');
      expect(result.output).toContain('- lint: 通过');
      expect(result.output).toContain(`- 变化: ${change}`);
      expect(result.output).not.toContain('cache.txt');
      expect(result.output).toContain(
        '结论: 未通过（核验期间工作树发生变化，请重新核验）',
      );
      expect(result.exitCode).toBe(1);
    } finally {
      repo.cleanup();
    }
  },
);

test('CLI ignores non-executable permission changes during gates', async () => {
  const repo = fixture({
    gateAction: { gate: 'lint', command: 'chmod 600 tracked.ts' },
  });
  try {
    repo.write('tracked.ts', 'export const value = 2;\n');
    chmodSync(join(repo.root, 'tracked.ts'), 0o644);
    const result = await repo.run('--expect', 'tracked.ts');
    expect(result.output).toContain('- lint: 通过');
    expect(result.output).toContain('工作树复核: 通过');
    expect(result.exitCode).toBe(0);
  } finally {
    repo.cleanup();
  }
});

const unconfirmed =
  '结论: 未通过（无法完整复核工作树，处理所列原因后重新核验）';

test.each([
  [
    'an unreadable path',
    'locked.ts',
    'chmod 600 locked.ts && printf changed > locked.ts && chmod 000 locked.ts',
    '无法读取 "locked.ts"（EACCES）',
  ],
  ['a deleted branch ref', '', 'git update-ref -d HEAD', '门禁后的状态不可用'],
] as const)(
  'CLI fails closed when the worktree cannot be rechecked (%s)',
  async (_name, path, command, reason) => {
    const repo = fixture({ gateAction: { gate: 'lint', command } });
    try {
      if (path !== '') {
        repo.write(path, 'export {};\n');
        chmodSync(join(repo.root, path), 0);
      }
      const result = await repo.run('--expect', path, '--allow-unverified');
      expect(result.output).toContain('- lint: 通过');
      expect(result.output).toContain('工作树复核: 未验证 — ');
      expect(result.output).toContain(reason);
      expect(result.output).toContain(unconfirmed);
      expect(result.exitCode).toBe(1);
    } finally {
      repo.cleanup();
    }
  },
);

test.each([
  [
    'an unreadable directory exists from the start',
    'unreadable',
    'chmod 700 blocked && printf changed > blocked/fresh.ts && chmod 000 blocked',
  ],
  [
    'a new directory is made unreadable',
    'absent',
    'mkdir blocked && printf changed > blocked/fresh.ts && chmod 000 blocked',
  ],
  [
    'a tracked directory is made unreadable',
    'tracked',
    'printf changed > blocked/fresh.ts && chmod 000 blocked',
  ],
  [
    'a tracked directory loses search permission',
    'tracked',
    'printf changed > blocked/fresh.ts && chmod 400 blocked',
  ],
] as const)(
  'CLI fails closed when Git cannot enumerate the worktree (%s)',
  async (_name, initial, command) => {
    const repo = fixture({ gateAction: { gate: 'lint', command } });
    const blocked = join(repo.root, 'blocked');
    try {
      if (initial !== 'absent') {
        mkdirSync(blocked);
        repo.write('blocked/fresh.ts', 'export {};\n');
      }
      if (initial === 'tracked') {
        repo.git('add', 'blocked');
        repo.git(
          '-c',
          'user.name=Fixture',
          '-c',
          'user.email=fixture@example.invalid',
          '-c',
          'core.hooksPath=/dev/null',
          'commit',
          '-qm',
          'blocked',
        );
      }
      if (initial === 'unreadable') chmodSync(blocked, 0);
      const result = await repo.run('--expect', '', '--allow-unverified');
      expect(result.output).toContain('- lint: 通过');
      for (const text of [
        '工作树复核: 未验证 — 核验开始时的状态不可用 — ',
        '## 预期文件集合\n未验证 — 实际改动集合不可用',
        '## 禁止模式扫描\n未验证 — 实际改动集合不可用',
      ]) {
        if (initial === 'unreadable') expect(result.output).toContain(text);
        else expect(result.output).not.toContain(text);
      }
      expect(result.output).toContain(
        '工作树复核: 未验证 — 门禁后的状态不可用 — ',
      );
      expect(result.output).toContain('不能确认改动集合完整');
      expect(result.output).toContain('blocked/');
      expect(result.output).toContain(unconfirmed);
      expect(result.exitCode).toBe(1);
    } finally {
      if (existsSync(blocked)) chmodSync(blocked, 0o700);
      repo.cleanup();
    }
  },
);

test('CLI does not count an unreadable ignored directory as an enumeration gap', async () => {
  const repo = fixture();
  const locked = join(repo.root, 'node_modules', 'locked');
  try {
    mkdirSync(locked);
    chmodSync(locked, 0);
    const result = await repo.run('--expect', '');
    expect(result.output).toContain('工作树复核: 通过');
    expect(result.exitCode).toBe(0);
  } finally {
    if (existsSync(locked)) chmodSync(locked, 0o700);
    repo.cleanup();
  }
});

test.each([
  ['GIT_TRACE', { GIT_TRACE: '1' }, '', false],
  [
    'other GIT_TRACE_* keys',
    { GIT_TRACE_SETUP: '1', GIT_TRACE_PERFORMANCE: '1' },
    '',
    false,
  ],
  [
    'GIT_TRACE2 targets',
    { GIT_TRACE2: '1', GIT_TRACE2_PERF: '1', GIT_TRACE2_EVENT: '1' },
    '',
    false,
  ],
  [
    'trace2 targets in global config',
    {},
    '[trace2]\n\tnormalTarget = 1\n\tperfTarget = 1\n\teventTarget = 1\n',
    false,
  ],
  [
    'GIT_TRACE does not mask an unreadable directory',
    { GIT_TRACE: '1' },
    '',
    true,
  ],
] as const)(
  'CLI judges the worktree normally when the caller enables Git tracing (%s)',
  async (_name, trace, globalConfig, unreadable) => {
    const config = mkdtempSync(join(tmpdir(), 'mud-verify-config-'));
    try {
      writeFileSync(join(config, 'gitconfig'), globalConfig);
      // 门禁里的 git 仍继承调用方环境，借此确认追踪确已开启，避免用例空转。
      const traced = 'test -n "$(git status --porcelain 2>&1 >/dev/null)"';
      const repo = fixture({
        env: { ...trace, GIT_CONFIG_GLOBAL: join(config, 'gitconfig') },
        gateAction: {
          gate: 'lint',
          command: unreadable
            ? `${traced} && mkdir blocked && chmod 000 blocked`
            : traced,
        },
      });
      const blocked = join(repo.root, 'blocked');
      try {
        repo.write('tracked.ts', 'export const value = 2;\n');
        const result = await repo.run('--expect', 'tracked.ts');
        expect(result.output).toContain('- lint: 通过');
        if (unreadable) {
          expect(result.output).toContain(
            '工作树复核: 未验证 — 门禁后的状态不可用 — ',
          );
          expect(result.output).toContain('blocked/');
          expect(result.output).toContain(unconfirmed);
          expect(result.exitCode).toBe(1);
        } else {
          expect(result.output).toContain('工作树复核: 通过');
          expect(result.output).toContain('结论: 已验证；exit=0');
          expect(result.exitCode).toBe(0);
        }
      } finally {
        if (existsSync(blocked)) chmodSync(blocked, 0o700);
        repo.cleanup();
      }
    } finally {
      rmSync(config, { recursive: true, force: true });
    }
  },
);

test('CLI discloses that the caller expectation requires coordinator trust', async () => {
  const repo = fixture();
  try {
    const result = await repo.run('--expect', '');
    expect(result.output).toContain('预期来源：调用方提供，未独立验证');
    expect(result.output).toContain('预期清单须由协调者提供');
    expect(result.exitCode).toBe(0);
  } finally {
    repo.cleanup();
  }
});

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
    'eslint directive',
    ['// eslint-', 'disable-next-line'].join(''),
    'suppression',
  ],
  ['oxlint directive', ['/* oxlint-', 'disable */'].join(''), 'suppression'],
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
  'CLI discloses each conditional test without treating it as a violation (accepted=%s)',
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
          expect(result.output).toContain(`${JSON.stringify(path)}:${line} [`);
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

test('CLI redacts complete quoted credentials in a failed command excerpt', async () => {
  const key = ['API_', 'TO', 'KEN'].join('');
  const value = crypto.randomUUID();
  const suffix = crypto.randomUUID();
  const repo = fixture({
    failGate: 'test',
    testOutput: `error: ${key} = "${value} ${suffix}"\n`,
  });
  try {
    const result = await repo.run('--expect', '');
    expect(result.output).toContain(`${key} = [已隐藏]`);
    expect(result.output).not.toContain(value);
    expect(result.output).not.toContain(suffix);
    expect(result.output).toContain('## 测试计数汇总');
    expect(result.exitCode).toBe(1);
  } finally {
    repo.cleanup();
  }
});

test.each([
  ['unrecognised output', 'completed without a summary\n'],
  ['incomplete summary', ' 2 pass\nRan 2 tests across 1 file. [1ms]\n'],
  [
    'inconsistent total',
    ' 2 pass\n 0 fail\nRan 8 tests across 1 file. [1ms]\n',
  ],
])('CLI marks counts as unparsed: %s', async (_name, testOutput) => {
  const repo = fixture({ testOutput });
  try {
    const result = await repo.run('--expect', '');
    expect(result.output).toContain('测试计数: 未解析');
    expect(result.output).not.toContain('pass=0 / fail=0 / skip=0');
    expect(result.exitCode).toBe(1);
  } finally {
    repo.cleanup();
  }
});

test('CLI explicitly accepts a clean tree and does not modify it', async () => {
  const repo = fixture();
  try {
    const before = repo.git('status', '--porcelain', '-uall');
    const result = await repo.run('--expect', '');
    expect(result.output).toContain('无改动');
    expect(result.output).toContain('预期 0，实际 0；完全一致');
    expect(result.output).toContain('pass=2 / fail=0 / skip=0 / 总数=2');
    expect(result.output).toContain('结论: 已验证；exit=0');
    expect(result.exitCode).toBe(0);
    expect(repo.git('status', '--porcelain', '-uall')).toBe(before);
  } finally {
    repo.cleanup();
  }
});

test('CLI reports skip counts without claiming skipped coverage was verified', async () => {
  const repo = fixture({
    testOutput: ' 2 pass\n 1 skip\n 0 fail\nRan 3 tests across 1 file. [1ms]\n',
  });
  try {
    const result = await repo.run('--expect', '');
    expect(result.output).toContain('pass=2 / fail=0 / skip=1 / 总数=3');
    expect(result.output).toContain('跳过的测试范围: 未验证');
    expect(result.exitCode).toBe(1);
  } finally {
    repo.cleanup();
  }
});

test('CLI preserves a failed gate diagnostic and still runs later gates in order', async () => {
  const repo = fixture({ failGate: 'lint' });
  try {
    const result = await repo.run('--expect', '');
    expect(result.output).toContain('lint: 失败；exit=7；耗时=');
    expect(result.output).toContain('fixture diagnostic: lint failed');
    expect(result.output.indexOf('- fmt:check:')).toBeLessThan(
      result.output.indexOf('- lint:'),
    );
    expect(result.output.indexOf('- lint:')).toBeLessThan(
      result.output.indexOf('- typecheck:'),
    );
    expect(result.output.indexOf('- typecheck:')).toBeLessThan(
      result.output.indexOf('- test:'),
    );
    expect(result.output).toContain('pass=2 / fail=0 / skip=0');
    expect(result.exitCode).toBe(1);
  } finally {
    repo.cleanup();
  }
});

test('CLI reports fail counts even when the test command exits zero', async () => {
  const repo = fixture({
    testOutput: ' 1 pass\n 1 fail\nRan 2 tests across 1 file. [1ms]\n',
  });
  try {
    const result = await repo.run('--expect', '');
    expect(result.output).toContain('pass=1 / fail=1 / skip=0');
    expect(result.exitCode).toBe(1);
  } finally {
    repo.cleanup();
  }
});

test('CLI reports missing expectation configuration instead of silently accepting it', async () => {
  const repo = fixture();
  try {
    const result = await repo.run();
    expect(result.output).toContain('未验证 — 未配置预期文件集合');
    expect(result.exitCode).toBe(1);
  } finally {
    repo.cleanup();
  }
});

test('CLI reports a missing expectation file as unverified', async () => {
  const repo = fixture();
  try {
    const result = await repo.run('--expect-file', 'absent.txt');
    expect(result.output).toContain('## 预期文件集合\n未验证');
    expect(result.output).toContain('absent.txt');
    expect(result.exitCode).toBe(1);
  } finally {
    repo.cleanup();
  }
});

test('CLI accepts an exact list file and distinguishes modified, added and untracked paths', async () => {
  const repo = fixture();
  try {
    repo.write('tracked.ts', 'export const value = 2;\n');
    repo.write('added.ts', 'export {};\n');
    repo.git('add', 'added.ts');
    repo.write('untracked space.txt', 'hello\n');
    repo.write(
      'node_modules/expected.txt',
      'tracked.ts\r\nadded.ts\r\nuntracked space.txt\r\n',
    );
    const result = await repo.run('--expect-file', 'node_modules/expected.txt');
    expect(result.output).toContain('已修改 [ M]: "tracked.ts"');
    expect(result.output).toContain('新增（已暂存） [A ]: "added.ts"');
    expect(result.output).toContain('未跟踪 [??]: "untracked space.txt"');
    expect(result.output).toContain('相对 HEAD 行数: +2 / -1');
    expect(result.output).toContain('预期 3，实际 3；完全一致');
    expect(result.exitCode).toBe(0);
  } finally {
    repo.cleanup();
  }
});

test('CLI includes both paths of a staged rename', async () => {
  const repo = fixture();
  try {
    repo.git('mv', 'tracked.ts', 'renamed.ts');
    const result = await repo.run('--expect', 'tracked.ts,renamed.ts');
    expect(result.output).toContain('重命名目标 [R ]: "renamed.ts"');
    expect(result.output).toContain('已删除 [D ]: "tracked.ts"');
    expect(result.output).toContain('预期 2，实际 2；完全一致');
    expect(result.exitCode).toBe(0);
  } finally {
    repo.cleanup();
  }
});

test('CLI fixtures ignore GIT_DIR and GIT_INDEX_FILE from a linked worktree hook', async () => {
  const host = fixture({ trackedText: 'export const host = true;\n' });
  const linked = mkdtempSync(join(tmpdir(), 'mud-verify-linked-'));
  try {
    host.git('-c', 'core.hooksPath=/dev/null', 'worktree', 'add', '-q', linked);
    const gitDir = host
      .git('-C', linked, 'rev-parse', '--absolute-git-dir')
      .trim();
    const before = snapshot(host.root);
    const repo = fixture({
      env: { GIT_DIR: gitDir, GIT_INDEX_FILE: join(gitDir, 'index') },
    });
    try {
      repo.git('mv', 'tracked.ts', 'renamed.ts');
      const result = await repo.run('--expect', 'tracked.ts,renamed.ts');
      expect(snapshot(host.root)).toEqual(before);
      expect(result.output).toContain('预期 2，实际 2；完全一致');
      expect(result.exitCode).toBe(0);
    } finally {
      repo.cleanup();
    }
  } finally {
    host.cleanup();
    rmSync(linked, { recursive: true, force: true });
  }
});

test('CLI reports version and database preconditions truthfully', async () => {
  const repo = fixture({ env: { MUD_TEST_POSTGRES_URL: undefined } });
  try {
    repo.write('.bun-version', '0.0.0');
    const result = await repo.run('--expect', '.bun-version');
    expect(result.output).toContain('不匹配，目标版本下未验证');
    expect(result.output).toContain('PostgreSQL 测试范围: 未验证');
    expect(result.output).toContain('- test: 通过');
    expect(result.exitCode).toBe(1);
  } finally {
    repo.cleanup();
  }
});

test('CLI does not launch gates when a declared dependency is missing', async () => {
  const repo = fixture({
    dependencies: { 'fixture-missing-package': '1.0.0' },
  });
  try {
    const result = await repo.run('--expect', '');
    expect(result.output).toContain(
      '依赖: 未验证 — 缺少 fixture-missing-package',
    );
    for (const gate of ['fmt:check', 'lint', 'typecheck', 'test']) {
      expect(result.output).toContain(`${gate}: 未验证；exit=未启动；耗时=0ms`);
    }
    expect(result.output).toContain('pass / fail / skip: 未解析');
    expect(result.exitCode).toBe(1);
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

test.each([false, true])(
  'CLI retains each skipped capability gap (accepted=%s)',
  async (accept) => {
    const reason =
      'SQLite snapshotRead cannot be verified: :memory: is connection-local; this is a capability gap, not verified coverage';
    const repo = fixture({
      testOutput: `(skip) ${reason}\n\n 2 pass\n 1 skip\n 0 fail\nRan 3 tests across 1 file. [1ms]\n`,
    });
    try {
      const result = await repo.run(
        '--expect',
        '',
        ...(accept ? ['--allow-unverified'] : []),
      );
      expect(result.output).toContain(reason);
      expect(result.output).toContain('存在 1 项未验证');
      expect(result.output).toContain(
        accept ? '已由调用方接受' : '未获调用方接受',
      );
      expect(result.output).not.toContain('结论: 已验证');
      expect(result.exitCode).toBe(accept ? 0 : 1);
    } finally {
      repo.cleanup();
    }
  },
);

test('CLI permits an explicitly accepted missing database environment', async () => {
  const repo = fixture({ env: { MUD_TEST_POSTGRES_URL: undefined } });
  try {
    const result = await repo.run('--expect', '', '--allow-unverified');
    expect(result.output).toContain('PostgreSQL 测试范围: 未验证');
    expect(result.output).toContain('MUD_TEST_POSTGRES_URL 未设置或为空');
    expect(result.output).toContain('存在 1 项未验证，已由调用方接受');
    expect(result.exitCode).toBe(0);
  } finally {
    repo.cleanup();
  }
});

test('CLI treats a whitespace-only database URL as set, like the test guard', async () => {
  const repo = fixture({ env: { MUD_TEST_POSTGRES_URL: ' ' } });
  try {
    const result = await repo.run('--expect', '');
    expect(result.output).toContain('PostgreSQL: MUD_TEST_POSTGRES_URL 已设置');
    expect(result.exitCode).toBe(0);
  } finally {
    repo.cleanup();
  }
});

test.each([
  'expectation',
  'gate',
  'counts',
  'test failures',
  'staged divergence',
] as const)(
  'CLI cannot accept a hard failure with the unverified flag (%s)',
  async (failure) => {
    const repo = fixture({
      failGate: failure === 'gate' ? 'lint' : undefined,
      testOutput:
        failure === 'counts'
          ? 'no summary\n'
          : failure === 'test failures'
            ? ' 1 pass\n 1 fail\nRan 2 tests across 1 file. [1ms]\n'
            : undefined,
    });
    try {
      if (failure === 'expectation')
        repo.write('unexpected.ts', 'export {};\n');
      if (failure === 'staged divergence') {
        repo.write('tracked.ts', ['const value: an', 'y = 2;\n'].join(''));
        repo.git('add', 'tracked.ts');
        repo.write('tracked.ts', 'export const value = 2;\n');
      }
      const result = await repo.run(
        '--expect',
        failure === 'staged divergence' ? 'tracked.ts' : '',
        '--allow-unverified',
      );
      expect(result.output).toContain('结论: 未通过');
      expect(result.exitCode).toBe(1);
    } finally {
      repo.cleanup();
    }
  },
);

test('CLI runs an explicit test path without launching the full test script', async () => {
  const repo = fixture();
  try {
    repo.write(
      'scoped.test.ts',
      'import { test } from "bun:test";\ntest("scoped", () => {});\n',
    );
    const result = await repo.run(
      '--expect',
      'scoped.test.ts',
      '--test-paths',
      'scoped.test.ts',
      '--allow-unverified',
    );
    expect(result.output).toContain('pass=1 / fail=0 / skip=0 / 总数=1');
    expect(result.output).toContain('全仓测试未运行');
    expect(result.output).toContain('已由调用方接受');
    expect(result.exitCode).toBe(0);
  } finally {
    repo.cleanup();
  }
});

test('CLI rejects unknown arguments and paths outside the repository', async () => {
  const repo = fixture();
  try {
    expect((await repo.run('--unknown')).exitCode).toBe(2);
    const result = await repo.run('--expect', '../outside.ts');
    expect(result.output).toContain('预期路径必须位于仓库内');
    expect(result.exitCode).toBe(1);
  } finally {
    repo.cleanup();
  }
});
