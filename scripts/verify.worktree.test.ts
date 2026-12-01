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
import { fixture } from './verify.support.ts';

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
