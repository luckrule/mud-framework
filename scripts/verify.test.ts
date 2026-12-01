import { expect, test } from 'bun:test';
import { fixture } from './verify.support.ts';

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
