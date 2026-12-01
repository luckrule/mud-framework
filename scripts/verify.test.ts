import { expect, test } from 'bun:test';
import { fixture } from './verify.support.ts';

test.each([false, true])(
  'CLI complete report snapshot preserves every byte (accepted=%p)',
  async (accept) => {
    // 缺失依赖让四项门禁耗时固定为 0ms，无需归一化输出就能逐字节比对完整报告。
    const repo = fixture({
      dependencies: { 'fixture-missing-package': '1.0.0' },
      env: {
        MUD_TEST_POSTGRES_URL: undefined,
        GIT_AUTHOR_DATE: '@1700000000 +0000',
        GIT_COMMITTER_DATE: '@1700000000 +0000',
      },
    });
    try {
      repo.write('tracked.ts', 'export const value = 2;\n');
      repo.write(
        'conditional.test.ts',
        ['test.', 'skipIf(true)("conditional", () => {});\n'].join(''),
      );
      const head = repo.git('rev-parse', 'HEAD').trim();
      const acceptance = accept
        ? '已由调用方接受'
        : '未获调用方接受（默认严格）';
      const exitCode = accept ? 0 : 1;
      const expected = `# 变更核验报告
预期来源：调用方提供，未独立验证
预期清单须由协调者提供；工具只能核对集合，不能证明清单可信。
**存在 7 项未验证，${acceptance}**

## 改动范围

git rev-parse HEAD:
${head}

git status --porcelain -uall:
 M tracked.ts
?? conditional.test.ts

git diff --stat:
 tracked.ts | 2 +-
 1 file changed, 1 insertion(+), 1 deletion(-)

git diff HEAD --stat:
 tracked.ts | 2 +-
 1 file changed, 1 insertion(+), 1 deletion(-)
相对 HEAD 行数: +1 / -1；二进制 0（不含未跟踪文件）

实际改动路径: 2
- 未跟踪 [??]: "conditional.test.ts"
- 已修改 [ M]: "tracked.ts"

## 预期文件集合
预期 2，实际 2；完全一致

## 环境前置
Bun: 期望 ${Bun.version}，实际 ${Bun.version} — 匹配
依赖: 未验证 — 缺少 fixture-missing-package
PostgreSQL 测试范围: 未验证 — MUD_TEST_POSTGRES_URL 未设置或为空

## 暂存一致性（门禁前）
暂存一致性: 通过（含暂存改动的路径与工作树一致；扫描及门禁使用工作树）

## 禁止模式扫描
命中 0 项；存在未验证项
- "conditional.test.ts":1:5 [conditional-test] 条件跳过: test.skipIf(true)("conditional", () => {}); — 静态扫描未求值，是否执行及覆盖未验证（合法门控，不是违规）
口径: 相对 HEAD 的新增行（含已暂存及未暂存改动）；未跟踪文件全部视为新增；仅删除的行不扫描。凭据检查原文；类型逃逸、无条件测试标记只检查代码；TS 及 biome/prettier 抑制指令排除字符串；eslint/oxlint lint 豁免由 Oxlint 插件校验；条件跳过逐处列为未验证，接受后也不代表已验证。

## 门禁（顺序执行）
- fmt:check: 未验证；exit=未启动；耗时=0ms — 依赖未就绪
- lint: 未验证；exit=未启动；耗时=0ms — 依赖未就绪
- typecheck: 未验证；exit=未启动；耗时=0ms — 依赖未就绪
- test: 未验证；exit=未启动；耗时=0ms — 依赖未就绪

## 暂存一致性（门禁后）
暂存一致性: 通过（含暂存改动的路径与工作树一致；扫描及门禁使用工作树）

## 工作树复核（门禁后）
工作树复核: 通过（HEAD、改动集合及改动路径的类型、执行位与内容和核验开始时一致）

## 测试计数汇总
pass / fail / skip: 未解析（未运行或输出不符合 Bun 完整汇总格式）

## 未验证项（逐项披露）
存在 7 项未验证，${acceptance}
1. 依赖: 缺少 fixture-missing-package，依赖环境未就绪
2. PostgreSQL 测试范围: MUD_TEST_POSTGRES_URL 未设置或为空，真实数据库范围未验证
3. "conditional.test.ts":1:5 [conditional-test] 条件跳过: test.skipIf(true)("conditional", () => {}); — 静态扫描未求值，是否执行及覆盖未验证（合法门控，不是违规）
4. fmt:check: 依赖未就绪，门禁未启动
5. lint: 依赖未就绪，门禁未启动
6. typecheck: 依赖未就绪，门禁未启动
7. test: 依赖未就绪，门禁未启动

结论: ${accept ? '有条件通过（接受未验证项，不代表已验证）' : '未通过（存在失败、偏差或未接受的未验证项）'}；exit=${exitCode}
`;
      const result = await repo.run(
        '--expect',
        'tracked.ts,conditional.test.ts',
        ...(accept ? ['--allow-unverified'] : []),
      );
      expect(result.stdout).toEqual(Buffer.from(expected));
      expect(result.stderr).toBe('');
      expect(result.exitCode).toBe(exitCode);
    } finally {
      repo.cleanup();
    }
  },
);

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
