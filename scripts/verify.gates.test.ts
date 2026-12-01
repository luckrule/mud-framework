import { expect, test } from 'bun:test';
import { fixture } from './verify.support.ts';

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

test.each([false, true])(
  'CLI retains each skipped capability gap (accepted=%p)',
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
