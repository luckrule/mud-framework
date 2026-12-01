import { expect, test } from 'bun:test';
import {
  copyFileSync,
  mkdirSync,
  mkdtempSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { delimiter, dirname, join } from 'node:path';

const conditional =
  'CI gates conditionally passed: PostgreSQL 测试范围未验证（进程环境中 MUD_TEST_POSTGRES_URL 未设置或为空；ci.sh 不读取 .env）';

test.each([
  ['set', 'fixture-present', false],
  ['unset', undefined, false],
  ['empty', '', false],
  ['only in .env', undefined, true],
] as const)(
  'CI gates qualify the pass unless the process environment sets the PostgreSQL URL (%s)',
  async (_name, url, dotenv) => {
    // ci.sh 在其上级目录执行门禁；放进临时目录的副本只会运行桩脚本，不会递归运行本仓库门禁。
    const root = mkdtempSync(join(tmpdir(), 'mud-ci-'));
    try {
      mkdirSync(join(root, 'scripts'));
      copyFileSync(
        join(import.meta.dir, 'ci.sh'),
        join(root, 'scripts', 'ci.sh'),
      );
      writeFileSync(
        join(root, 'package.json'),
        JSON.stringify({
          scripts: Object.fromEntries(
            ['fmt:check', 'lint', 'typecheck', 'test'].map((gate) => [
              gate,
              'true',
            ]),
          ),
        }),
      );
      if (dotenv)
        writeFileSync(
          join(root, '.env'),
          'MUD_TEST_POSTGRES_URL=fixture-present\n',
        );
      const child = Bun.spawn(
        ['sh', join(root, 'scripts', 'ci.sh'), '--skip-install'],
        {
          env: {
            ...process.env,
            PATH: [dirname(process.execPath), process.env.PATH].join(delimiter),
            MUD_TEST_POSTGRES_URL: url,
          },
          stdout: 'pipe',
          stderr: 'ignore',
        },
      );
      const [stdout, exitCode] = await Promise.all([
        new Response(child.stdout).text(),
        child.exited,
      ]);
      const full = url === 'fixture-present';
      expect(stdout.trimEnd().split('\n').at(-1)).toBe(
        full ? 'CI gates passed' : conditional,
      );
      expect(stdout.includes('CI gates passed')).toBe(full);
      expect(exitCode).toBe(0);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  },
);
