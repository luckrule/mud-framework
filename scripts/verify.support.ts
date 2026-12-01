import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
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

export function fixture(options: FixtureOptions = {}) {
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
    const [bytes, stderr, exitCode] = await Promise.all([
      new Response(child.stdout).arrayBuffer(),
      new Response(child.stderr).text(),
      child.exited,
    ]);
    const stdout = Buffer.from(bytes);
    return { output: stdout.toString() + stderr, stdout, stderr, exitCode };
  };
  return {
    root,
    write,
    git,
    run,
    cleanup: () => rmSync(root, { recursive: true, force: true }),
  };
}
