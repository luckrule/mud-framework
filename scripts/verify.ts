import { existsSync, readFileSync } from 'node:fs';
import { isAbsolute, join, normalize, relative, resolve } from 'node:path';
import {
  asError,
  command,
  errorText,
  excerpt,
  gitCommand,
  redact,
} from './verify/command.ts';
import {
  isRecord,
  manifestAt,
  missingDependencies,
} from './verify/environment.ts';
import { parseCounts } from './verify/gates.ts';
import type { Counts } from './verify/gates.ts';
import { scan } from './verify/scan.ts';
import {
  changeLabel,
  errorCode,
  parseStatus,
  pathState,
  worktreeChanges,
} from './verify/snapshot.ts';
import type { Snapshot } from './verify/snapshot.ts';

const usage = `用法: bun scripts/verify.ts [--expect a.ts,b.ts] [--expect-file 清单路径] [--allow-unverified] [--test-paths scripts,packages/example]
路径相对 Git 根目录；清单每行一个路径；空清单或 --expect '' 表示预期无改动。
预期清单须由协调者提供；工具无法独立验证其可信性。
含暂存改动的路径必须与工作树一致，否则拒绝通过；扫描与门禁使用工作树。
门禁前后各取一次快照（HEAD、改动集合及改动路径的类型、执行位与内容）；自身调用 Git 时关闭追踪输出，git status 仍有诊断输出即视为枚举不完整；快照不完整、无法读取或前后不一致时拒绝通过并提示重新核验。
扫描相对 HEAD 的新增行，未跟踪文件视为全部新增；凭据检查原文，类型及测试标记只检查代码，抑制指令不检查字符串；条件跳过逐项列为未验证，凭据片段脱敏。
默认未验证项也退出 1；--allow-unverified 仅接受明确列出的未验证，不放行扫描命中、预期偏差、门禁失败、计数解析失败或工作树复核未通过。
默认执行既有 test 脚本；--test-paths 仅运行指定路径，并将未运行全仓测试列为未验证。
不安装依赖、不修改文件；参数错误退出 2。`;

function expectedPath(root: string, value: string): string {
  const path = normalize(value);
  if (
    isAbsolute(path) ||
    path === '.' ||
    path === '..' ||
    path.startsWith('../')
  ) {
    throw new Error(`预期路径必须位于仓库内: ${JSON.stringify(value)}`);
  }
  return relative(root, resolve(root, path));
}

function options(args: string[]): {
  paths: string[];
  files: string[];
  testPaths: string[];
  configured: boolean;
  allowUnverified: boolean;
} {
  const paths: string[] = [];
  const files: string[] = [];
  const testPaths: string[] = [];
  let configured = false;
  let allowUnverified = false;
  for (let index = 0; index < args.length; index++) {
    const option = args[index];
    if (option === '--allow-unverified') {
      allowUnverified = true;
      continue;
    }
    if (
      option !== '--expect' &&
      option !== '--expect-file' &&
      option !== '--test-paths'
    ) {
      throw new Error(`未知参数: ${option}`);
    }
    const value = args[++index];
    if (value === undefined || value.startsWith('--'))
      throw new Error(`${option} 缺少值`);
    if (option === '--test-paths') {
      const values = value.split(',').map((path) => path.trim());
      if (values.includes('')) throw new Error('--test-paths 不接受空路径');
      testPaths.push(...values);
      continue;
    }
    configured = true;
    if (option === '--expect') {
      if (value !== '')
        paths.push(...value.split(',').map((path) => path.trim()));
    } else {
      files.push(value);
    }
  }
  return { paths, files, testPaths, configured, allowUnverified };
}

async function verify(args: string[]): Promise<number> {
  if (args.length === 1 && args[0] === '--help') {
    process.stdout.write(usage + '\n');
    return 0;
  }
  let config: ReturnType<typeof options>;
  try {
    config = options(args);
  } catch (error) {
    process.stdout.write(`参数错误: ${redact(errorText(error))}\n${usage}\n`);
    return 2;
  }
  const report: string[] = [
    '# 变更核验报告',
    '预期来源：调用方提供，未独立验证',
    '预期清单须由协调者提供；工具只能核对集合，不能证明清单可信。',
  ];
  const unverified: string[] = [];
  let failed = false;
  const rootResult = await gitCommand(process.cwd(), [
    'rev-parse',
    '--show-toplevel',
  ]);
  if (rootResult.exitCode !== 0) {
    process.stdout.write(
      `变更范围: 未验证 — 无法定位 Git 仓库\n${excerpt(rootResult.output)}\n`,
    );
    return 1;
  }
  const root = rootResult.stdout.trim();
  let testPaths: string[];
  try {
    testPaths = [
      ...new Set(config.testPaths.map((path) => expectedPath(root, path))),
    ];
  } catch (error) {
    process.stdout.write(`参数错误: ${redact(errorText(error))}\n${usage}\n`);
    return 2;
  }
  const git = (...argv: string[]) =>
    gitCommand(root, ['--no-pager', '-c', 'color.ui=false', ...argv]);
  const snapshot = async (): Promise<Snapshot> => {
    const [head, status] = await Promise.all([
      git('rev-parse', 'HEAD'),
      git('status', '--porcelain', '-uall', '-z'),
    ]);
    for (const [label, result] of [
      ['git rev-parse HEAD', head],
      ['git status --porcelain -uall -z', status],
    ] as const) {
      if (result.exitCode !== 0)
        throw new Error(
          `${label}: exit=${result.exitCode ?? '未启动'}\n${excerpt(result.output)}`,
        );
    }
    // Git 跳过打不开的目录和 lstat 失败的已跟踪路径时只写诊断且退出 0；诊断文案随 locale 变化、不全带 warning 前缀，所以任何诊断都视为枚举不完整。
    if (status.stderr.trim() !== '')
      throw new Error(
        `git status --porcelain -uall -z: 不能确认改动集合完整（exit=0，但 Git 输出了以下诊断）\n${excerpt(status.stderr)}`,
      );
    const changes = parseStatus(status.stdout);
    const states = new Map<string, string>();
    const unreadable: string[] = [];
    for (const change of changes) {
      try {
        states.set(
          change.path,
          `${change.status} ${pathState(join(root, change.path))}`,
        );
      } catch (error) {
        unreadable.push(
          `${JSON.stringify(change.path)}（${errorCode(error) ?? '读取失败'}）`,
        );
      }
    }
    return { head: head.stdout.trim(), changes, states, unreadable };
  };
  // 改动集合取自这份快照，扫描、比对与门禁后复核面对同一起点，中间没有未覆盖的空档。
  const initial = await snapshot().catch(asError);
  report.push('\n## 改动范围');
  const changes = initial instanceof Error ? null : initial.changes;
  if (initial instanceof Error) {
    failed = true;
    report.push(`改动集合: 未验证 — ${initial.message}`);
  } else {
    report.push(`\ngit rev-parse HEAD:\n${initial.head}`);
  }
  const scopeCommands = [
    ['status', '--porcelain', '-uall'],
    ['diff', '--stat'],
    ['diff', 'HEAD', '--stat'],
    ['diff', 'HEAD', '--numstat', '-z'],
  ];
  const scopeResults = await Promise.all(
    scopeCommands.map((argv) => git(...argv)),
  );
  for (const [index, argv] of scopeCommands.entries()) {
    const result = scopeResults[index];
    const label = `git ${argv.join(' ')}`;
    if (result.exitCode !== 0) {
      failed = true;
      report.push(
        `${label}: 未验证，exit=${result.exitCode ?? '未启动'}\n${excerpt(result.output)}`,
      );
      continue;
    }
    if (argv.includes('--numstat')) {
      let added = 0;
      let deleted = 0;
      let binary = 0;
      for (const record of result.stdout.split('\0')) {
        const match = /^(\d+|-)\t(\d+|-)\t/.exec(record);
        if (!match) continue;
        if (match[1] === '-' || match[2] === '-') binary++;
        else {
          added += Number(match[1]);
          deleted += Number(match[2]);
        }
      }
      report.push(
        `相对 HEAD 行数: +${added} / -${deleted}；二进制 ${binary}（不含未跟踪文件）`,
      );
    } else {
      report.push(
        `\n${label}:\n${redact(result.stdout.trimEnd()) || '（空）'}`,
      );
    }
  }
  if (changes !== null) {
    report.push(
      changes.length === 0 ? '\n无改动' : `\n实际改动路径: ${changes.length}`,
    );
    for (const change of changes) {
      report.push(
        `- ${changeLabel(change.status)} [${change.status}]: ${JSON.stringify(change.path)}`,
      );
      if (changeLabel(change.status) === '冲突') failed = true;
    }
  }

  report.push('\n## 预期文件集合');
  try {
    if (!config.configured)
      throw new Error('未配置预期文件集合（使用 --expect 或 --expect-file）');
    if (changes === null) throw new Error('实际改动集合不可用');
    const values = [...config.paths];
    for (const file of config.files) {
      values.push(
        ...readFileSync(resolve(root, file), 'utf8')
          .split(/\r?\n/)
          .filter((line) => line !== ''),
      );
    }
    const expected = new Set(values.map((path) => expectedPath(root, path)));
    const actual = new Set(changes.map((change) => change.path));
    const extra = [...actual].filter((path) => !expected.has(path)).toSorted();
    const missing = [...expected]
      .filter((path) => !actual.has(path))
      .toSorted();
    report.push(
      `预期 ${expected.size}，实际 ${actual.size}；${extra.length === 0 && missing.length === 0 ? '完全一致' : '不一致'}`,
    );
    for (const path of extra) report.push(`多出: ${JSON.stringify(path)}`);
    for (const path of missing) report.push(`缺少: ${JSON.stringify(path)}`);
    if (extra.length > 0 || missing.length > 0) failed = true;
  } catch (error) {
    failed = true;
    report.push(`未验证 — ${errorText(error)}`);
  }

  report.push('\n## 环境前置');
  try {
    const required = readFileSync(join(root, '.bun-version'), 'utf8').trim();
    const matches = required === Bun.version;
    report.push(
      `Bun: 期望 ${required}，实际 ${Bun.version} — ${matches ? '匹配' : '不匹配，目标版本下未验证'}`,
    );
    if (!matches)
      unverified.push(
        `Bun 版本: 期望 ${required}，实际 ${Bun.version}，目标版本下未验证`,
      );
  } catch (error) {
    const detail = `Bun 版本匹配: 未验证 — ${errorText(error)}`;
    unverified.push(detail);
    report.push(detail);
  }
  let manifest: Record<string, unknown> = {};
  let dependenciesReady = false;
  try {
    manifest = manifestAt(join(root, 'package.json'));
    const missing = missingDependencies(root, manifest);
    dependenciesReady = missing.length === 0;
    report.push(
      dependenciesReady
        ? '依赖: 已安装（直接依赖 package.json 存在；未执行冻结安装）'
        : `依赖: 未验证 — 缺少 ${missing.join(', ')}`,
    );
    if (!dependenciesReady)
      unverified.push(`依赖: 缺少 ${missing.join(', ')}，依赖环境未就绪`);
  } catch (error) {
    failed = true;
    report.push(`依赖清单读取失败 — ${errorText(error)}`);
  }
  // 与 PostgreSQL 测试的 skipIf 条件一致：纯空白也算已设置。
  const databaseReady = (process.env.MUD_TEST_POSTGRES_URL ?? '') !== '';
  report.push(
    databaseReady
      ? 'PostgreSQL: MUD_TEST_POSTGRES_URL 已设置（不输出值；连通性由测试判定）'
      : 'PostgreSQL 测试范围: 未验证 — MUD_TEST_POSTGRES_URL 未设置或为空',
  );
  if (!databaseReady)
    unverified.push(
      'PostgreSQL 测试范围: MUD_TEST_POSTGRES_URL 未设置或为空，真实数据库范围未验证',
    );

  const checkStagedWorktree = async (): Promise<void> => {
    const staged = await git(
      'diff',
      '--cached',
      '--name-status',
      '--no-renames',
      '-z',
    );
    try {
      if (staged.exitCode !== 0) throw new Error(staged.output);
      const records = staged.stdout.split('\0');
      const paths: string[] = [];
      for (let index = 0; index < records.length - 1; index += 2) {
        const status = records[index];
        const path = records[index + 1];
        if (!status || !path) throw new Error('无法解析暂存路径');
        if (status === 'D') {
          if (existsSync(join(root, path))) {
            throw new Error(
              `暂存区与工作树不一致: ${JSON.stringify(path)}（暂存删除后重建）`,
            );
          }
        } else {
          paths.push(path);
        }
      }
      if (paths.length > 0) {
        const diff = await git(
          'diff',
          '--quiet',
          '--exit-code',
          '--',
          ...paths,
        );
        if (diff.exitCode === 1)
          throw new Error('暂存区与工作树不一致，不能用工作树门禁证明暂存内容');
        if (diff.exitCode !== 0) throw new Error(diff.output);
      }
      report.push(
        '暂存一致性: 通过（含暂存改动的路径与工作树一致；扫描及门禁使用工作树）',
      );
    } catch (error) {
      failed = true;
      report.push(`暂存一致性: 未验证 — ${errorText(error)}`);
    }
  };

  report.push('\n## 暂存一致性（门禁前）');
  await checkStagedWorktree();
  report.push('\n## 禁止模式扫描');
  if (changes === null) {
    report.push('未验证 — 实际改动集合不可用');
    failed = true;
  } else {
    const result = await scan(root, changes);
    report.push(
      `命中 ${result.hits} 项${result.unverified.length > 0 ? '；存在未验证项' : ''}`,
    );
    report.push(...result.lines);
    unverified.push(...result.unverified);
    if (result.hits > 0 || result.failed) failed = true;
    report.push(
      '口径: 相对 HEAD 的新增行（含已暂存及未暂存改动）；未跟踪文件全部视为新增；仅删除的行不扫描。凭据检查原文；类型逃逸、无条件测试标记只检查代码；抑制指令排除字符串；条件跳过逐处列为未验证，接受后也不代表已验证。',
    );
  }

  report.push('\n## 门禁（顺序执行）');
  const scripts = isRecord(manifest.scripts) ? manifest.scripts : {};
  if (testPaths.length > 0) {
    const detail = `全仓测试未运行: 调用方限定测试路径为 ${testPaths.join(', ')}，其它目录的测试覆盖未验证`;
    report.push(detail);
    unverified.push(detail);
  }
  const runGate = async (gate: string): Promise<Counts | null> => {
    if (!dependenciesReady) {
      const reason = `${gate}: 依赖未就绪，门禁未启动`;
      unverified.push(reason);
      report.push(`- ${gate}: 未验证；exit=未启动；耗时=0ms — 依赖未就绪`);
      return null;
    }
    const scopedTest = gate === 'test' && testPaths.length > 0;
    if (!scopedTest && typeof scripts[gate] !== 'string') {
      failed = true;
      report.push(`- ${gate}: 失败；exit=未启动；耗时=0ms — 未配置命令`);
      return null;
    }
    const argv = scopedTest
      ? [process.execPath, 'test', ...testPaths.map((path) => `./${path}`)]
      : [process.execPath, 'run', gate];
    if (scopedTest)
      report.push(
        `测试命令: bun test ${testPaths.map((path) => `./${path}`).join(' ')}`,
      );
    const result = await command(root, argv);
    report.push(
      `- ${gate}: ${result.exitCode === 0 ? '通过' : result.exitCode === null ? '未验证' : '失败'}；exit=${result.exitCode ?? '未启动'}；耗时=${result.durationMs}ms`,
    );
    if (result.exitCode === null) {
      unverified.push(`${gate}: 命令未启动 — ${errorText(result.output)}`);
      report.push(excerpt(result.output));
      return null;
    }
    if (result.exitCode !== 0) {
      failed = true;
      report.push(excerpt(result.output));
    }
    if (gate === 'test') {
      const counts = parseCounts(result.output);
      if (counts === null) {
        failed = true;
        report.push(`测试计数: 未解析\n${excerpt(result.output)}`);
      } else {
        if (counts.fail > 0) failed = true;
        const names = [
          ...new Set(
            Bun.stripANSI(result.output)
              .split('\n')
              .filter((line) => line.startsWith('(skip) '))
              .map((line) => line.slice(7).trim()),
          ),
        ];
        for (let index = 0; index < counts.skipped; index++) {
          unverified.push(
            `跳过用例: ${names[index] ?? `第 ${index + 1} 项，测试输出未提供名称或原因`}（runner 标记跳过，不代表已验证）`,
          );
        }
      }
      return counts;
    }
    return null;
  };
  await runGate('fmt:check');
  await runGate('lint');
  await runGate('typecheck');
  const counts = await runGate('test');
  report.push('\n## 暂存一致性（门禁后）');
  await checkStagedWorktree();
  report.push('\n## 工作树复核（门禁后）');
  const final = await snapshot().catch(asError);
  let recheckFailure: string | null = null;
  if (
    initial instanceof Error ||
    final instanceof Error ||
    initial.unreadable.length > 0 ||
    final.unreadable.length > 0
  ) {
    failed = true;
    recheckFailure = '无法完整复核工作树，处理所列原因后重新核验';
    for (const [label, state] of [
      ['核验开始时', initial],
      ['门禁后', final],
    ] as const) {
      if (state instanceof Error)
        report.push(
          `工作树复核: 未验证 — ${label}的状态不可用 — ${state.message}`,
        );
      else if (state.unreadable.length > 0)
        report.push(
          `工作树复核: 未验证 — ${label}无法读取 ${state.unreadable.join('、')}，不能确认内容未变`,
        );
    }
  } else {
    const changed = worktreeChanges(initial, final);
    if (changed.length > 0) {
      failed = true;
      recheckFailure = '核验期间工作树发生变化，请重新核验';
      report.push(
        '工作树复核: 未通过 — 核验期间工作树发生变化，本报告不代表当前内容，请重新核验',
        ...changed.map((item) => `- 变化: ${item}`),
      );
    } else {
      report.push(
        '工作树复核: 通过（HEAD、改动集合及改动路径的类型、执行位与内容和核验开始时一致）',
      );
    }
  }
  report.push('\n## 测试计数汇总');
  report.push(
    counts === null
      ? 'pass / fail / skip: 未解析（未运行或输出不符合 Bun 完整汇总格式）'
      : `pass=${counts.pass} / fail=${counts.fail} / skip=${counts.skipped} / 总数=${counts.pass + counts.fail + counts.skipped}`,
  );
  if (counts !== null && counts.skipped > 0) {
    report.push('跳过的测试范围: 未验证（不得将 skip 当作已验证）');
  }
  report.push('\n## 未验证项（逐项披露）');
  const acceptance =
    unverified.length === 0
      ? '不存在未验证项'
      : `存在 ${unverified.length} 项未验证，${config.allowUnverified ? '已由调用方接受' : '未获调用方接受（默认严格）'}`;
  report.splice(3, 0, `**${acceptance}**`);
  report.push(acceptance);
  for (const [index, detail] of unverified.entries())
    report.push(`${index + 1}. ${detail}`);
  const exitCode =
    failed || (unverified.length > 0 && !config.allowUnverified) ? 1 : 0;
  const conclusion =
    recheckFailure !== null
      ? `未通过（${recheckFailure}）`
      : exitCode !== 0
        ? '未通过（存在失败、偏差或未接受的未验证项）'
        : unverified.length > 0
          ? '有条件通过（接受未验证项，不代表已验证）'
          : '已验证';
  report.push(`\n结论: ${conclusion}；exit=${exitCode}`);
  process.stdout.write(redact(report.join('\n')) + '\n');
  return exitCode;
}

if (import.meta.main) process.exitCode = await verify(process.argv.slice(2));
