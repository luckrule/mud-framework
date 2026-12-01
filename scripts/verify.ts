import { createHash } from 'node:crypto';
import { existsSync, lstatSync, readFileSync, readlinkSync } from 'node:fs';
import { isAbsolute, join, normalize, relative, resolve } from 'node:path';
import { LanguageVariant, SyntaxKind } from 'typescript/unstable/ast';
import { createScanner } from 'typescript/unstable/ast/scanner';

interface CommandResult {
  exitCode: number | null;
  durationMs: number;
  output: string;
  stdout: string;
  stderr: string;
}

interface Change {
  path: string;
  status: string;
}

interface Counts {
  pass: number;
  fail: number;
  skipped: number;
}

interface Snapshot {
  head: string;
  changes: Change[];
  states: Map<string, string>;
  unreadable: string[];
}

const credentialNames =
  String.raw`pass(?:word|wd)|p` +
  String.raw`wd|sec` +
  String.raw`ret|to` +
  String.raw`ken|api[_-]?key`;

const usage = `用法: bun scripts/verify.ts [--expect a.ts,b.ts] [--expect-file 清单路径] [--allow-unverified] [--test-paths scripts,packages/example]
路径相对 Git 根目录；清单每行一个路径；空清单或 --expect '' 表示预期无改动。
预期清单须由协调者提供；工具无法独立验证其可信性。
含暂存改动的路径必须与工作树一致，否则拒绝通过；扫描与门禁使用工作树。
门禁前后各取一次快照（HEAD、改动集合及改动路径的类型、执行位与内容）；自身调用 Git 时关闭追踪输出，git status 仍有诊断输出即视为枚举不完整；快照不完整、无法读取或前后不一致时拒绝通过并提示重新核验。
扫描相对 HEAD 的新增行，未跟踪文件视为全部新增；凭据检查原文，类型及测试标记只检查代码，抑制指令不检查字符串；条件跳过逐项列为未验证，凭据片段脱敏。
默认未验证项也退出 1；--allow-unverified 仅接受明确列出的未验证，不放行扫描命中、预期偏差、门禁失败、计数解析失败或工作树复核未通过。
默认执行既有 test 脚本；--test-paths 仅运行指定路径，并将未运行全仓测试列为未验证。
不安装依赖、不修改文件；参数错误退出 2。`;

function errorText(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function asError(error: unknown): Error {
  return error instanceof Error ? error : new Error(errorText(error));
}

function redact(text: string): string {
  return Bun.stripANSI(text)
    .replaceAll(
      /-----BEGIN [^-\r\n]*PRIVATE KEY-----[\s\S]*?(?:-----END [^-\r\n]*PRIVATE KEY-----|$)/g,
      '[PRIVATE KEY 已隐藏]',
    )
    .replaceAll(/([a-z][a-z\d+.-]*:\/\/)[^\s/@]+:[^\s/@]*@/gi, '$1[已隐藏]@')
    .replaceAll(
      new RegExp(
        String.raw`(\b[\w-]*(?:` +
          credentialNames +
          String.raw`)[\w-]*["']?\s*[:=]\s*)(?:"(?:\\.|[^"\\\r\n])*"|'(?:\\.|[^'\\\r\n])*'|[^\s,;]+)`,
        'gi',
      ),
      '$1[已隐藏]',
    );
}

async function command(
  cwd: string,
  argv: string[],
  env: Record<string, string | undefined> = process.env,
): Promise<CommandResult> {
  const started = performance.now();
  try {
    const child = Bun.spawn(argv, {
      cwd,
      env: {
        ...env,
        NO_COLOR: '1',
        FORCE_COLOR: '0',
        GIT_OPTIONAL_LOCKS: '0',
      },
      stdin: 'ignore',
      stdout: 'pipe',
      stderr: 'pipe',
    });
    const [stdout, stderr, exitCode] = await Promise.all([
      new Response(child.stdout).text(),
      new Response(child.stderr).text(),
      child.exited,
    ]);
    return {
      exitCode,
      durationMs: Math.round(performance.now() - started),
      stdout,
      stderr,
      output: stdout + '\n' + stderr,
    };
  } catch (error) {
    return {
      exitCode: null,
      durationMs: Math.round(performance.now() - started),
      stdout: '',
      stderr: '',
      output: errorText(error),
    };
  }
}

// 追踪输出写入 stderr，会被快照当成枚举诊断；trace2 还能由系统或全局配置开启，只有对应环境变量取 0 才能覆盖。
const gitEnv = {
  ...Object.fromEntries(
    Object.entries(process.env).filter(
      ([name]) => !name.startsWith('GIT_TRACE'),
    ),
  ),
  GIT_TRACE2: '0',
  GIT_TRACE2_PERF: '0',
  GIT_TRACE2_EVENT: '0',
};

function gitCommand(cwd: string, args: string[]): Promise<CommandResult> {
  return command(cwd, ['git', ...args], gitEnv);
}

function excerpt(output: string): string {
  const lines = redact(output).trim().split('\n');
  const selected = new Set<number>();
  for (let index = 0; index < Math.min(6, lines.length); index++)
    selected.add(index);
  for (
    let index = Math.max(0, lines.length - 18);
    index < lines.length;
    index++
  ) {
    selected.add(index);
  }
  let keyLines = 0;
  for (let index = 0; index < lines.length && keyLines < 16; index++) {
    if (
      /error|fail|warn|未验证|not found|cannot|expected|received/i.test(
        lines[index],
      )
    ) {
      selected.add(index);
      keyLines++;
    }
  }
  return [...selected]
    .toSorted((left, right) => left - right)
    .map((index) => `  ${lines[index].slice(0, 500)}`)
    .join('\n');
}

function parseStatus(output: string): Change[] {
  const records = output.split('\0');
  const changes = new Map<string, string>();
  for (let index = 0; index < records.length; index++) {
    const record = records[index];
    if (record === '') continue;
    if (record.length < 4 || record[2] !== ' ')
      throw new Error('无法解析 Git porcelain');
    const status = record.slice(0, 2);
    changes.set(record.slice(3), status);
    if (/[RC]/.test(status)) {
      const previous = records[++index];
      if (!previous) throw new Error('无法解析重命名源路径');
      if (status.includes('R')) changes.set(previous, 'D ');
    }
  }
  return [...changes]
    .map(([path, status]) => ({ path, status }))
    .toSorted((left, right) =>
      left.path < right.path ? -1 : left.path > right.path ? 1 : 0,
    );
}

function errorCode(error: unknown): string | undefined {
  return error instanceof Error &&
    'code' in error &&
    typeof error.code === 'string'
    ? error.code
    : undefined;
}

function pathState(path: string): string {
  try {
    const info = lstatSync(path);
    if (info.isSymbolicLink()) return `链接 ${readlinkSync(path)}`;
    if (!info.isFile()) return `类型 ${info.mode & 0o170000}`;
    const hash = createHash('sha256').update(readFileSync(path)).digest('hex');
    // Git 只记录属主执行位，其余权限位的变化不改变可提交内容。
    return `${(info.mode & 0o100) === 0 ? '文件' : '可执行文件'} ${hash}`;
  } catch (error) {
    if (errorCode(error) === 'ENOENT') return '不存在';
    throw error;
  }
}

function worktreeChanges(before: Snapshot, after: Snapshot): string[] {
  const paths = [...new Set([...before.states.keys(), ...after.states.keys()])]
    .filter((path) => before.states.get(path) !== after.states.get(path))
    .toSorted()
    .map((path) => JSON.stringify(path));
  return before.head === after.head ? paths : ['HEAD', ...paths];
}

function changeLabel(status: string): string {
  if (status === '??') return '未跟踪';
  if (status.includes('U') || status === 'AA' || status === 'DD') return '冲突';
  if (status.includes('D')) return '已删除';
  if (status.includes('R')) return '重命名目标';
  if (status.includes('A')) return '新增（已暂存）';
  return '已修改';
}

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

function parseCounts(output: string): Counts | null {
  const text = Bun.stripANSI(output).replaceAll('\r', '');
  const summaries = [
    ...text.matchAll(/^Ran (\d+) tests? across \d+ files?\..*$/gm),
  ];
  const summary = summaries.at(-1);
  if (!summary) return null;
  const before = text.slice(0, summary.index);
  const block = before.slice(before.lastIndexOf('\n\n') + 2);
  const counts: Counts = { pass: 0, fail: 0, skipped: 0 };
  const seen = new Set<string>();
  for (const match of block.matchAll(/^\s*(\d+) (pass|fail|skip)\s*$/gm)) {
    const kind = match[2];
    if (seen.has(kind)) return null;
    seen.add(kind);
    if (kind === 'pass') counts.pass = Number(match[1]);
    if (kind === 'fail') counts.fail = Number(match[1]);
    if (kind === 'skip') counts.skipped = Number(match[1]);
  }
  if (!seen.has('pass') || !seen.has('fail')) return null;
  if (counts.pass + counts.fail + counts.skipped !== Number(summary[1]))
    return null;
  return counts;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function manifestAt(path: string): Record<string, unknown> {
  const value: unknown = JSON.parse(readFileSync(path, 'utf8'));
  if (!isRecord(value)) throw new Error('package.json 不是对象');
  return value;
}

function missingDependencies(
  root: string,
  manifest: Record<string, unknown>,
): string[] {
  const missing: string[] = [];
  if (!existsSync(join(root, 'node_modules'))) missing.push('node_modules');
  for (const group of ['dependencies', 'devDependencies']) {
    const dependencies = manifest[group];
    if (!isRecord(dependencies)) continue;
    for (const name of Object.keys(dependencies).toSorted()) {
      if (!existsSync(join(root, 'node_modules', name, 'package.json')))
        missing.push(name);
    }
  }
  return missing;
}

const scanRules = [
  {
    id: 'credential',
    view: 'raw',
    pattern: new RegExp(
      String.raw`(?:` +
        credentialNames +
        String.raw`)["']?\s*[:=]|-----BEGIN [^-\r\n]*PRIVATE KEY-----|[a-z][a-z\d+.-]*:\/\/[^\s/@]+:[^\s/@]*@`,
      'gi',
    ),
  },
  {
    id: 'type-escape',
    view: 'code',
    pattern:
      /:\s*any\b|\bas\s+any\b|<\s*any\s*>|\bany\[\]|\bArray<\s*any\s*>|\bRecord<[^>]*\bany\b/g,
  },
  {
    id: 'suppression',
    view: 'directives',
    pattern:
      /@ts-(?:ignore|expect-error|nocheck)\b|(?:eslint|oxlint)-disable\b|(?:biome|prettier)-ignore\b/g,
  },
  {
    id: 'test-marker',
    view: 'code',
    pattern: /\.\s*(?:skip|only)\s*\(/g,
  },
  {
    id: 'conditional-test',
    view: 'code',
    pattern: /\.\s*skipIf\s*\(/g,
  },
] as const;

function scanViews(text: string) {
  const literals: [number, number][] = [];
  const comments: [number, number][] = [];
  const scanner = createScanner(false, LanguageVariant.Standard, text);
  // 只在明确可开始表达式的位置重扫正则，避免将除法右侧的真实代码隐藏。
  const expressionStarts = new Set([
    SyntaxKind.Unknown,
    SyntaxKind.EqualsToken,
    SyntaxKind.OpenParenToken,
    SyntaxKind.OpenBracketToken,
    SyntaxKind.CommaToken,
    SyntaxKind.ColonToken,
    SyntaxKind.ReturnKeyword,
    SyntaxKind.ThrowKeyword,
    SyntaxKind.EqualsGreaterThanToken,
    SyntaxKind.QuestionToken,
    SyntaxKind.ExclamationToken,
    SyntaxKind.BarBarToken,
    SyntaxKind.AmpersandAmpersandToken,
    SyntaxKind.QuestionQuestionToken,
    SyntaxKind.SemicolonToken,
  ]);
  const templates: number[] = [];
  let braces = 0;
  let previous = SyntaxKind.Unknown;
  for (
    let kind = scanner.scan();
    kind !== SyntaxKind.EndOfFile;
    kind = scanner.scan()
  ) {
    // Markdown 的裸井号需要显式重扫，否则该词法接口会返回零长度标记。
    if (
      kind === SyntaxKind.PrivateIdentifier &&
      scanner.getTokenEnd() === scanner.getTokenStart()
    ) {
      kind = scanner.reScanHashToken();
    }
    if (kind === SyntaxKind.SlashToken && expressionStarts.has(previous)) {
      kind = scanner.reScanSlashToken();
    }
    if (kind === SyntaxKind.CloseBraceToken && templates.at(-1) === braces) {
      kind = scanner.reScanTemplateToken(false);
      if (kind === SyntaxKind.TemplateTail) templates.pop();
    } else if (kind === SyntaxKind.OpenBraceToken) {
      braces++;
    } else if (kind === SyntaxKind.CloseBraceToken) {
      braces--;
    }
    if (kind === SyntaxKind.TemplateHead) templates.push(braces);
    if (
      kind === SyntaxKind.StringLiteral ||
      kind === SyntaxKind.RegularExpressionLiteral ||
      kind === SyntaxKind.NoSubstitutionTemplateLiteral ||
      kind === SyntaxKind.TemplateHead ||
      kind === SyntaxKind.TemplateMiddle ||
      kind === SyntaxKind.TemplateTail
    ) {
      literals.push([scanner.getTokenStart(), scanner.getTokenEnd()]);
    }
    if (
      kind === SyntaxKind.SingleLineCommentTrivia ||
      kind === SyntaxKind.MultiLineCommentTrivia
    ) {
      comments.push([scanner.getTokenStart(), scanner.getTokenEnd()]);
    }
    if (
      kind < SyntaxKind.FirstTriviaToken ||
      kind > SyntaxKind.LastTriviaToken
    ) {
      previous = kind;
    }
  }
  const mask = (spans: [number, number][]): string => {
    let position = 0;
    const parts: string[] = [];
    for (const [start, end] of spans.toSorted(
      (left, right) => left[0] - right[0],
    )) {
      parts.push(
        text.slice(position, start),
        text.slice(start, end).replaceAll(/[^\r\n]/g, ' '),
      );
      position = end;
    }
    parts.push(text.slice(position));
    return parts.join('');
  };
  const starts = [0];
  for (const match of text.matchAll(/\n/g)) starts.push(match.index + 1);
  const location = (position: number) => {
    let low = 0;
    let high = starts.length;
    while (low + 1 < high) {
      const middle = Math.floor((low + high) / 2);
      if (starts[middle] <= position) low = middle;
      else high = middle;
    }
    return { line: low + 1, column: position - starts[low] + 1 };
  };
  return {
    raw: text,
    code: mask([...literals, ...comments]),
    directives: mask(literals),
    location,
  };
}

async function scan(
  root: string,
  changes: Change[],
): Promise<{
  lines: string[];
  unverified: string[];
  hits: number;
  failed: boolean;
}> {
  const lines: string[] = [];
  const unverified: string[] = [];
  let failed = false;
  let hits = 0;
  const diffs = new Map(
    await Promise.all(
      changes
        .filter((change) => change.status !== '??')
        .map(
          async (change) =>
            [
              change.path,
              await gitCommand(root, [
                '--literal-pathspecs',
                '--no-pager',
                'diff',
                '--no-ext-diff',
                '--no-textconv',
                '--no-color',
                '--text',
                '--unified=0',
                '--no-renames',
                'HEAD',
                '--',
                change.path,
              ]),
            ] as const,
        ),
    ),
  );
  for (const change of changes) {
    const label = JSON.stringify(change.path);
    try {
      const path = join(root, change.path);
      if (!existsSync(path) && change.status.includes('D')) {
        lines.push(`- ${label}: 已删除，无新增行可扫描`);
        continue;
      }
      const info = lstatSync(path);
      if (!info.isFile() || info.isSymbolicLink())
        throw new Error('不是普通文件（不跟随符号链接）');
      const bytes = readFileSync(path);
      if (bytes.includes(0)) throw new Error('二进制文件');
      const text = new TextDecoder('utf-8', { fatal: true }).decode(bytes);
      const sourceLines = text.split('\n');
      const additions = new Set<number>();
      if (change.status === '??') {
        for (const index of sourceLines.keys()) additions.add(index + 1);
      } else {
        const diff = diffs.get(change.path);
        if (diff === undefined || diff.exitCode !== 0) {
          failed = true;
          lines.push(
            `- ${label}: 差异读取失败 — ${diff?.output ?? '缺少文件差异结果'}`,
          );
          continue;
        }
        let number: number | undefined;
        for (const line of diff.stdout.split('\n')) {
          const hunk = /^@@ -\d+(?:,\d+)? \+(\d+)(?:,\d+)? @@/.exec(line);
          if (hunk) {
            number = Number(hunk[1]);
          } else if (number !== undefined && line.startsWith('+')) {
            additions.add(number++);
          } else if (number !== undefined && line.startsWith(' ')) {
            number++;
          }
        }
      }
      const views = scanViews(text);
      for (const rule of scanRules) {
        for (const match of views[rule.view].matchAll(rule.pattern)) {
          const start = views.location(match.index);
          const last = views.location(match.index + match[0].length - 1).line;
          let number = start.line;
          while (number <= last && !additions.has(number)) number++;
          if (number > last) continue;
          const line = sourceLines[number - 1];
          const sensitive = new RegExp(scanRules[0].pattern.source, 'i').test(
            line,
          );
          const snippet =
            rule.id === 'credential'
              ? `${match[0].includes('://') ? '连接串' : match[0].includes('PRIVATE KEY') ? '私钥块' : match[0]} [该行内容已隐藏]`
              : sensitive
                ? '[该行内容已隐藏]'
                : redact(line).trim().slice(0, 240);
          if (rule.id === 'conditional-test') {
            const detail = `${label}:${number}:${number === start.line ? start.column : 1} [conditional-test] 条件跳过: ${snippet} — 静态扫描未求值，是否执行及覆盖未验证（合法门控，不是违规）`;
            unverified.push(detail);
            lines.push(`- ${detail}`);
          } else {
            hits++;
            lines.push(`- ${label}:${number} [${rule.id}] ${snippet}`);
          }
        }
      }
    } catch (error) {
      const detail = `${label}: 未验证 — ${errorText(error)}`;
      unverified.push(detail);
      lines.push(`- ${detail}`);
    }
  }
  return { lines, unverified, hits, failed };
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
