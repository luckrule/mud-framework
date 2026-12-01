import { existsSync, lstatSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { LanguageVariant, SyntaxKind } from 'typescript/unstable/ast';
import { createScanner } from 'typescript/unstable/ast/scanner';
import { credentialNames, errorText, gitCommand, redact } from './command.ts';
import type { Change } from './snapshot.ts';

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

export async function scan(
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
