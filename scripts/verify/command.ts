interface CommandResult {
  exitCode: number | null;
  durationMs: number;
  output: string;
  stdout: string;
  stderr: string;
}

export const credentialNames =
  String.raw`pass(?:word|wd)|p` +
  String.raw`wd|sec` +
  String.raw`ret|to` +
  String.raw`ken|api[_-]?key`;

export function errorText(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

export function asError(error: unknown): Error {
  return error instanceof Error ? error : new Error(errorText(error));
}

export function redact(text: string): string {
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

export async function command(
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

export function gitCommand(
  cwd: string,
  args: string[],
): Promise<CommandResult> {
  return command(cwd, ['git', ...args], gitEnv);
}

export function excerpt(output: string): string {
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
