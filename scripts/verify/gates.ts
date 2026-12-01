export interface Counts {
  pass: number;
  fail: number;
  skipped: number;
}

export function parseCounts(output: string): Counts | null {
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
