import { createHash } from 'node:crypto';
import { lstatSync, readFileSync, readlinkSync } from 'node:fs';

export interface Change {
  path: string;
  status: string;
}

export interface Snapshot {
  head: string;
  changes: Change[];
  states: Map<string, string>;
  unreadable: string[];
}

export function parseStatus(output: string): Change[] {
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

export function errorCode(error: unknown): string | undefined {
  return error instanceof Error &&
    'code' in error &&
    typeof error.code === 'string'
    ? error.code
    : undefined;
}

export function pathState(path: string): string {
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

export function worktreeChanges(before: Snapshot, after: Snapshot): string[] {
  const paths = [...new Set([...before.states.keys(), ...after.states.keys()])]
    .filter((path) => before.states.get(path) !== after.states.get(path))
    .toSorted()
    .map((path) => JSON.stringify(path));
  return before.head === after.head ? paths : ['HEAD', ...paths];
}

export function changeLabel(status: string): string {
  if (status === '??') return '未跟踪';
  if (status.includes('U') || status === 'AA' || status === 'DD') return '冲突';
  if (status.includes('D')) return '已删除';
  if (status.includes('R')) return '重命名目标';
  if (status.includes('A')) return '新增（已暂存）';
  return '已修改';
}
