import { existsSync, readFileSync } from 'node:fs';
import { join } from 'node:path';

export function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

export function manifestAt(path: string): Record<string, unknown> {
  const value: unknown = JSON.parse(readFileSync(path, 'utf8'));
  if (!isRecord(value)) throw new Error('package.json 不是对象');
  return value;
}

export function missingDependencies(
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
