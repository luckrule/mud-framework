import { expect, test } from 'bun:test';
import { join } from 'node:path';

const fixture = join(import.meta.dir, 'storage-contract.support.ts');
async function failingCases(defect: string): Promise<string[]> {
  const child = Bun.spawn([process.execPath, 'test', fixture], {
    env: {
      ...process.env,
      NO_COLOR: '1',
      FORCE_COLOR: '0',
      MUD_STORAGE_CONTRACT_DEFECT: defect,
    },
    stdin: 'ignore',
    stdout: 'pipe',
    stderr: 'pipe',
  });
  const [stdout, stderr] = await Promise.all([
    new Response(child.stdout).text(),
    new Response(child.stderr).text(),
    child.exited,
  ]);
  const output = Bun.stripANSI(stdout + stderr);
  expect(output, 'the fixture must run the contract').toMatch(
    /^Ran [1-9]\d* tests? across 1 file/m,
  );
  const failed = new Set<string>();
  for (const [, name] of output.matchAll(
    /^\(fail\) .* > (.+?) \[[\d.]+m?s\]$/gm,
  )) {
    failed.add(name);
  }
  expect(
    Number(/^ *(\d+) fail$/m.exec(output)?.[1]),
    'every failure must be attributed to a contract case',
  ).toBe(failed.size);
  return [...failed].toSorted();
}

test.each([
  [
    'second entity autocommits',
    ['contract: a failed full transaction must roll back every write'],
  ],
  [
    'second entity loses its writes',
    [
      'contract: a successful callback must commit and return its original result',
    ],
  ],
])('the contract rejects a backend whose %s', async (defect, expected) => {
  expect(await failingCases(defect)).toEqual(expected.toSorted());
});

test('the contract rejects unenforced or non-atomic unique constraints', async () => {
  expect(await failingCases('UNIQUE constraints are not enforced')).toEqual(
    [
      'contract: query must propagate a UNIQUE constraint violation as the original driver error',
      'contract: execute must propagate a UNIQUE constraint violation as the original driver error',
    ].toSorted(),
  );
  expect(
    await failingCases('unique violations replace the existing row'),
  ).toEqual(
    [
      'contract: query must propagate a primary key violation as the original driver error',
      'contract: execute must propagate a primary key violation as the original driver error',
      'contract: query must propagate a UNIQUE constraint violation as the original driver error',
      'contract: execute must propagate a UNIQUE constraint violation as the original driver error',
    ].toSorted(),
  );
});
