import { execFileSync } from 'node:child_process';
import { readdirSync, readFileSync } from 'node:fs';
import { messagePath } from './messagePath.ts';

export function candidateModels(
  changed: Readonly<{ has: (path: string) => boolean }>,
  modules: readonly (readonly [path: string, model: string])[],
): string[] {
  const models = new Set<string>();
  for (const [path, model] of modules) {
    for (const line of model.split(/\r?\n/u).slice(1)) {
      if (!line.startsWith('\\* ')) break;
      const source = /^\\\* Source: (\S+) \(/u.exec(line)?.[1];
      if (source !== undefined && changed.has(source)) models.add(path);
    }
  }
  return [...models].toSorted();
}

if (import.meta.main) {
  const [base = 'origin/main', head = 'HEAD'] = process.argv.slice(2);
  const paths = new Set(
    execFileSync('git', ['diff', '--name-only', '-z', '--no-renames', '--end-of-options', `${base}...${head}`, '--'], {
      encoding: 'utf8',
    })
      .split('\0')
      .filter(Boolean),
  );
  const modules = readdirSync('verification')
    .filter((name) => name.endsWith('.tla'))
    .map((name): readonly [string, string] => {
      const path = `verification/${name}`;
      return [path, readFileSync(path, 'utf8')];
    });
  const messagePathCandidates: Record<string, readonly string[]> = {};
  for (const [path, functions] of Object.entries(messagePath)) {
    if (paths.has(path)) messagePathCandidates[path] = functions;
  }
  const report = {
    modelCandidates: candidateModels(paths, modules),
    changedVerificationFiles: [...paths].filter((path) => path.startsWith('verification/')),
    messagePathCandidates,
  };
  process.stdout.write(JSON.stringify(report, null, 2) + '\n');
}
