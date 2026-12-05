import { execFileSync } from 'node:child_process';
import { existsSync, readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { API } from 'typescript/sync';
import { getLeadingCommentRanges, getTrailingCommentRanges, SyntaxKind, type Node } from 'typescript/ast';

const disable = /^\s*oxlint-disable(?=[\s-]|$)/u;
const scopedReason =
  /^\s*oxlint-disable-next-line\s+[\w/-]+(?:\s*,\s*[\w/-]+)*\s+--\s+(?:(?:Performance|Developer experience):|Removing (?:it|this suppression) would cost (?:performance|developer experience)[.,])\s+\S/u;

// The beta's enum export is untyped. Validate its values before using them.
const kinds: unknown = SyntaxKind;
if (
  typeof kinds !== 'object' ||
  kinds === null ||
  !('AnyKeyword' in kinds) ||
  typeof kinds.AnyKeyword !== 'number' ||
  !('JSDocAllType' in kinds) ||
  typeof kinds.JSDocAllType !== 'number' ||
  !('JSDocNullableType' in kinds) ||
  typeof kinds.JSDocNullableType !== 'number'
)
  throw new Error('The pinned TypeScript AST API does not expose the required syntax kinds');

const anyKeyword = kinds.AnyKeyword;
const wildcard = kinds.JSDocAllType;
const nullable = kinds.JSDocNullableType;
const requested = process.argv.slice(2);
const filenames = (
  requested.length > 0
    ? requested
    : execFileSync('git', ['ls-files', '--cached', '--others', '--exclude-standard', '-z'], { encoding: 'utf8' })
        .split('\0')
        .filter(
          (filename) =>
            /\.(?:[cm]?[jt]s|[jt]sx)$/.test(filename) &&
            !filename.startsWith('dist/') &&
            !filename.startsWith('.type-fixtures/') &&
            !filename.split('/').includes('node_modules') &&
            existsSync(filename),
        )
).sort();
const diagnostics: { filename: string; line: number; column: number; code: string; severity: string; message: string }[] = [];
const api = new API({ runExternalCode: false });
try {
  for (const filename of filenames) {
    const contents = readFileSync(filename, 'utf8');
    const lease = api.createSourceFile(resolve(filename), contents);
    try {
      const source = lease.sourceFile;
      function report(offset: number, code: string, message: string): void {
        const position = source.getLineAndCharacterOfPosition(offset);
        diagnostics.push({
          filename,
          line: position.line + 1,
          column: position.character + 1,
          code: `type-policy(${code})`,
          severity: 'error',
          message,
        });
      }
      const checkedOffsets = new Set<number>();
      const checkedComments = new Set<number>();
      const seen = new Set<Node>();
      const pending: Node[] = [source];
      while (pending.length > 0) {
        const node = pending.pop();
        if (!node || seen.has(node)) continue;
        seen.add(node);
        const kind: unknown = node.kind;
        const offset = node.getFullStart();
        if (!checkedOffsets.has(offset)) {
          checkedOffsets.add(offset);
          const ranges = [
            ...(getLeadingCommentRanges(contents, offset) ?? []),
            ...(getTrailingCommentRanges(contents, offset) ?? []),
          ];
          for (const { pos, end } of ranges) {
            if (checkedComments.has(pos)) continue;
            checkedComments.add(pos);
            const comment = contents.slice(pos + 2, contents.startsWith('/*', pos) ? end - 2 : end);
            if (comment.includes('\u2014')) report(pos, 'no-em-dash', 'Use a period or a comma in comments.');
            if (disable.test(comment) && !scopedReason.test(comment))
              report(pos, 'suppression-reason', 'Scope the directive to named rules on the next line and explain its cost.');
          }
        }
        // Bare JSDoc ? means any; ?string is a specific nullable type.
        if (kind === anyKeyword || kind === wildcard || (kind === nullable && node.getText(source).trim() === '?')) {
          report(node.getStart(source), 'no-any', 'Use a specific type instead of any or a JSDoc wildcard.');
        }
        // Token-inclusive children retain JSDoc types omitted by childrenIter in the pinned beta.
        pending.push(...node.getChildren(source), ...(node.jsDoc ?? []));
      }
    } finally {
      lease.dispose();
    }
  }
} finally {
  api.close();
}
process.stdout.write(JSON.stringify({ diagnostics, files: filenames.length }) + '\n');
process.exitCode = diagnostics.length > 0 ? 1 : 0;
