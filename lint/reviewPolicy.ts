import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';

const branchKind = /^(?:feat|fix|docs|test|refactor|perf|chore|ci|deps|types|research|spike)\/\S+$/u;
const toolName = /(?:^|[/-])(?:claude|codex|copilot|cursor|devin|chatgpt)(?:$|[/-])/iu;
const attribution =
  /^\s*(?:co-authored-by\s*:|(?:generated|written|authored|created)\s+(?:by|with|using)\s+(?:ai\b|claude\b|codex\b|copilot\b|cursor\b|devin\b|gpt\b|chatgpt\b))/imu;

export function branchProblem(branch: string): string | undefined {
  if (!branchKind.test(branch) || toolName.test(branch))
    return `Name "${branch}" for its change with a kind prefix and no tool or agent name.`;
  return undefined;
}

export function commitProblem(message: string): string | undefined {
  if (attribution.test(message)) return 'Describe the change without an attribution line.';
  if (/https?:\/\/[^/\s]+\/sessions\/[^\s]+/iu.test(message)) return 'Do not link an agent session in a commit message.';
  if (message.includes('\u2014')) return 'Use a period or a comma in commit messages.';
  return undefined;
}

function bodyLines(body: string): string[] {
  let fence = '';
  const lines: string[] = [];
  for (const line of body.split(/\r?\n/u)) {
    const marker = /^ {0,3}(`{3,}|~{3,})(.*)$/u.exec(line);
    const run = marker?.[1];
    if (fence !== '') {
      if (run?.startsWith(fence) === true && marker?.[2]?.trim() === '') fence = '';
    } else if (run !== undefined) {
      fence = run;
    } else {
      lines.push(line);
    }
  }
  return lines;
}

export function bodyProblems(body: string): string[] {
  const sections = new Map<string, string[]>();
  const problems: string[] = [];
  let section: string[] | undefined;
  for (const line of bodyLines(body)) {
    if (!/^(?: {4}|\t)/u.test(line) && line.replaceAll(/`[^`]*`/gu, '').includes('\u2014')) {
      if (!problems.includes('Use a period or a comma in pull request prose.'))
        problems.push('Use a period or a comma in pull request prose.');
    }
    const heading = /^ {0,3}#{1,2}\s+(.+?)\s*#*\s*$/u.exec(line)?.[1];
    if (heading !== undefined) {
      section = [];
      sections.set(heading, section);
    } else {
      section?.push(line);
    }
  }
  for (const name of ['Summary', 'Evidence', 'Merge danger']) {
    if (sections.get(name)?.some((line) => line.trim().length > 0) !== true) problems.push(`Add a nonempty "${name}" section.`);
  }
  const risk = sections.get('Merge danger')?.map((line) => line.replaceAll('**', '')) ?? [];
  if (!risk.some((line) => /^\s*(?:[-*]\s+)?Door:\s*(?:one-way|two-way)\b/iu.test(line)))
    problems.push('State whether the Door is one-way or two-way under Merge danger.');
  if (!risk.some((line) => /^\s*(?:[-*]\s+)?Blast radius:\s*\S/iu.test(line)))
    problems.push('State the Blast radius under Merge danger.');
  return problems;
}

interface PullRequest {
  readonly branch: string;
  readonly head: string;
  readonly base: string;
  readonly body: string;
}

function readPullRequest(path: string): PullRequest {
  const event: unknown = JSON.parse(readFileSync(path, 'utf8'));
  if (
    typeof event !== 'object' ||
    event === null ||
    !('pull_request' in event) ||
    typeof event.pull_request !== 'object' ||
    event.pull_request === null
  )
    throw new Error('Expected a pull_request event.');
  const pr = event.pull_request;
  if (
    !('head' in pr) ||
    typeof pr.head !== 'object' ||
    pr.head === null ||
    !('ref' in pr.head) ||
    typeof pr.head.ref !== 'string' ||
    !('sha' in pr.head) ||
    typeof pr.head.sha !== 'string' ||
    !/^[a-f\d]{40}$/u.test(pr.head.sha) ||
    !('base' in pr) ||
    typeof pr.base !== 'object' ||
    pr.base === null ||
    !('sha' in pr.base) ||
    typeof pr.base.sha !== 'string' ||
    !/^[a-f\d]{40}$/u.test(pr.base.sha) ||
    !('body' in pr) ||
    (typeof pr.body !== 'string' && pr.body !== null)
  )
    throw new Error('Expected the pull request head, base and body.');
  return { branch: pr.head.ref, head: pr.head.sha, base: pr.base.sha, body: pr.body ?? '' };
}

if (import.meta.main) {
  const path = process.env['GITHUB_EVENT_PATH'];
  if (path === undefined) throw new Error('Set GITHUB_EVENT_PATH to a pull_request event file.');
  const pr = readPullRequest(path);
  const problems = bodyProblems(pr.body);
  const branch = branchProblem(pr.branch);
  if (branch !== undefined) problems.push(branch);
  const log = execFileSync('git', ['log', '-z', '--format=%h%x00%B', `${pr.base}..${pr.head}`, '--'], { encoding: 'utf8' });
  const entries = log.split('\0');
  for (let index = 0; index + 1 < entries.length; index += 2) {
    const problem = commitProblem(entries[index + 1] ?? '');
    if (problem !== undefined) problems.push(`Commit ${entries[index]}: ${problem}`);
  }
  if (problems.length > 0) {
    process.stderr.write(problems.join('\n') + '\n');
    process.exitCode = 1;
  }
}
