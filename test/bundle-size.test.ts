import { expect, test } from 'vitest';
import { sizeReport } from './packed/bundle-size.ts';

const exact = { name: 'browser', minified: 100, gzip: 60, minifiedLimit: 100, gzipLimit: 60 };

test('a bundle can use its entire budget', () => {
  const report = sizeReport([exact]);
  expect(report.failed).toBe(false);
  expect(report.markdown).toContain('| browser | 100 | 100 | 60 | 60 | Pass |');
});

test('either limit fails the check and the summary still shows every bundle', () => {
  const report = sizeReport([
    { ...exact, minified: 101 },
    { ...exact, name: 'codec', gzip: 61 },
    { ...exact, name: 'TCP' },
  ]);
  expect(report.failed).toBe(true);
  expect(report.markdown).toContain('| browser | 101 | 100 | 60 | 60 | Fail |');
  expect(report.markdown).toContain('| codec | 100 | 100 | 61 | 60 | Fail |');
  expect(report.markdown).toContain('| TCP | 100 | 100 | 60 | 60 | Pass |');
});
