'use client';

import { customFieldLines, type CustomFieldLine } from '@/lib/custom-field-lines';

export function linesForJob(
  raw: string | null | undefined,
  names: string[] | null | undefined,
): CustomFieldLine[] {
  return customFieldLines(raw, names ?? []);
}

/** Values already on the job. A link opens from the job screen, not from the job list. */
export default function CustomFieldLines({
  lines,
  tone = 'card',
  links = false,
}: {
  lines: CustomFieldLine[];
  tone?: 'card' | 'job';
  links?: boolean;
}) {
  if (lines.length === 0) return null;
  const label = tone === 'job' ? 'text-[#667085]' : 'text-muted';
  const value = tone === 'job' ? 'font-medium text-[#1c2430]' : 'font-medium text-ink';
  const link = tone === 'job' ? 'font-medium text-[#175cd3] underline' : 'font-medium text-brand-ink underline';
  return (
    <ul className="flex flex-col gap-0.5">
      {lines.map((line) => (
        <li key={line.name} className="min-w-0 truncate text-sm">
          <span className={label}>{line.name}: </span>
          {line.href && links ? (
            <a href={line.href} target="_blank" rel="noreferrer" className={link} onClick={(event) => event.stopPropagation()}>
              Open
            </a>
          ) : (
            <span className={value}>{line.href ? 'Link' : line.value}</span>
          )}
        </li>
      ))}
    </ul>
  );
}
