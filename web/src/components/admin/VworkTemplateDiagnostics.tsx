'use client';

import { useState } from 'react';

type TemplateField = {
  name: string;
  type: string;
  role: 'vineyard name' | 'delivery winery' | '';
};

type TemplateDiagnostic = {
  template: string;
  accounts: string[];
  jobCount: number;
  exampleJobIds: string[];
  steps: string[];
  fields: TemplateField[];
  issues: string[];
};

type Diagnostics = {
  templates: TemplateDiagnostic[];
  jobCount: number;
  truncated: boolean;
  accounts: { label: string; jobs: number; error?: string }[];
  error?: string;
};

export function VworkTemplateDiagnostics() {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [report, setReport] = useState<Diagnostics | null>(null);

  async function analyze() {
    setBusy(true);
    setError(null);
    try {
      const response = await fetch('/api/admin/vwork-api', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ action: 'analyze' }),
      });
      const data = (await response.json()) as Diagnostics;
      if (!response.ok) throw new Error(data.error ?? response.statusText);
      setReport(data);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  }

  const issueCount = report?.templates.filter((row) => row.issues.length > 0).length ?? 0;

  return (
    <div className="mt-4 rounded-lg border border-zinc-200 bg-white p-4 dark:border-zinc-700 dark:bg-zinc-900">
      <div className="flex flex-wrap items-center gap-3">
        <button
          type="button"
          disabled={busy}
          onClick={() => void analyze()}
          className="rounded bg-zinc-900 px-3 py-1.5 text-sm font-medium text-white disabled:opacity-50 dark:bg-zinc-100 dark:text-zinc-900"
        >
          {busy ? 'Analyzing…' : 'Analyze'}
        </button>
        <p className="max-w-3xl text-sm text-zinc-600 dark:text-zinc-300">
          Reads every active job from VWork and groups it by template. Each row lists that template’s steps and custom fields. A template is flagged when it is missing a gate, a vineyard name field, or a delivery winery field.
        </p>
      </div>
      {error && <p className="mt-3 text-sm text-red-700 dark:text-red-300">{error}</p>}
      {report && (
        <>
          <p className="mt-3 text-sm text-zinc-700 dark:text-zinc-200">
            {report.jobCount} active job{report.jobCount === 1 ? '' : 's'} across {report.templates.length} template
            {report.templates.length === 1 ? '' : 's'}. {issueCount} with an issue.
            {report.accounts.map((account) => ` ${account.label}: ${account.error ?? `${account.jobs} jobs`}.`)}
          </p>
          {report.truncated && (
            <p className="mt-1 text-sm text-amber-800 dark:text-amber-200">
              The read stopped at the page limit, so some active jobs are not in this list.
            </p>
          )}
          <div className="mt-3 max-h-[70vh] overflow-auto rounded border border-zinc-200 dark:border-zinc-700">
            <table className="min-w-full text-left text-sm">
              <thead className="sticky top-0 bg-zinc-100 dark:bg-zinc-800">
                <tr>
                  {['Template', 'Jobs', 'Steps', 'Custom fields', 'Issues'].map((heading) => (
                    <th key={heading} className="px-3 py-2 font-medium text-zinc-500">{heading}</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {report.templates.length === 0 ? (
                  <tr>
                    <td colSpan={5} className="px-3 py-4 text-zinc-500">No active jobs.</td>
                  </tr>
                ) : (
                  report.templates.map((row) => (
                    <tr
                      key={`${row.template}\n${row.steps.join('|')}\n${row.fields.map((field) => field.name).join('|')}`}
                      className={`border-t border-zinc-100 align-top dark:border-zinc-800 ${row.issues.length > 0 ? 'bg-red-50 dark:bg-red-950/30' : ''}`}
                    >
                      <td className="px-3 py-2">
                        <div className="font-medium text-zinc-900 dark:text-zinc-100">{row.template}</div>
                        <div className="text-xs text-zinc-500">{row.accounts.join(', ') || '—'}</div>
                        <div className="font-mono text-xs text-zinc-500">{row.exampleJobIds.join(', ')}</div>
                      </td>
                      <td className="px-3 py-2 text-zinc-800 dark:text-zinc-200">{row.jobCount}</td>
                      <td className="px-3 py-2 text-zinc-800 dark:text-zinc-200">
                        {row.steps.length === 0 ? '—' : (
                          <ol className="list-decimal pl-4">
                            {row.steps.map((step, index) => (
                              <li key={`${index}-${step}`}>{step}</li>
                            ))}
                          </ol>
                        )}
                      </td>
                      <td className="px-3 py-2 text-zinc-800 dark:text-zinc-200">
                        {row.fields.length === 0 ? '—' : (
                          <ul className="space-y-0.5">
                            {row.fields.map((field) => (
                              <li key={field.name}>
                                {field.name}
                                <span className="text-zinc-500"> ({field.type})</span>
                                {field.role && <span className="text-emerald-700 dark:text-emerald-400"> · {field.role}</span>}
                              </li>
                            ))}
                          </ul>
                        )}
                      </td>
                      <td className="px-3 py-2 text-red-800 dark:text-red-200">
                        {row.issues.length === 0 ? <span className="text-emerald-700 dark:text-emerald-400">None</span> : (
                          <ul className="space-y-1">
                            {row.issues.map((issue) => (
                              <li key={issue}>{issue}</li>
                            ))}
                          </ul>
                        )}
                      </td>
                    </tr>
                  ))
                )}
              </tbody>
            </table>
          </div>
        </>
      )}
    </div>
  );
}
