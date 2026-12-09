'use client';

import { useCallback, useEffect, useState } from 'react';
import type { AdditionalQuestion, AdditionalQuestionGroup } from '@/lib/driver-additional-questions';

function jobCount(jobs: number): string {
  return jobs === 1 ? '1 job in the queue' : `${jobs} jobs in the queue`;
}

function gateCount(gates: number[]): string {
  const listed = [...new Set(gates.filter((count) => count > 0))].sort((a, b) => a - b);
  if (listed.length === 0) return 'Step gates are not on these jobs yet';
  if (listed.length === 1) return listed[0] === 1 ? '1 step gate' : `${listed[0]} step gates`;
  const last = listed[listed.length - 1];
  const rest = listed.slice(0, -1).join(', ');
  return `${rest} and ${last} step gates`;
}

/** Additional questions the current job-queue templates require before a job can close. */
export default function DriverAdditionalQuestions() {
  const [groups, setGroups] = useState<AdditionalQuestionGroup[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const [savingKey, setSavingKey] = useState<string | null>(null);

  const load = useCallback(async () => {
    setError(null);
    const res = await fetch('/api/admin/driver-additional-questions', { cache: 'no-store' });
    const data = await res.json();
    if (!res.ok) throw new Error(data?.error ?? res.statusText);
    setGroups(Array.isArray(data?.groups) ? (data.groups as AdditionalQuestionGroup[]) : []);
  }, []);

  useEffect(() => {
    let cancelled = false;
    load()
      .catch((err) => {
        if (!cancelled) setError(err instanceof Error ? err.message : String(err));
      })
      .finally(() => {
        if (!cancelled) setLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [load]);

  async function refresh() {
    setLoading(true);
    try {
      await load();
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setLoading(false);
    }
  }

  async function toggle(account: string, template: string, question: AdditionalQuestion) {
    if (!question.captureKey) return;
    const token = `${account}\0${template}\0${question.fieldKey}`;
    setSavingKey(token);
    setError(null);
    const next = !question.enabled;
    setGroups((current) =>
      current.map((group) =>
        group.account !== account
          ? group
          : {
              ...group,
              templates: group.templates.map((item) =>
                item.template !== template
                  ? item
                  : {
                      ...item,
                      questions: item.questions.map((row) =>
                        row.fieldKey === question.fieldKey ? { ...row, enabled: next } : row,
                      ),
                    },
              ),
            },
      ),
    );
    try {
      const res = await fetch('/api/admin/driver-additional-questions', {
        method: 'PATCH',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ account, template, fieldKey: question.fieldKey, enabled: next }),
      });
      const data = await res.json();
      if (!res.ok) throw new Error(data?.error ?? res.statusText);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
      await load().catch(() => undefined);
    } finally {
      setSavingKey(null);
    }
  }

  return (
    <div className="mt-3 max-w-3xl">
      <p className="text-sm font-medium text-zinc-900 dark:text-zinc-100">Additional questions</p>
      <p className="mt-0.5 text-xs text-zinc-500">
        Read from the Delegat and Others jobs in the queue, grouped by client and template. These are the fields a template still requires after step 0. Turn one on to show it in the header above step 0. The template still needs an answer before VWork will close the job.
      </p>
      <button
        type="button"
        disabled={loading}
        onClick={() => void refresh()}
        className="mt-3 rounded border border-zinc-300 px-3 py-1.5 text-sm disabled:opacity-50 dark:border-zinc-600"
      >
        {loading ? 'Reading the APIs…' : 'Refresh from the APIs'}
      </button>
      {error && <p className="mt-3 text-sm text-red-700 dark:text-red-300">{error}</p>}
      {!loading && groups.length === 0 && (
        <p className="mt-3 text-sm text-zinc-600 dark:text-zinc-300">No templates are in the job queue.</p>
      )}
      <div className="mt-4 flex flex-col gap-4">
        {groups.map((group) => (
          <section key={group.account} className="rounded-lg border border-zinc-200 bg-white p-3 dark:border-zinc-700 dark:bg-zinc-900">
            <h3 className="text-sm font-semibold text-zinc-900 dark:text-zinc-100">{group.label}</h3>
            <div className="mt-3 flex flex-col gap-3">
              {group.templates.map((item) => (
                <div key={item.template} className="rounded-md border border-zinc-200 px-3 py-2 dark:border-zinc-700">
                  <p className="text-sm font-medium text-zinc-900 dark:text-zinc-100">{item.template}</p>
                  <p className="text-xs text-zinc-500">
                    {jobCount(item.jobs)} · {gateCount(item.gates ?? [])}
                  </p>
                  {item.error && <p className="mt-1 text-xs text-red-700 dark:text-red-300">{item.error}</p>}
                  {item.questions.length === 0 ? (
                    <p className="mt-2 text-sm text-zinc-600 dark:text-zinc-300">
                      No extra questions. Closing this job only needs the truck, trailer, and driver from step 0.
                    </p>
                  ) : (
                    <ul className="mt-2 flex flex-col gap-1.5">
                      {item.questions.map((question) => {
                        const token = `${group.account}\0${item.template}\0${question.fieldKey}`;
                        const canShow = question.captureKey != null;
                        return (
                          <li key={question.fieldKey} className="flex items-start gap-2">
                            <label className={`flex min-w-0 flex-1 items-start gap-2 text-sm ${canShow ? 'text-zinc-800 dark:text-zinc-100' : 'text-zinc-500'}`}>
                              <input
                                type="checkbox"
                                className="mt-0.5"
                                checked={canShow && question.enabled}
                                disabled={!canShow || savingKey === token}
                                onChange={() => void toggle(group.account, item.template, question)}
                              />
                              <span>
                                <span className="font-medium">{question.name}</span>
                                <span className="text-zinc-500"> · {question.typeLabel}</span>
                                {!canShow && (
                                  <span className="mt-0.5 block text-xs">
                                    Required to close the job. The phone cannot ask this above step 0.
                                  </span>
                                )}
                              </span>
                            </label>
                          </li>
                        );
                      })}
                    </ul>
                  )}
                </div>
              ))}
            </div>
          </section>
        ))}
      </div>
    </div>
  );
}
