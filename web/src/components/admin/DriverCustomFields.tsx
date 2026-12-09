'use client';

import { useCallback, useEffect, useState } from 'react';
import type { CustomFieldChoice, CustomFieldTemplate } from '@/lib/driver-custom-field-display';

function jobCount(jobs: number): string {
  return jobs === 1 ? '1 job' : `${jobs} jobs`;
}

function sampleText(sample: string | null): string {
  if (!sample) return '';
  if (/^https?:\/\//i.test(sample)) return 'Link';
  return sample.length > 60 ? `${sample.slice(0, 60)}…` : sample;
}

/** Custom fields that already hold a value. Each one can be shown on that template's driver jobs. */
export default function DriverCustomFields() {
  const [templates, setTemplates] = useState<CustomFieldTemplate[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const [savingKey, setSavingKey] = useState<string | null>(null);

  const load = useCallback(async () => {
    setError(null);
    const res = await fetch('/api/admin/driver-custom-fields', { cache: 'no-store' });
    const data = await res.json();
    if (!res.ok) throw new Error(data?.error ?? res.statusText);
    setTemplates(Array.isArray(data?.templates) ? (data.templates as CustomFieldTemplate[]) : []);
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

  async function toggle(account: string, template: string, field: CustomFieldChoice) {
    const token = `${account}\0${template}\0${field.name}`;
    setSavingKey(token);
    setError(null);
    const next = !field.enabled;
    setTemplates((current) =>
      current.map((item) =>
        item.account !== account || item.template !== template
          ? item
          : {
              ...item,
              fields: item.fields.map((row) => (row.name === field.name ? { ...row, enabled: next } : row)),
            },
      ),
    );
    try {
      const res = await fetch('/api/admin/driver-custom-fields', {
        method: 'PATCH',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ account, template, fieldName: field.name, enabled: next }),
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
      <p className="text-sm font-medium text-zinc-900 dark:text-zinc-100">Custom fields</p>
      <p className="mt-0.5 text-xs text-zinc-500">
        Each block is a template name from Vwork. That is the name staff set up there. The API under the name is where the template was read, so it can be checked on that account. Turn a field on to show its value for that template. On the job, that value sits above the extra questions, and those questions sit above step 0. The driver can read it. They do not type an answer.
      </p>
      <button
        type="button"
        disabled={loading}
        onClick={() => void refresh()}
        className="mt-3 rounded border border-zinc-300 px-3 py-1.5 text-sm disabled:opacity-50 dark:border-zinc-600"
      >
        {loading ? 'Reading jobs…' : 'Refresh'}
      </button>
      {error && <p className="mt-3 text-sm text-red-700 dark:text-red-300">{error}</p>}
      {!loading && templates.length === 0 && (
        <p className="mt-3 text-sm text-zinc-600 dark:text-zinc-300">No templates have arrived on a job yet.</p>
      )}
      <div className="mt-4 flex flex-col gap-3">
        {templates.map((item) => (
          <section key={`${item.account}\0${item.template}`} className="rounded-lg border border-zinc-200 bg-white p-3 dark:border-zinc-700 dark:bg-zinc-900">
            <h3 className="text-sm font-semibold text-zinc-900 dark:text-zinc-100">{item.template}</h3>
            <p className="text-xs text-zinc-500">
              {item.apiLabel} API · {jobCount(item.jobs)}
            </p>
            {item.fields.length === 0 ? (
              <p className="mt-2 text-sm text-zinc-600 dark:text-zinc-300">
                No extra custom fields on this template yet. Values already kept in their own columns, such as the docket or the weighbridge, are not listed here.
              </p>
            ) : (
              <ul className="mt-2 flex flex-col gap-1.5">
                {item.fields.map((field) => {
                  const token = `${item.account}\0${item.template}\0${field.name}`;
                  const sample = sampleText(field.sample);
                  return (
                    <li key={field.name}>
                      <label className="flex items-start gap-2 text-sm text-zinc-800 dark:text-zinc-100">
                        <input
                          type="checkbox"
                          className="mt-0.5"
                          checked={field.enabled}
                          disabled={savingKey === token}
                          onChange={() => void toggle(item.account, item.template, field)}
                        />
                        <span>
                          <span className="font-medium">{field.name}</span>
                          {sample && <span className="text-zinc-500"> · {sample}</span>}
                        </span>
                      </label>
                    </li>
                  );
                })}
              </ul>
            )}
          </section>
        ))}
      </div>
    </div>
  );
}
