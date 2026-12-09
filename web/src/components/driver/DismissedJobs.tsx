'use client';

import { useCallback, useEffect, useState } from 'react';

type DismissedRow = {
  jobId: string;
  dismissedAt: string;
  customer: string | null;
  worker: string | null;
  truckId: string | null;
  driverName: string | null;
  vineyard: string | null;
  winery: string | null;
  plannedStart: string | null;
  status: string | null;
  account: string | null;
  inFeed: boolean;
};

function cell(value: string | null | undefined): string {
  const text = value == null ? '' : String(value).trim();
  return text || '—';
}

function accountLabel(account: string | null): string {
  if (account === 'delegat') return 'Delegat';
  if (account === 'others') return 'Others';
  return cell(account);
}

export function DismissedJobs({
  onChange,
  onAllowed,
}: {
  onChange?: (count: number) => void;
  onAllowed?: () => void;
}) {
  const [rows, setRows] = useState<DismissedRow[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [pendingId, setPendingId] = useState<string | null>(null);
  const [releasing, setReleasing] = useState(false);
  const [note, setNote] = useState<string | null>(null);

  const load = useCallback(() => {
    let cancelled = false;
    setLoading(true);
    setError(null);
    fetch('/api/driver-jobs/dismissed', { cache: 'no-store' })
      .then(async (response) => {
        const data = await response.json();
        if (!response.ok) throw new Error(data?.error ?? response.statusText);
        return data;
      })
      .then((data) => {
        if (cancelled) return;
        const list = Array.isArray(data?.rows) ? (data.rows as DismissedRow[]) : [];
        setRows(list);
        onChange?.(list.length);
      })
      .catch((err) => {
        if (cancelled) return;
        setRows([]);
        setError(err instanceof Error ? err.message : String(err));
      })
      .finally(() => {
        if (!cancelled) setLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [onChange]);

  useEffect(() => load(), [load]);

  async function allow(jobId: string) {
    if (releasing) return;
    setReleasing(true);
    setError(null);
    setNote(null);
    try {
      const response = await fetch('/api/driver-jobs/dismissed', {
        method: 'DELETE',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ jobId }),
      });
      const data = await response.json();
      if (!response.ok || data?.ok !== true) throw new Error(data?.error ?? response.statusText);
      setRows((current) => {
        const next = current.filter((row) => row.jobId !== jobId);
        onChange?.(next.length);
        return next;
      });
      setPendingId(null);
      onAllowed?.();
      if (data.copyError) {
        setNote(`The block is lifted. The queue copy did not finish: ${data.copyError}`);
      } else if (data.requeued) {
        setNote(`${jobId} is back on the job queue.`);
      } else {
        setNote(`${jobId} can be copied again. It returns to the queue when VWork still has it open.`);
      }
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setReleasing(false);
    }
  }

  return (
    <section>
      <h2 className="text-sm font-semibold text-zinc-900 dark:text-zinc-100">Blocked jobs</h2>
      <p className="mt-1 max-w-3xl text-sm text-zinc-600 dark:text-zinc-400">
        These job ids were deleted from the queue and will not be copied back from VWork. Allow reimport lifts that block. An open job still in the feed goes back on the queue now.
      </p>
      {note && <p className="mt-3 text-sm text-zinc-800 dark:text-zinc-200">{note}</p>}
      {error && <p className="mt-3 text-sm text-red-600 dark:text-red-400">{error}</p>}
      {loading ? (
        <p className="mt-4 text-sm text-zinc-600 dark:text-zinc-400">Loading…</p>
      ) : rows.length === 0 ? (
        <p className="mt-4 text-sm text-zinc-600 dark:text-zinc-400">No blocked jobs.</p>
      ) : (
        <div className="mt-4 max-h-[72vh] overflow-auto rounded-lg border border-zinc-200 bg-white dark:border-zinc-700 dark:bg-zinc-900">
          <table className="w-full min-w-[64rem] text-left text-xs">
            <thead className="sticky top-0 z-10 bg-zinc-100 dark:bg-zinc-800">
              <tr className="border-b border-zinc-200 dark:border-zinc-700">
                {['Job ID', 'Blocked', 'Feed', 'Status', 'Account', 'Customer', 'Truck', 'Driver', 'Planned start', 'Winery', 'Vineyard', ''].map((label) => (
                  <th
                    key={label || 'action'}
                    className="border-r border-zinc-200 px-2 py-2 text-xs font-medium text-zinc-500 last:border-r-0 dark:border-zinc-700 dark:text-zinc-400"
                  >
                    {label}
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {rows.map((row) => (
                <tr key={row.jobId} className="border-b border-zinc-100 dark:border-zinc-800">
                  <td className="border-r border-zinc-100 px-2 py-1.5 font-mono text-zinc-900 dark:border-zinc-800 dark:text-zinc-100">{cell(row.jobId)}</td>
                  <td className="border-r border-zinc-100 px-2 py-1.5 font-mono text-zinc-800 dark:border-zinc-800 dark:text-zinc-200">{cell(row.dismissedAt)}</td>
                  <td className="border-r border-zinc-100 px-2 py-1.5 text-zinc-800 dark:border-zinc-800 dark:text-zinc-200">{row.inFeed ? 'In feed' : 'Not in feed'}</td>
                  <td className="border-r border-zinc-100 px-2 py-1.5 text-zinc-800 dark:border-zinc-800 dark:text-zinc-200">{cell(row.status)}</td>
                  <td className="border-r border-zinc-100 px-2 py-1.5 text-zinc-800 dark:border-zinc-800 dark:text-zinc-200">{accountLabel(row.account)}</td>
                  <td className="border-r border-zinc-100 px-2 py-1.5 text-zinc-800 dark:border-zinc-800 dark:text-zinc-200">{cell(row.customer)}</td>
                  <td className="border-r border-zinc-100 px-2 py-1.5 text-zinc-800 dark:border-zinc-800 dark:text-zinc-200">{cell(row.truckId || row.worker)}</td>
                  <td className="border-r border-zinc-100 px-2 py-1.5 text-zinc-800 dark:border-zinc-800 dark:text-zinc-200">{cell(row.driverName)}</td>
                  <td className="border-r border-zinc-100 px-2 py-1.5 font-mono text-zinc-800 dark:border-zinc-800 dark:text-zinc-200">{cell(row.plannedStart)}</td>
                  <td className="border-r border-zinc-100 px-2 py-1.5 text-zinc-800 dark:border-zinc-800 dark:text-zinc-200">{cell(row.winery)}</td>
                  <td className="border-r border-zinc-100 px-2 py-1.5 text-zinc-800 dark:border-zinc-800 dark:text-zinc-200">{cell(row.vineyard)}</td>
                  <td className="px-2 py-1.5 whitespace-nowrap">
                    {pendingId === row.jobId ? (
                      <span className="inline-flex items-center gap-2">
                        <button
                          type="button"
                          disabled={releasing}
                          onClick={() => void allow(row.jobId)}
                          className="font-medium text-blue-700 hover:underline disabled:opacity-40 dark:text-blue-300"
                        >
                          {releasing ? 'Allowing…' : 'Allow'}
                        </button>
                        <button
                          type="button"
                          disabled={releasing}
                          onClick={() => setPendingId(null)}
                          className="text-zinc-500 hover:underline dark:text-zinc-400"
                        >
                          Cancel
                        </button>
                      </span>
                    ) : (
                      <button
                        type="button"
                        onClick={() => {
                          setNote(null);
                          setPendingId(row.jobId);
                        }}
                        className="font-medium text-blue-700 hover:underline dark:text-blue-300"
                      >
                        Allow reimport
                      </button>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      <p className="mt-3 text-xs text-zinc-500 dark:text-zinc-400">
        {loading ? '…' : `${rows.length} blocked job${rows.length === 1 ? '' : 's'}`}
      </p>
    </section>
  );
}
