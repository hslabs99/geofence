'use client';

import { useEffect, useState, type ReactNode } from 'react';
import { driverReadWaitMs } from '@/lib/driver-read-schedule';

export type ApproachReading = {
  active?: boolean;
  step?: 2 | 3 | 4 | 5;
  target?: 'vineyard' | 'winery';
  fence?: string | null;
  truck?: string;
  meters?: number | null;
  inside?: boolean;
  beenInside?: boolean;
  proximity?: 'yellow' | 'red' | null;
  crossedAt?: string | null;
  remind?: boolean;
  /** Set while Arrive vineyard is still open and GPS has already been inside the hard fence. */
  speechKey?: 'leaving-vineyard' | 'red-3' | string | null;
  limitMeters?: number;
  gpstimeNz?: string | null;
  fetchedAt?: string | null;
  running?: boolean;
  intervalSeconds?: number;
  serverNowMs?: number;
  nextReadAtMs?: number | null;
  error?: string;
};

/** Polls the next gate's fence distance. Active through the winery arrival and the leave that should end the job. */
export function useJobApproach(jobId: number, done: number) {
  const watching = done === 1 || done === 2 || done === 3 || done === 4;
  const [reading, setReading] = useState<ApproachReading | null>(null);
  const [loading, setLoading] = useState(watching);

  useEffect(() => {
    if (!watching || !jobId) return;
    let cancelled = false;
    let timer: ReturnType<typeof setTimeout> | null = null;

    async function load() {
      try {
        const res = await fetch(`/api/driver-jobs/${jobId}/approach`, { cache: 'no-store' });
        const data = (await res.json()) as ApproachReading;
        const arrived = Date.now();
        if (!res.ok) throw new Error(data?.error ?? res.statusText);
        if (cancelled) return;
        setReading(data);
        timer = setTimeout(() => void load(), driverReadWaitMs(data, arrived));
      } catch (err) {
        if (cancelled) return;
        setReading({ active: true, error: err instanceof Error ? err.message : String(err) });
        timer = setTimeout(() => void load(), 10_000);
      } finally {
        if (!cancelled) setLoading(false);
      }
    }

    void load();
    return () => {
      cancelled = true;
      if (timer) clearTimeout(timer);
    };
  }, [jobId, watching, done]);

  return { reading: watching ? reading : null, loading: watching && loading };
}

/** Metres from the latest stored truck fix to the vineyard or winery fence edge. */
export default function ApproachMeters({
  reading,
  loading,
  corner,
  tripMeters,
}: {
  reading: ApproachReading | null;
  loading: boolean;
  corner?: ReactNode;
  /** Full length of this road. Outbound is from the job-start fix. The return is fence to fence. */
  tripMeters?: number | null;
}) {
  const watching = reading?.active !== false && (reading != null || loading);
  if (!watching) {
    return corner ? <div className="mx-4 mb-2 flex justify-end">{corner}</div> : null;
  }

  const leaving = reading?.step === 3;
  const unregisteredLeave = reading?.speechKey === 'leaving-vineyard';
  const unregisteredLeft = reading?.speechKey === 'red-3';
  const ending = reading?.step === 5;
  const onSite =
    ending &&
    typeof reading?.meters === 'number' &&
    typeof reading?.limitMeters === 'number' &&
    reading.meters <= reading.limitMeters;
  const place = reading?.target === 'winery' ? 'winery' : 'vineyard';
  const meters = typeof reading?.meters === 'number' ? reading.meters.toLocaleString('en-NZ') : null;
  const trip =
    typeof tripMeters === 'number'
      ? place === 'winery'
        ? `This trip is ${tripMeters.toLocaleString('en-NZ')} m from the vineyard fence to the winery fence.`
        : `This trip is ${tripMeters.toLocaleString('en-NZ')} m from where the job started.`
      : null;

  return (
    <div className="mx-4 mb-2 rounded-2xl bg-white px-4 py-2.5 shadow-[0_1px_2px_rgba(16,24,40,0.06)]">
      <div className="flex items-center justify-between gap-3">
        <p className="min-w-0 text-xs font-medium uppercase tracking-wide text-[#667085]">
          {ending ? 'From the winery fence' : leaving ? 'From the vineyard fence' : `To the ${place} fence`}
        </p>
        {corner}
      </div>
      {loading ? (
        <p className="mt-1 text-base text-[#667085]">Checking the latest location…</p>
      ) : reading?.error ? (
        <p className="mt-1 text-base text-[#b42318]">{reading.error}</p>
      ) : onSite || reading?.inside ? (
        <p className={`mt-1 text-2xl font-semibold ${leaving || ending ? 'text-[#b54708]' : 'text-[#1f9d55]'}`}>
          {ending ? 'Still at the winery' : leaving ? 'Still inside' : 'At the fence'}
        </p>
      ) : (
        <p className="mt-1 text-2xl font-semibold tabular-nums text-[#1c2430]">
          {meters} <span className="text-lg font-medium text-[#475467]">m</span>
        </p>
      )}
      {!loading && !reading?.error && (
        <p className="mt-1 text-sm text-[#475467]">
          {unregisteredLeave
            ? 'Are you leaving the vineyard?'
            : unregisteredLeft
              ? 'You have left the vineyard.'
              : onSite
                ? 'Inside the soft fence. End the job when you leave.'
            : reading?.inside
              ? leaving
                ? 'Leave the vineyard before tapping depart.'
                : 'The latest fix is on or inside the fence.'
              : ending && reading?.proximity === 'red'
                ? 'You have left the winery. End the job.'
                : ending
                  ? typeof reading?.meters === 'number'
                    ? `Outside the edge of ${reading.fence || 'the winery'}.`
                    : 'No GPS fix for this truck.'
                  : leaving
                    ? `Outside the edge of ${reading?.fence || place}.`
                    : `Remaining to the edge of ${reading?.fence || place}.${trip ? ` ${trip}` : ''}`}
        </p>
      )}
    </div>
  );
}
