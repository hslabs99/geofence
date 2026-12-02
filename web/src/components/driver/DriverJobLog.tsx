'use client';

import { useEffect, useState } from 'react';
import { secondsBetweenStamps } from '@/components/driver/useLocationAge';
import { driverReadWaitMs, type DriverReadSchedule } from '@/lib/driver-read-schedule';

type DriverLogEvent = {
  id: string;
  at: string;
  kind: 'fence' | 'click' | 'ghost';
  title: string;
  detail: string | null;
};

type DiversionRow = {
  id: number;
  type_name: string;
  note: string | null;
  expected_duration: string | null;
  duration_seconds: number | null;
  started_at: string;
  ended_at: string | null;
  ended_by_step: number | null;
};

type GpsReading = {
  id: number;
  gpstime: string | null;
  gpstime_nz: string | null;
  polltime: string | null;
  location: string | null;
  coordinates: string | null;
  fencename: string | null;
  softfencename: string | null;
};

type LogTab = 'log' | 'diversions' | 'gps';

const TABS: { id: LogTab; label: string }[] = [
  { id: 'log', label: 'Log' },
  { id: 'diversions', label: 'Diversions' },
  { id: 'gps', label: 'GPS Readings' },
];

function expectedLabel(value: string | null): string {
  if (value === '60+') return 'More than 60 min';
  if (value === '15' || value === '30' || value === '45' || value === '60') return `${value} min`;
  return '—';
}

function formatDuration(seconds: number | null): string {
  if (seconds == null) return '—';
  const s = Math.max(0, Number(seconds));
  const h = Math.floor(s / 3600);
  const m = Math.floor((s % 3600) / 60);
  const sec = s % 60;
  if (h > 0) return `${h} h ${m} min`;
  if (m > 0) return sec > 0 ? `${m} min ${sec} s` : `${m} min`;
  return `${sec} s`;
}

function gpsClock(row: GpsReading): string {
  return row.gpstime_nz?.trim() || row.gpstime?.trim() || '—';
}

const POLL_MS = 600_000;

/** Fence crossings and gate clicks for one job. Newest first. */
export default function DriverJobLog({ jobId }: { jobId: number }) {
  const [events, setEvents] = useState<DriverLogEvent[]>([]);
  const [diversions, setDiversions] = useState<DiversionRow[]>([]);
  const [readings, setReadings] = useState<GpsReading[]>([]);
  const [truckId, setTruckId] = useState<string | null>(null);
  const [tab, setTab] = useState<LogTab>('log');
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    if (!jobId) return;
    let cancelled = false;
    let timer: ReturnType<typeof setTimeout> | null = null;

    async function load() {
      try {
        const res = await fetch(`/api/driver-jobs/${jobId}/log`, { cache: 'no-store' });
        const data = (await res.json()) as DriverReadSchedule & {
          error?: string;
          events?: DriverLogEvent[];
          diversions?: DiversionRow[];
          readings?: GpsReading[];
          truckId?: string | null;
          driverJobPollSeconds?: number;
        };
        const arrived = Date.now();
        if (!res.ok) throw new Error(data?.error ?? res.statusText);
        if (cancelled) return;
        setEvents(Array.isArray(data?.events) ? data.events : []);
        setDiversions(Array.isArray(data?.diversions) ? data.diversions : []);
        setReadings(Array.isArray(data?.readings) ? data.readings : []);
        setTruckId(typeof data?.truckId === 'string' ? data.truckId : null);
        setError(null);
        const jobSeconds = data?.driverJobPollSeconds;
        const jobWait = typeof jobSeconds === 'number' && jobSeconds >= 60 ? jobSeconds * 1000 : POLL_MS;
        const wait = tab === 'gps' ? driverReadWaitMs(data, arrived) : jobWait;
        timer = setTimeout(() => void load(), wait);
      } catch (err) {
        if (cancelled) return;
        setError(err instanceof Error ? err.message : String(err));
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
  }, [jobId, tab]);

  if (loading) return <p className="px-4 text-base text-[#667085]">Loading log…</p>;
  if (error) return <p className="mx-4 rounded-xl bg-[#fee4e2] px-3 py-2 text-base text-[#b42318]">{error}</p>;

  const newestFirst = [...diversions].reverse();

  return (
    <div>
      <div className="mx-4 mb-3 grid grid-cols-3 gap-1 rounded-xl bg-[#e4e7ec] p-1">
        {TABS.map((item) => (
          <button
            key={item.id}
            type="button"
            onClick={() => setTab(item.id)}
            className={
              tab === item.id
                ? 'flex min-h-9 items-center justify-center rounded-lg bg-white px-1 text-center text-[11px] font-semibold leading-tight text-[#1c2430] shadow-sm'
                : 'flex min-h-9 items-center justify-center rounded-lg px-1 text-center text-[11px] font-medium leading-tight text-[#667085]'
            }
          >
            {item.label}
          </button>
        ))}
      </div>
      {tab === 'log' ? (
        events.length === 0 ? (
          <p className="px-4 text-base leading-relaxed text-[#667085]">No fence crossings or gate clicks yet.</p>
        ) : (
          <ul className="flex flex-col gap-2 px-4 pb-[max(1.25rem,env(safe-area-inset-bottom))]">
            {events.map((event) => (
              <li key={event.id} className="rounded-2xl bg-white px-4 py-3 shadow-[0_1px_2px_rgba(16,24,40,0.06)]">
                <p className="text-xs tabular-nums text-[#667085]">{event.at}</p>
                <p className={`mt-0.5 text-base font-semibold ${event.kind === 'fence' ? 'text-[#175cd3]' : event.kind === 'ghost' ? 'text-[#b54708]' : 'text-[#1c2430]'}`}>
                  {event.title}
                </p>
                {event.detail ? <p className="mt-0.5 text-sm leading-snug text-[#475467]">{event.detail}</p> : null}
              </li>
            ))}
          </ul>
        )
      ) : tab === 'diversions' ? (
        newestFirst.length === 0 ? (
          <p className="px-4 text-base leading-relaxed text-[#667085]">No diversions yet.</p>
        ) : (
          <ul className="flex flex-col gap-2 px-4 pb-[max(1.25rem,env(safe-area-inset-bottom))]">
            {newestFirst.map((row) => (
              <li key={row.id} className="rounded-2xl bg-white px-4 py-3 shadow-[0_1px_2px_rgba(16,24,40,0.06)]">
                <p className="text-base font-semibold text-[#1c2430]">{row.type_name}</p>
                <p className="mt-1 text-sm text-[#475467]">Expected {expectedLabel(row.expected_duration)}</p>
                <p className="mt-1 text-sm tabular-nums text-[#475467]">Started {row.started_at}</p>
                <p className="mt-0.5 text-sm tabular-nums text-[#475467]">
                  {row.ended_at
                    ? `Ended ${row.ended_at}${row.ended_by_step ? ` · closed by step ${row.ended_by_step}` : ''}`
                    : 'Still running'}
                </p>
                <p className="mt-1 text-sm font-semibold text-[#1c2430]">
                  {row.ended_at ? `Duration ${formatDuration(row.duration_seconds)}` : 'Duration still open'}
                </p>
                {row.note ? <p className="mt-1 text-sm leading-snug text-[#344054]">{row.note}</p> : null}
              </li>
            ))}
          </ul>
        )
      ) : (
        <div className="px-4 pb-[max(1.25rem,env(safe-area-inset-bottom))]">
          <p className="mb-3 text-sm leading-snug text-[#667085]">
            {truckId?.trim() ? `Stored GPS times for ${truckId.trim()}. ` : 'Stored GPS times for this job. '}
            A row is written when the device GPS time moves. The gap is how long that clock sat still before the next new time. Fetched is when TrackSolid was polled.
          </p>
          {readings.length === 0 ? (
            <p className="text-base leading-relaxed text-[#667085]">No GPS readings stored for this truck.</p>
          ) : (
            <ul className="flex flex-col gap-2">
              {readings.map((row, index) => {
                const older = readings[index + 1];
                const gap = older ? secondsBetweenStamps(gpsClock(row), gpsClock(older)) : null;
                return (
                  <li key={row.id} className="rounded-2xl bg-white px-4 py-3 shadow-[0_1px_2px_rgba(16,24,40,0.06)]">
                    <p className="text-base font-semibold tabular-nums text-[#1c2430]">{gpsClock(row)}</p>
                    <p className="mt-0.5 text-sm tabular-nums text-[#475467]">Fetched {row.polltime?.trim() || '—'}</p>
                    <p className="mt-0.5 text-sm text-[#175cd3]">
                      {gap == null
                        ? 'Oldest stored reading'
                        : gap < 0
                          ? 'GPS time is earlier than the row below'
                          : `${formatDuration(gap)} since the previous GPS`}
                    </p>
                    {row.location?.trim() ? <p className="mt-1 text-sm leading-snug text-[#344054]">{row.location}</p> : null}
                    {row.coordinates?.trim() ? <p className="mt-0.5 text-xs tabular-nums text-[#667085]">{row.coordinates}</p> : null}
                    <p className="mt-1 text-xs text-[#667085]">
                      Fence {row.fencename?.trim() || '—'}
                      {row.softfencename?.trim() ? ` · Soft ${row.softfencename.trim()}` : ''}
                    </p>
                  </li>
                );
              })}
            </ul>
          )}
        </div>
      )}
    </div>
  );
}
