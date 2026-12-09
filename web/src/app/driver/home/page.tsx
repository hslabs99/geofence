'use client';

import { useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';
import LocationServiceStatus from '@/components/LocationServiceStatus';
import CustomFieldLines, { linesForJob } from '@/components/driver/CustomFieldLines';
import { DriverLink, useDriverNav } from '@/components/driver/driver-nav';
import { DRIVER_GATES, completedGateCount, driverOpenKey, jobDetailsConfirmed, truckStage, type DriverJob } from '@/lib/driver-jobs';

const SHOW_ALL_JOBS_KEY = 'geodata-driver-show-all-jobs';
const SHOW_ALL_USERS_KEY = 'geodata-driver-show-all-user-jobs';
/** Earlier visits stored the inverse: 1 meant open jobs only. */
const OPEN_ONLY_KEY = 'geodata-driver-open-jobs-only';

const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];

function nextLabel(job: DriverJob): string {
  const done = completedGateCount(job);
  if (done >= DRIVER_GATES.length) return 'Finished';
  if (done === 0 && !jobDetailsConfirmed(job)) return 'Confirm job details';
  return (truckStage(done)?.label ?? DRIVER_GATES[0].title).replace(/\n/g, ' ');
}

/** Active means the truck is between gates. Finished is the end of the job. */
function jobKind(job: DriverJob): 'active' | 'finished' | 'other' {
  const done = completedGateCount(job);
  if (done >= DRIVER_GATES.length) return 'finished';
  if (truckStage(done)) return 'active';
  return 'other';
}

/** Display only. The digits stay the stored clock; nothing is timezone-shifted. */
function plannedWhen(stamp: string | null | undefined): string | null {
  const raw = stamp?.trim() ?? '';
  const match = raw.match(/^(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2})/);
  if (!match) return raw || null;
  const month = MONTHS[Number(match[2]) - 1];
  const day = Number(match[3]);
  if (!month || !Number.isFinite(day)) return raw;
  return `${day} ${month} · ${match[4]}:${match[5]}`;
}

function driverInitial(name: string | null): string {
  const letter = name?.match(/[A-Za-z]/)?.[0];
  return (letter ?? name?.trim()?.[0] ?? '?').toUpperCase();
}

/** Step 5 records the end of the job. Until then the job is still live. */
function isLiveJob(job: DriverJob): boolean {
  return !job.step_5_click?.trim();
}

/** A job belongs to this login when its truck ID is the truck they signed in with. */
function isCurrentTruckJob(
  job: DriverJob,
  driverName: string | null,
  surname: string | null,
  email: string | null,
): boolean {
  const truck = (job.truck_id ?? '').trim().toLowerCase();
  const keys = [email, driverName]
    .map((value) => (value ?? '').trim().toLowerCase())
    .filter((value, index, all) => value !== '' && all.indexOf(value) === index);
  if (truck && keys.includes(truck)) return true;
  const assigned = (job.driver ?? '').trim().toLowerCase();
  if (!assigned) return false;
  const first = (driverName ?? '').trim();
  const last = (surname ?? '').trim();
  const mail = (email ?? '').trim();
  const full = [first, last].filter(Boolean).join(' ');
  const names = [first, full, mail];
  if (full && mail) names.push(`${full} (${mail})`);
  if (first && mail && first.toLowerCase() !== full.toLowerCase()) names.push(`${first} (${mail})`);
  return names.some((key) => key.trim().toLowerCase() === assigned);
}

/** Oldest planned start first. Jobs with no planned start stay at the end. */
function byPlannedStart(a: DriverJob, b: DriverJob): number {
  const aTime = a.planned_start_time?.trim() || '';
  const bTime = b.planned_start_time?.trim() || '';
  if (aTime !== bTime) {
    if (!aTime) return 1;
    if (!bTime) return -1;
    return aTime < bTime ? -1 : 1;
  }
  return a.job_id.localeCompare(b.job_id, undefined, { sensitivity: 'base' });
}

function DriverMoreMenu() {
  const nav = useDriverNav();
  const [open, setOpen] = useState(false);
  const rootRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    if (!open) return;
    function onPointer(event: MouseEvent) {
      if (!rootRef.current?.contains(event.target as Node)) setOpen(false);
    }
    function onKey(event: KeyboardEvent) {
      if (event.key === 'Escape') setOpen(false);
    }
    document.addEventListener('mousedown', onPointer);
    document.addEventListener('keydown', onKey);
    return () => {
      document.removeEventListener('mousedown', onPointer);
      document.removeEventListener('keydown', onKey);
    };
  }, [open]);

  return (
    <div ref={rootRef} className="relative z-20 flex shrink-0 items-center gap-1">
      <button
        type="button"
        aria-label="More"
        aria-expanded={open}
        aria-haspopup="menu"
        onClick={() => setOpen((value) => !value)}
        className="inline-flex h-10 w-10 items-center justify-center rounded-full text-muted hover:bg-canvas"
      >
        <svg width="18" height="18" viewBox="0 0 24 24" fill="currentColor" aria-hidden="true">
          <circle cx="5" cy="12" r="1.6" />
          <circle cx="12" cy="12" r="1.6" />
          <circle cx="19" cy="12" r="1.6" />
        </svg>
      </button>
      <button
        type="button"
        onClick={() => nav.signOut()}
        className="rounded-full px-3 py-2 text-sm font-medium text-muted hover:bg-canvas"
      >
        Sign out
      </button>
      {open ? (
        <div
          role="menu"
          className="absolute right-0 top-[calc(100%+4px)] z-20 min-w-[9.5rem] overflow-hidden rounded-2xl border border-line bg-white py-1"
        >
          <button
            type="button"
            role="menuitem"
            className="block w-full px-4 py-3 text-left text-sm font-medium text-ink"
            onClick={() => {
              setOpen(false);
              nav.push('/gps?from=queue');
            }}
          >
            GPS status
          </button>
          <button
            type="button"
            role="menuitem"
            className="block w-full px-4 py-3 text-left text-sm font-medium text-ink"
            onClick={() => {
              setOpen(false);
              nav.push('/locations');
            }}
          >
            GPS Log
          </button>
        </div>
      ) : null}
    </div>
  );
}

function CheckIcon() {
  return (
    <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2.6" aria-hidden="true">
      <path d="M5 12.5 9.5 17 19 7" strokeLinecap="round" strokeLinejoin="round" />
    </svg>
  );
}

function RefreshIcon({ spinning }: { spinning: boolean }) {
  return (
    <svg
      width="16"
      height="16"
      viewBox="0 0 24 24"
      fill="none"
      stroke="currentColor"
      strokeWidth="2.2"
      strokeLinecap="round"
      strokeLinejoin="round"
      aria-hidden="true"
      className={spinning ? 'animate-spin' : undefined}
    >
      <path d="M21 12a9 9 0 0 0-9-9 9.75 9.75 0 0 0-6.74 2.74L3 8" />
      <path d="M3 3v5h5" />
      <path d="M3 12a9 9 0 0 0 9 9 9.75 9.75 0 0 0 6.74-2.74L21 16" />
      <path d="M16 16h5v5" />
    </svg>
  );
}

export default function DriverHomePage() {
  const nav = useDriverNav();
  const [jobs, setJobs] = useState<DriverJob[]>([]);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [showAllJobs, setShowAllJobs] = useState(false);
  const [showAllUserJobs, setShowAllUserJobs] = useState(false);
  const [jobPollMs, setJobPollMs] = useState(600_000);
  const [blocked, setBlocked] = useState<string | null>(null);

  useLayoutEffect(() => {
    try {
      const storedAll = sessionStorage.getItem(SHOW_ALL_JOBS_KEY);
      if (storedAll === '1' || storedAll === '0') setShowAllJobs(storedAll === '1');
      else setShowAllJobs(sessionStorage.getItem(OPEN_ONLY_KEY) === '0');
      setShowAllUserJobs(sessionStorage.getItem(SHOW_ALL_USERS_KEY) === '1');
    } catch {
      setShowAllJobs(false);
      setShowAllUserJobs(false);
    }
  }, []);

  useEffect(() => {
    let cancelled = false;
    async function load() {
      try {
        const response = await fetch('/api/driver-jobs', { cache: 'no-store' });
        const data = await response.json();
        if (!response.ok) throw new Error(data?.error ?? response.statusText);
        if (cancelled) return;
        setJobs(Array.isArray(data?.rows) ? (data.rows as DriverJob[]) : []);
        setError(null);
        const seconds = data?.driverJobPollSeconds;
        if (typeof seconds === 'number' && seconds >= 60) setJobPollMs(seconds * 1000);
      } catch (e) {
        if (!cancelled) setError(e instanceof Error ? e.message : String(e));
      } finally {
        if (!cancelled) setLoading(false);
      }
    }
    void load();
    const timer = setInterval(() => void load(), jobPollMs);
    return () => {
      cancelled = true;
      clearInterval(timer);
    };
  }, [jobPollMs]);

  async function refreshJobs() {
    setRefreshing(true);
    setError(null);
    try {
      const refreshed = await fetch('/api/driver-jobs/refresh', { method: 'POST', cache: 'no-store' });
      const payload = await refreshed.json();
      if (!refreshed.ok) throw new Error(payload?.error ?? refreshed.statusText);
      const response = await fetch('/api/driver-jobs', { cache: 'no-store' });
      const data = await response.json();
      if (!response.ok) throw new Error(data?.error ?? response.statusText);
      setJobs(Array.isArray(data?.rows) ? (data.rows as DriverJob[]) : []);
      if (payload?.error) setError(String(payload.error));
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setRefreshing(false);
      setLoading(false);
    }
  }

  function setStoredFlag(key: string, checked: boolean, apply: (checked: boolean) => void) {
    apply(checked);
    try {
      sessionStorage.setItem(key, checked ? '1' : '0');
    } catch {
      /* The list still switches for this visit. */
    }
  }

  const visibleJobs = useMemo(() => {
    const sorted = [...jobs].sort(byPlannedStart);
    return sorted.filter((job) => {
      if (!showAllJobs && !isLiveJob(job)) return false;
      if (!showAllUserJobs && !isCurrentTruckJob(job, nav.driverName, nav.surname, nav.email)) return false;
      return true;
    });
  }, [jobs, showAllJobs, showAllUserJobs, nav.driverName, nav.surname, nav.email]);

  const last = nav.surname?.trim() || '';
  const first = nav.driverName?.trim() || '';
  const driverLabel =
    first && last && !first.toLowerCase().includes(last.toLowerCase()) ? `${first} ${last}` : first || last || null;
  const openKey = driverOpenKey(nav);
  const openJob = jobs.find((job) => isLiveJob(job) && (job.opened_by ?? '').trim().toLowerCase() === openKey && openKey !== '') ?? null;

  return (
    <div className="flex min-h-full flex-1 flex-col bg-canvas font-sans text-ink">
      <header className="sticky top-0 z-10 flex flex-col gap-4 border-b border-line bg-white px-4 pt-[max(1rem,env(safe-area-inset-top))] pb-4">
        <div className="flex items-center justify-between gap-3">
          <div className="flex min-w-0 items-center gap-3">
            <div className="flex h-10 w-10 shrink-0 items-center justify-center rounded-full bg-[#1f9d55] text-sm font-semibold text-white">
              {driverInitial(driverLabel)}
            </div>
            <div className="flex min-w-0 flex-col gap-1">
              <p className="text-xs leading-none text-muted">Truck</p>
              <p className="truncate text-sm font-semibold leading-none text-ink">{driverLabel ?? 'Driver'}</p>
            </div>
          </div>
          <DriverMoreMenu />
        </div>

        <div className="flex items-start justify-between gap-4">
          <h1 className="text-xl font-semibold leading-none text-ink">Job Queue</h1>
          <LocationServiceStatus variant="phone" inline look="queue" />
        </div>

        <div className="flex items-center gap-2">
          <button
            type="button"
            aria-pressed={showAllJobs}
            onClick={() => setStoredFlag(SHOW_ALL_JOBS_KEY, !showAllJobs, setShowAllJobs)}
            className={`inline-flex shrink-0 items-center gap-1.5 rounded-full border px-3 py-1.5 text-sm font-medium ${
              showAllJobs ? 'border-ink bg-ink text-white' : 'border-line bg-white text-muted'
            }`}
          >
            {showAllJobs ? <CheckIcon /> : null}
            All jobs
          </button>
          <button
            type="button"
            aria-pressed={showAllUserJobs}
            onClick={() => setStoredFlag(SHOW_ALL_USERS_KEY, !showAllUserJobs, setShowAllUserJobs)}
            className={`inline-flex shrink-0 items-center gap-1.5 rounded-full border px-3 py-1.5 text-sm font-medium ${
              showAllUserJobs ? 'border-ink bg-ink text-white' : 'border-line bg-white text-muted'
            }`}
          >
            {showAllUserJobs ? <CheckIcon /> : null}
            All trucks
          </button>
          <button
            type="button"
            disabled={refreshing}
            onClick={() => void refreshJobs()}
            className="ml-auto inline-flex shrink-0 items-center gap-1.5 rounded-full bg-[#1f9d55] px-3.5 py-1.5 text-sm font-semibold text-white hover:bg-[#178746] disabled:opacity-60"
          >
            <RefreshIcon spinning={refreshing} />
            Refresh
          </button>
        </div>
      </header>

      <div className="flex flex-col gap-3 p-4 pb-[max(1rem,env(safe-area-inset-bottom))]">
        {error ? <p className="rounded-2xl bg-brand-soft px-4 py-3 text-sm text-brand-ink">{error}</p> : null}
        {blocked ? <p className="rounded-2xl bg-ok-soft px-4 py-3 text-sm text-ok">{blocked}</p> : null}

        {loading ? (
          <p className="text-sm text-muted">Loading jobs…</p>
        ) : jobs.length === 0 ? (
          <p className="text-sm leading-relaxed text-muted">No jobs yet.</p>
        ) : visibleJobs.length === 0 ? (
          <p className="text-sm leading-relaxed text-muted">
            {!showAllJobs && !showAllUserJobs
              ? 'No live jobs for this truck.'
              : !showAllJobs
                ? 'No live jobs.'
                : 'No jobs for this truck.'}
          </p>
        ) : (
          <ul className="flex flex-col gap-3">
            {visibleJobs.map((job) => {
              const kind = jobKind(job);
              const open = openJob?.id === job.id;
              const finished = kind === 'finished';
              const blockedByOpen = openJob != null && !open && !finished;
              const vineyard = job.vineyard_name?.trim() || '';
              const winery = job.winery_name?.trim() || '';
              const customLines = linesForJob(job.custom_fields, job.customFieldNames);
              const when = plannedWhen(job.planned_start_time);
              const truck = job.truck_id?.trim() || '';
              const footer = [when, truck].filter(Boolean).join(' · ') || 'No planned start';
              const pill = finished
                ? 'bg-canvas text-muted'
                : open
                  ? 'bg-ok text-white'
                  : kind === 'active'
                    ? 'bg-brand-soft text-brand-ink'
                    : 'bg-canvas text-muted';
              const card = open
                ? 'border-2 border-ok bg-ok-soft'
                : finished
                  ? 'border border-line bg-[#f3f3f3] opacity-60'
                  : 'border border-line bg-white';
              const body = (
                <>
                    <div className="flex items-start justify-between gap-3">
                      <div className="min-w-0">
                        {job.company_name?.trim() ? (
                          <p className="truncate text-sm font-semibold text-ink">{job.company_name}</p>
                        ) : null}
                        {job.group_name?.trim() ? <p className="truncate text-sm text-muted">{job.group_name}</p> : null}
                      </div>
                      <span className={`shrink-0 rounded-full px-2.5 py-1 text-xs font-semibold ${pill}`}>{nextLabel(job)}</span>
                    </div>
                    {vineyard || winery ? (
                      <ol className="list-none border-l-2 border-line pl-3 text-base font-medium leading-6 text-ink">
                        {vineyard ? <li>{vineyard}</li> : null}
                        {winery ? <li>{winery}</li> : null}
                      </ol>
                    ) : (
                      <p className="text-base font-medium text-muted">No vineyard or winery</p>
                    )}
                    <CustomFieldLines lines={customLines} />
                    <div className="flex items-center justify-between gap-3 border-t border-line pt-3 text-sm">
                      <span className="min-w-0 truncate text-muted">{footer}</span>
                      <span className="shrink-0 font-mono font-semibold tabular-nums text-brand-ink group-hover:underline">
                        #{job.job_id}
                      </span>
                    </div>
                </>
              );
              return (
                <li key={job.id}>
                  {blockedByOpen ? (
                    <button
                      type="button"
                      onClick={() => setBlocked(`Close job ${openJob.job_id} before opening another.`)}
                      className={`group flex w-full flex-col gap-3 rounded-2xl p-4 text-left ${card}`}
                    >
                      {body}
                    </button>
                  ) : (
                    <DriverLink to={`/job/${job.id}`} className={`group flex flex-col gap-3 rounded-2xl p-4 ${card}`}>
                      {body}
                    </DriverLink>
                  )}
                </li>
              );
            })}
          </ul>
        )}
      </div>
    </div>
  );
}
