'use client';

import { useEffect, useRef, useState } from 'react';
import { useParams } from 'next/navigation';
import LocationServiceStatus from '@/components/LocationServiceStatus';
import ApproachMeters, { useJobApproach } from '@/components/driver/ApproachMeters';
import CustomFieldLines, { linesForJob } from '@/components/driver/CustomFieldLines';
import JourneyFields from '@/components/driver/JourneyFields';
import { DriverLink, useDriverNav } from '@/components/driver/driver-nav';
import DriverDiversionControl from '@/components/driver/DriverDiversionControl';
import DriverJobLog from '@/components/driver/DriverJobLog';
import GateSpeechPlayer from '@/components/driver/GateSpeechPlayer';
import GateTrack from '@/components/driver/GateTrack';
import { DRIVER_GATES, completedGateCount, driverOpenKey, endJobLeaveClock, gateActivity, gateClock, gateFenceHover, gateShownGps, jobDetailsConfirmed, phoneLocalStamp, wineryArrivalEta, type DriverJob, type JobLegs } from '@/lib/driver-jobs';
import type { JourneyCaptureKey } from '@/lib/journey-capture';
import { staffActorPayload } from '@/lib/staff-session';

export type DriverScreenMode = 'control' | 'watch' | null;

const CAPTURE_KEYS: JourneyCaptureKey[] = ['fieldDocket', 'photo', 'weight', 'finalLoad', 'containsMog'];

function readCaptureKeys(value: unknown): JourneyCaptureKey[] | null {
  if (!Array.isArray(value)) return null;
  return value.filter((key): key is JourneyCaptureKey => typeof key === 'string' && CAPTURE_KEYS.includes(key as JourneyCaptureKey));
}

const MAP_PIN =
  'M12 0C7.6 0 4 3.4 4 7.6 4 12.8 12 22 12 22s8-9.2 8-14.4C20 3.4 16.4 0 12 0zm0 10.6a3 3 0 1 1 0-6 3 3 0 0 1 0 6z';

function ProximityMark({ kind, reminded, title: titleOverride }: { kind: 'yellow' | 'red'; reminded?: boolean; title?: string }) {
  const title = titleOverride
    ?? (kind === 'yellow'
      ? 'Close to the fence. Tap as you cross.'
      : reminded
        ? 'Tap depart. You are heading back to the winery.'
        : 'Tap now. The fence crossing has already happened.');
  if (kind === 'red') {
    return (
      <span className="inline-flex h-9 w-9 shrink-0 items-center justify-center" title={title} aria-label={title}>
        <svg width="34" height="34" viewBox="0 0 34 34" aria-hidden="true">
          <circle cx="17" cy="17" r="14.2" fill="white" stroke="#f04438" strokeWidth="3" />
          <g transform="translate(10.05 7.4) scale(0.58)">
            <path fill="#f04438" fillRule="evenodd" d={MAP_PIN} />
            <circle cx="12" cy="7.6" r="2.3" fill="white" />
          </g>
        </svg>
      </span>
    );
  }
  return (
    <span className="inline-flex h-9 w-11 shrink-0 items-center justify-center rounded-lg bg-white" title={title} aria-label={title}>
      <svg width="40" height="24" viewBox="0 0 64 38" aria-hidden="true">
        <g transform="translate(1 0) scale(0.78)">
          <path fill="#e0a100" fillRule="evenodd" d={MAP_PIN} />
          <circle cx="12" cy="7.6" r="2.3" fill="white" />
        </g>
        <g transform="translate(33 0) scale(0.78)">
          <path fill="#e0a100" fillRule="evenodd" d={MAP_PIN} />
          <circle cx="12" cy="7.6" r="2.3" fill="white" />
        </g>
        {[8, 18, 28, 38, 48, 58].map((cx) => (
          <circle key={cx} cx={cx} cy="34.5" r="1.7" fill="#e0a100" />
        ))}
      </svg>
    </span>
  );
}

function FenceLine({
  label,
  name,
  jobId,
  pending,
}: {
  label: string;
  name: string | null;
  jobId: number;
  /** Shown before a location is stored. Map and Route stay visible and do not open. */
  pending?: boolean;
}) {
  const fence = name?.trim() ?? '';
  const mapHref = !pending && fence ? `/driver/map?job=${jobId}&fence=${encodeURIComponent(fence)}` : null;
  return (
    <div className="flex items-center justify-between gap-3 border-t border-[#eaecf0] py-3 first:border-t-0">
      <div className="min-w-0">
        <p className="text-xs font-medium uppercase tracking-wide text-[#667085]">{label}</p>
        <p className="mt-0.5 truncate text-base text-[#1c2430]">{fence || '—'}</p>
      </div>
      {mapHref ? (
        <div className="flex shrink-0 gap-3">
          <a href={mapHref} target="_blank" rel="noopener noreferrer" className="text-base font-semibold text-[#175cd3]">
            Map
          </a>
          <a href={`${mapHref}&route=1`} target="_blank" rel="noopener noreferrer" className="text-base font-semibold text-[#175cd3]">
            Route
          </a>
        </div>
      ) : pending ? (
        <div className="flex shrink-0 gap-3">
          <span className="text-base font-semibold text-[#98a2b3]" title="No location yet">
            Map
          </span>
          <span className="text-base font-semibold text-[#98a2b3]" title="No location yet">
            Route
          </span>
        </div>
      ) : null}
    </div>
  );
}

function JobDetails({ job }: { job: DriverJob }) {
  return (
    <details className="group mx-4 mb-3 rounded-2xl bg-white px-4 shadow-[0_1px_2px_rgba(16,24,40,0.06)]">
      <summary className="flex h-12 cursor-pointer list-none items-center justify-between text-base font-semibold text-[#1c2430] [&::-webkit-details-marker]:hidden">
        Details (Wine,Vine,Maps)
        <span className="text-sm font-medium text-[#667085] group-open:hidden">Show</span>
        <span className="hidden text-sm font-medium text-[#667085] group-open:inline">Hide</span>
      </summary>
      <FenceLine label="Vineyard geofence" name={job.vineyard_geo_fence} jobId={job.id} />
      <FenceLine label="Winery geofence" name={job.winery_geo_fence} jobId={job.id} />
      <FenceLine label="Vineyard hazards" name={null} jobId={job.id} pending />
      <FenceLine label="Vineyard entrance" name={null} jobId={job.id} pending />
    </details>
  );
}

type SuggestedPlates = { truckRego: string; trailerRego: string };

function ConfirmJobDetails({
  job,
  plates,
  watch,
  saving,
  onConfirm,
}: {
  job: DriverJob;
  plates: SuggestedPlates | null;
  watch: boolean;
  saving: boolean;
  onConfirm: (values: { driverName: string; truckId: string; truckRego: string; trailerRego: string }) => void;
}) {
  const confirmed = jobDetailsConfirmed(job);
  const [driverName, setDriverName] = useState('');
  const [truckId, setTruckId] = useState(job.truck_id?.trim() ?? '');
  const [truckRego, setTruckRego] = useState(plates?.truckRego?.trim() ?? '');
  const [trailerRego, setTrailerRego] = useState(plates?.trailerRego?.trim() || 'NA');
  const truckIdEdited = useRef(false);
  const truckEdited = useRef(false);
  const trailerEdited = useRef(false);
  useEffect(() => {
    if (!truckIdEdited.current) setTruckId(job.truck_id?.trim() ?? '');
  }, [job.truck_id]);
  useEffect(() => {
    if (!plates) return;
    if (!truckEdited.current) setTruckRego(plates.truckRego.trim());
    if (!trailerEdited.current) setTrailerRego(plates.trailerRego.trim() || 'NA');
  }, [plates]);
  const truckKey = truckId.trim();
  const truckPlate = truckRego.trim();
  const ready = driverName.trim() !== '' && truckPlate !== '' && truckKey !== '';

  if (confirmed) {
    const summary = [job.truck_id, job.confirmed_driver, job.truck_rego, job.trailer_rego]
      .map((value) => value?.trim() || '')
      .filter(Boolean)
      .join(' · ');
    return (
      <div className="rounded-2xl bg-[#e4e7ec] px-4 py-3">
        <p className="text-base font-medium text-[#667085]">Step 0 · Confirm job details · {gateClock(job.step_0_click)}</p>
        {summary ? <p className="mt-1 truncate text-sm font-semibold text-[#1c2430]">{summary}</p> : null}
      </div>
    );
  }

  return (
    <form
      className="rounded-2xl bg-white px-4 py-4 shadow-[0_1px_2px_rgba(16,24,40,0.06)]"
      onSubmit={(event) => {
        event.preventDefault();
        if (!ready || watch || saving) return;
        onConfirm({
          driverName: driverName.trim(),
          truckId: truckKey,
          truckRego: truckPlate,
          trailerRego: trailerRego.trim() || 'NA',
        });
      }}
    >
      <p className="text-lg font-semibold text-[#1c2430]">Step 0 · Confirm job details</p>
      <p className="mt-1 text-sm leading-snug text-[#667085]">
        Enter your name. The truck ID and the registrations start from this job and the truck, and can be changed. They go back to VWork.
      </p>
      <label className="mt-3 block text-xs font-medium uppercase tracking-wide text-[#667085]">
        Truck ID
        <input
          value={truckId}
          onChange={(event) => {
            truckIdEdited.current = true;
            setTruckId(event.target.value);
          }}
          disabled={watch || saving}
          maxLength={50}
          autoCapitalize="characters"
          className="mt-1 h-12 w-full rounded-xl border border-[#d0d5dd] px-3 text-base font-semibold normal-case tracking-normal text-[#1c2430] disabled:bg-[#f2f4f7]"
        />
      </label>
      <label className="mt-3 block text-xs font-medium uppercase tracking-wide text-[#667085]">
        Driver name
        <input
          value={driverName}
          onChange={(event) => setDriverName(event.target.value)}
          disabled={watch || saving}
          autoComplete="name"
          className="mt-1 h-12 w-full rounded-xl border border-[#d0d5dd] px-3 text-base font-normal normal-case tracking-normal text-[#1c2430] disabled:bg-[#f2f4f7]"
        />
      </label>
      <label className="mt-3 block text-xs font-medium uppercase tracking-wide text-[#667085]">
        Truck registration
        <input
          value={truckRego}
          onChange={(event) => {
            truckEdited.current = true;
            setTruckRego(event.target.value);
          }}
          disabled={watch || saving}
          maxLength={20}
          autoCapitalize="characters"
          className="mt-1 h-12 w-full rounded-xl border border-[#d0d5dd] px-3 text-base font-semibold normal-case tracking-normal text-[#1c2430] disabled:bg-[#f2f4f7]"
        />
      </label>
      <label className="mt-3 block text-xs font-medium uppercase tracking-wide text-[#667085]">
        Trailer registration
        <input
          value={trailerRego}
          onChange={(event) => {
            trailerEdited.current = true;
            setTrailerRego(event.target.value);
          }}
          disabled={watch || saving}
          maxLength={20}
          autoCapitalize="characters"
          className="mt-1 h-12 w-full rounded-xl border border-[#d0d5dd] px-3 text-base font-semibold normal-case tracking-normal text-[#1c2430] disabled:bg-[#f2f4f7]"
        />
      </label>
      <button
        type="submit"
        disabled={!ready || watch || saving}
        className="mt-4 flex h-[3.15rem] w-full items-center justify-center rounded-2xl bg-[#1f9d55] px-4 text-lg font-semibold text-white disabled:opacity-60"
      >
        {saving ? 'Saving…' : 'Confirm job details'}
      </button>
    </form>
  );
}

function legsFrom(data: { legs?: Partial<JobLegs> | null }): JobLegs | null {
  const legs = data.legs;
  if (!legs || typeof legs !== 'object') return null;
  const out = typeof legs.outMeters === 'number' ? legs.outMeters : null;
  const back = typeof legs.backMeters === 'number' ? legs.backMeters : null;
  return { outMeters: out, backMeters: back };
}

export default function DriverJobScreen({ id: idProp, mode = null }: { id?: string; mode?: DriverScreenMode }) {
  const params = useParams<{ id?: string }>();
  const nav = useDriverNav();
  const id = idProp ?? params.id ?? '';
  const watch = mode === 'watch';
  const control = mode === 'control';
  const [job, setJob] = useState<DriverJob | null>(null);
  const [legs, setLegs] = useState<JobLegs | null>(null);
  const [plates, setPlates] = useState<SuggestedPlates | null>(null);
  const [actorName, setActorName] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [savingStep, setSavingStep] = useState<number | null>(null);
  const [menuOpen, setMenuOpen] = useState(false);
  const [resetting, setResetting] = useState(false);
  const [confirm, setConfirm] = useState<
    | { kind: 'diversion' | 'gate'; step: number; message: string }
    | { kind: 'fields'; step: number; message: string; missing: JourneyCaptureKey[] }
    | {
        kind: 'start' | 'rewind';
        step: number;
        message: string;
        choices: { id: string; label: string; note: string | null }[];
      }
  | null>(null);
  const [fieldFocus, setFieldFocus] = useState<JourneyCaptureKey | null>(null);
  const [captureKeys, setCaptureKeys] = useState<JourneyCaptureKey[] | null>(null);
  const [customFieldNames, setCustomFieldNames] = useState<string[]>([]);
  const [diversionRefresh, setDiversionRefresh] = useState(0);
  const [view, setView] = useState<'job' | 'log'>('job');
  const [jobPollMs, setJobPollMs] = useState(600_000);
  const [blocked, setBlocked] = useState<string | null>(null);
  const [closing, setClosing] = useState(false);

  useEffect(() => {
    let cancelled = false;
    setCaptureKeys(null);
    const login = nav.email?.trim() || nav.driverName?.trim() || '';
    const jobUrl = `/api/driver-jobs/${encodeURIComponent(id)}${login ? `?login=${encodeURIComponent(login)}` : ''}`;
    fetch(jobUrl, { cache: 'no-store' })
      .then(async (r) => {
        const data = await r.json();
        if (!r.ok) throw new Error(data?.error ?? r.statusText);
        return data;
      })
      .then((data) => {
        if (!cancelled) {
          setJob(data.row as DriverJob);
          if (Array.isArray(data.row?.customFieldNames)) setCustomFieldNames(data.row.customFieldNames);
          const nextKeys = readCaptureKeys(data.captureKeys);
          if (nextKeys) setCaptureKeys(nextKeys);
          const nextLegs = legsFrom(data);
          if (nextLegs) setLegs(nextLegs);
          setPlates(
            data.plates && typeof data.plates === 'object'
              ? {
                  truckRego: String(data.plates.truckRego ?? ''),
                  trailerRego: String(data.plates.trailerRego ?? ''),
                }
              : null,
          );
          if (typeof data.driverJobPollSeconds === 'number' && data.driverJobPollSeconds >= 60) {
            setJobPollMs(data.driverJobPollSeconds * 1000);
          }
        }
      })
      .catch((e) => {
        if (!cancelled) setError(e instanceof Error ? e.message : String(e));
      })
      .finally(() => {
        if (!cancelled) setLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [id, nav.email, nav.driverName]);

  useEffect(() => {
    if (watch || control || !id) return;
    const driverKey = driverOpenKey(nav);
    if (!driverKey) return;
    let cancelled = false;
    fetch(`/api/driver-jobs/${encodeURIComponent(id)}/open`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ driverKey }),
    })
      .then(async (response) => {
        const data = await response.json();
        if (!response.ok) throw new Error(data?.error ?? response.statusText);
        return data;
      })
      .then((data) => {
        if (!cancelled && data?.row) setJob(data.row as DriverJob);
      })
      .catch((err) => {
        if (!cancelled) setBlocked(err instanceof Error ? err.message : String(err));
      });
    return () => {
      cancelled = true;
    };
  }, [watch, control, id, nav]);

  async function closeJob() {
    if (!id || closing) return;
    const driverKey = driverOpenKey(nav);
    setClosing(true);
    setMenuOpen(false);
    try {
      if (driverKey) {
        const response = await fetch(`/api/driver-jobs/${encodeURIComponent(id)}/open`, {
          method: 'DELETE',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ driverKey }),
        });
        const data = await response.json();
        if (!response.ok) throw new Error(data?.error ?? response.statusText);
      }
      nav.push('/home');
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
      setClosing(false);
    }
  }

  useEffect(() => {
    if (!control || !id) return;
    const actor = staffActorPayload();
    if (!actor) {
      setError('Sign in as an admin to control this job.');
      return;
    }
    let cancelled = false;
    fetch(`/api/driver-jobs/${encodeURIComponent(id)}/ghost`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ at: phoneLocalStamp(), actor, control: true }),
    })
      .then(async (response) => {
        const data = await response.json();
        if (!response.ok) throw new Error(data?.error ?? response.statusText);
        if (!cancelled) setActorName(typeof data?.actor?.name === 'string' ? data.actor.name : actor.email);
      })
      .catch((err) => {
        if (!cancelled) setError(err instanceof Error ? err.message : String(err));
      });
    return () => {
      cancelled = true;
    };
  }, [control, id]);

  useEffect(() => {
    if (watch || control || !id) return;
    const timer = setInterval(() => {
      fetch(`/api/driver-jobs/${encodeURIComponent(id)}`, { cache: 'no-store' })
        .then(async (response) => {
          const data = await response.json();
          if (!response.ok) throw new Error(data?.error ?? response.statusText);
          return data;
        })
        .then((data) => {
          setJob(data.row as DriverJob);
          if (Array.isArray(data.row?.customFieldNames)) setCustomFieldNames(data.row.customFieldNames);
          const nextKeys = readCaptureKeys(data.captureKeys);
          if (nextKeys) setCaptureKeys(nextKeys);
          const nextLegs = legsFrom(data);
          if (nextLegs) setLegs(nextLegs);
          if (typeof data.driverJobPollSeconds === 'number' && data.driverJobPollSeconds >= 60) {
            setJobPollMs(data.driverJobPollSeconds * 1000);
          }
        })
        .catch(() => undefined);
    }, jobPollMs);
    return () => clearInterval(timer);
  }, [watch, control, id, jobPollMs]);

  useEffect(() => {
    if ((!watch && !control) || !id) return;
    const timer = setInterval(() => {
      fetch(`/api/driver-jobs/${encodeURIComponent(id)}`, { cache: 'no-store' })
        .then(async (response) => {
          const data = await response.json();
          if (!response.ok) throw new Error(data?.error ?? response.statusText);
          return data;
        })
        .then((data) => {
          setJob(data.row as DriverJob);
          if (Array.isArray(data.row?.customFieldNames)) setCustomFieldNames(data.row.customFieldNames);
          const nextKeys = readCaptureKeys(data.captureKeys);
          if (nextKeys) setCaptureKeys(nextKeys);
          const nextLegs = legsFrom(data);
          if (nextLegs) setLegs(nextLegs);
        })
        .catch(() => undefined);
    }, 15_000);
    return () => clearInterval(timer);
  }, [watch, control, id]);

  function staffFields(): { control?: true; actor?: { email: string; role: 'Super Admin' | 'Admin' } } {
    if (!control) return {};
    const actor = staffActorPayload();
    return actor ? { control: true, actor } : {};
  }

  async function confirmDetails(values: { driverName: string; truckId: string; truckRego: string; trailerRego: string }) {
    if (!job || watch) return;
    if (control && !staffActorPayload()) {
      setError('Sign in as an admin to control this job.');
      return;
    }
    setError(null);
    setSavingStep(0);
    try {
      const res = await fetch(`/api/driver-jobs/${encodeURIComponent(id)}/details`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          ...values,
          login: nav.email?.trim() || nav.driverName?.trim() || '',
          at: phoneLocalStamp(),
          ...staffFields(),
        }),
      });
      const data = await res.json();
      if (!res.ok) throw new Error(data?.error ?? res.statusText);
      setJob(data.row as DriverJob);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setSavingStep(null);
    }
  }

  async function passGate(
    step: number,
    options?: {
      confirmed?: boolean;
      endDiversion?: boolean;
      startChoice?: 'drive' | 'winery' | 'now';
      rewindChoice?: 'fence' | 'now';
    },
  ) {
    if (!job || watch) return;
    if (control && !staffActorPayload()) {
      setError('Sign in as an admin to control this job.');
      return;
    }
    setError(null);
    setSavingStep(step);
    try {
      const res = await fetch(`/api/driver-jobs/${encodeURIComponent(id)}/step`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          step,
          at: phoneLocalStamp(),
          confirmed: options?.confirmed === true,
          endDiversion: options?.endDiversion === true,
          startChoice: options?.startChoice,
          rewindChoice: options?.rewindChoice,
          ...staffFields(),
        }),
      });
      const data = await res.json();
      if (!res.ok) throw new Error(data?.error ?? res.statusText);
      if (options?.endDiversion) setDiversionRefresh((n) => n + 1);
      if (
        data?.needsConfirm &&
        (data.kind === 'start' || data.kind === 'rewind') &&
        typeof data.message === 'string' &&
        Array.isArray(data.choices)
      ) {
        const allowed = data.kind === 'start' ? ['drive', 'winery', 'now'] : ['fence', 'now'];
        const choices = data.choices.filter(
          (choice: { id?: unknown; label?: unknown }) =>
            typeof choice.id === 'string' && allowed.includes(choice.id) && typeof choice.label === 'string',
        );
        setConfirm({
          kind: data.kind,
          step,
          message: data.message,
          choices: choices.map((choice: { id: string; label: string; note?: unknown }) => ({
            id: choice.id,
            label: choice.label,
            note: typeof choice.note === 'string' ? choice.note : null,
          })),
        });
        return;
      }
      if (data?.needsConfirm && data.kind === 'fields' && typeof data.message === 'string') {
        const allowed: JourneyCaptureKey[] = ['fieldDocket', 'photo', 'weight', 'finalLoad', 'containsMog'];
        const missing = Array.isArray(data.missing)
          ? data.missing.filter((key: unknown): key is JourneyCaptureKey => typeof key === 'string' && allowed.includes(key as JourneyCaptureKey))
          : [];
        setConfirm({ kind: 'fields', step, message: data.message, missing });
        return;
      }
      if (data?.needsConfirm && typeof data.message === 'string') {
        setConfirm({
          kind: data.kind === 'diversion' ? 'diversion' : 'gate',
          step,
          message: data.message,
        });
        return;
      }
      setConfirm(null);
      setJob(data.row as DriverJob);
      const nextLegs = legsFrom(data);
      if (nextLegs) setLegs(nextLegs);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setSavingStep(null);
    }
  }

  async function declineGate(pending: { step: number; message: string }) {
    setConfirm(null);
    if (watch) return;
    try {
      const res = await fetch(`/api/driver-jobs/${encodeURIComponent(id)}/log`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ step: pending.step, at: phoneLocalStamp(), detail: pending.message, ...staffFields() }),
      });
      const data = await res.json();
      if (!res.ok) throw new Error(data?.error ?? res.statusText);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  }

  async function resetJob() {
    setMenuOpen(false);
    setError(null);
    setResetting(true);
    try {
      const res = await fetch(`/api/driver-jobs/${encodeURIComponent(id)}/reset`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(staffFields()),
      });
      const data = await res.json();
      if (!res.ok) throw new Error(data?.error ?? res.statusText);
      setJob(data.row as DriverJob);
      setLegs((current) => ({ outMeters: null, backMeters: current?.backMeters ?? null }));
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setResetting(false);
    }
  }

  const done = job ? completedGateCount(job) : 0;
  const customLines = linesForJob(job?.custom_fields, customFieldNames);
  const nextStep = done < DRIVER_GATES.length ? done + 1 : null;
  const wineryEta = job && done === 3 ? wineryArrivalEta(job) : null;
  const approach = useJobApproach(job?.id ?? 0, done);
  const travelMeters =
    job && (done === 1 || done === 3) && approach.reading
      ? { meters: approach.reading.meters ?? null, inside: approach.reading.inside === true }
      : null;
  const remaining = travelMeters ? (travelMeters.inside ? 0 : travelMeters.meters) : null;
  const journey = legs
    ? {
        outMeters: done >= 1 ? legs.outMeters : null,
        backMeters: legs.backMeters,
        active: done === 1 ? ('out' as const) : done === 3 ? ('back' as const) : null,
        remaining,
        eta: done === 3 ? wineryEta : null,
      }
    : null;
  const tripMeters = done === 1 ? legs?.outMeters ?? null : done === 3 ? legs?.backMeters ?? null : null;

  return (
    <div className="relative flex min-h-full flex-1 flex-col">
      <div className="px-4 pb-2 pt-[max(0.75rem,env(safe-area-inset-top))]">
        <div className="flex items-start gap-2">
          <div className="flex min-w-0 flex-1 items-start gap-1 pt-0.5">
            <DriverLink
              to="/home"
              aria-label="Job list"
              className="inline-flex h-8 w-8 shrink-0 items-center justify-center text-[1.75rem] leading-none text-[#175cd3]"
            >
              ‹
            </DriverLink>
            <div className="min-w-0">
            {job?.company_name?.trim() ? (
              <p className="truncate text-xs font-medium text-[#344054]">{job.company_name}</p>
            ) : null}
            {job?.group_name?.trim() ? <p className="truncate text-xs text-[#667085]">{job.group_name}</p> : null}
            <h1 className="truncate text-xl font-semibold tracking-tight text-[#1c2430]">{job?.job_id || (loading ? '…' : 'Job')}</h1>
            {job && (
              <p className="mt-0.5 truncate text-sm text-[#475467]">
                {[job.vineyard_name, job.winery_name].filter(Boolean).join(' → ') || 'No vineyard or winery'}
              </p>
            )}
            </div>
          </div>
          <div className="relative shrink-0">
            <button
              type="button"
              aria-label="Job menu"
              aria-expanded={menuOpen}
              onClick={() => setMenuOpen((open) => !open)}
              className="flex h-11 w-11 items-center justify-center rounded-full text-2xl leading-none text-[#344054]"
            >
              ⋯
            </button>
            {menuOpen && (
              <>
                <button
                  type="button"
                  aria-label="Close menu"
                  className="fixed inset-0 z-10 cursor-default"
                  onClick={() => setMenuOpen(false)}
                />
                <div className="absolute right-0 top-11 z-20 min-w-[10.5rem] overflow-hidden rounded-xl bg-white shadow-lg ring-1 ring-black/10">
                  <button
                    type="button"
                    onClick={() => {
                      setMenuOpen(false);
                      const jobName = job?.job_id?.trim() || '';
                      const jobKey = job?.id != null ? String(job.id) : id;
                      const gps = new URLSearchParams({ from: 'job', id: jobKey });
                      if (jobName) gps.set('job', jobName);
                      nav.push(`/gps?${gps.toString()}`);
                    }}
                    className="block w-full px-4 py-3 text-left text-base text-[#1c2430]"
                  >
                    GPS status
                  </button>
                  <button
                    type="button"
                    onClick={() => {
                      setMenuOpen(false);
                      setView('log');
                    }}
                    className="block w-full border-t border-[#eaecf0] px-4 py-3 text-left text-base text-[#1c2430]"
                  >
                    Log
                  </button>
                  {!watch && !control && job && !job.step_5_click?.trim() && (
                    <button
                      type="button"
                      disabled={closing}
                      onClick={() => void closeJob()}
                      className="block w-full border-t border-[#eaecf0] px-4 py-3 text-left text-base text-[#1c2430] disabled:opacity-60"
                    >
                      {closing ? 'Closing…' : 'Close job'}
                    </button>
                  )}
                  {!watch && (
                    <button
                      type="button"
                      disabled={resetting}
                      onClick={() => void resetJob()}
                      className="block w-full border-t border-[#eaecf0] px-4 py-3 text-left text-base text-[#1c2430] disabled:opacity-60"
                    >
                      {resetting ? 'Resetting…' : 'Reset job'}
                    </button>
                  )}
                  <DriverLink
                    to="/home"
                    className="block w-full border-t border-[#eaecf0] px-4 py-3 text-left text-base text-[#1c2430]"
                  >
                    All jobs
                  </DriverLink>
                </div>
              </>
            )}
          </div>
          <LocationServiceStatus variant="phone" inline />
        </div>
      </div>

      {watch && (
        <p className="mx-4 mb-3 rounded-xl bg-[#eff8ff] px-3 py-2 text-sm leading-snug text-[#175cd3]">
          Watching only. These are the driver&apos;s buttons and fence alerts. Nothing on this screen can be tapped.
        </p>
      )}
      {control && actorName && (
        <p className="mx-4 mb-3 rounded-xl bg-[#fffaeb] px-3 py-2 text-sm leading-snug text-[#b54708]">
          Controlling this job as {actorName}. Taps are stored in the job log as you, not the driver.
        </p>
      )}
      {error && <p className="mx-4 mb-3 rounded-xl bg-[#fee4e2] px-3 py-2 text-base text-[#b42318]">{error}</p>}

      {blocked ? (
        <div className="mx-4 mb-3 rounded-xl bg-[#e6f3ec] px-4 py-3">
          <p className="text-base text-[#1f7a4d]">{blocked}</p>
          <DriverLink to="/home" className="mt-2 inline-block text-base font-semibold text-[#175cd3]">
            Job list
          </DriverLink>
        </div>
      ) : loading ? (
        <p className="px-4 text-base text-[#667085]">Loading job…</p>
      ) : !job ? (
        <p className="px-4 text-base text-[#667085]">Job not found.</p>
      ) : (
        <>
          <GateSpeechPlayer
            step={approach.reading?.step}
            alert={approach.reading?.proximity ?? null}
            remind={approach.reading?.remind === true}
            speechKey={
              approach.reading?.speechKey === 'leaving-vineyard' || approach.reading?.speechKey === 'red-3'
                ? approach.reading.speechKey
                : undefined
            }
          />
          {view === 'log' ? (
          <>
            <div className="px-4 pb-2">
              <button type="button" onClick={() => setView('job')} className="h-10 text-base font-semibold text-[#175cd3]">
                Return
              </button>
            </div>
            <DriverJobLog jobId={job.id} />
          </>
        ) : (
        <>
          <JobDetails job={job} />
          <GateTrack job={job} travelMeters={travelMeters} journey={journey} />
          {done === 1 || done === 2 || done === 3 || done === 4 ? (
            <ApproachMeters
              reading={approach.reading}
              loading={approach.loading}
              tripMeters={tripMeters}
            />
          ) : null}
          <div className="mx-4 mb-1 flex items-center justify-end gap-1 overflow-x-auto">
            <DriverDiversionControl jobId={job.id} refreshKey={diversionRefresh} embedded readOnly={watch} control={control} />
          </div>
          <div className="flex flex-col gap-3 px-4 py-4 pb-[max(1.25rem,env(safe-area-inset-bottom))]">
            {customLines.length > 0 && <CustomFieldLines lines={customLines} tone="job" links />}
            <JourneyFields
              jobId={id}
              job={job}
              watch={watch}
              staff={staffFields()}
              keys={captureKeys ?? undefined}
              focus={fieldFocus}
              onFocusHandled={() => setFieldFocus(null)}
              onSaved={setJob}
            />
            <ConfirmJobDetails
              key={`${job.id}:${job.step_0_click ?? 'open'}`}
              job={job}
              plates={plates}
              watch={watch}
              saving={savingStep === 0}
              onConfirm={(values) => void confirmDetails(values)}
            />
            {DRIVER_GATES.map((gate) => {
              const active = gate.step === nextStep && (gate.step !== 1 || jobDetailsConfirmed(job));
              const complete = gate.step <= done;
              const activity = complete ? gateActivity(job, gate.step) : null;
              const gps = activity ? gateShownGps(job, gate.step) : null;
              const hover = activity ? gateFenceHover(job, gate.step) : null;
              const label = complete
                ? `Step ${gate.step} · ${gate.title} · ${gateClock(job[gate.key])}`
                : gate.step === 4 && wineryEta
                  ? `Step ${gate.step} · ${gate.title} · ${wineryEta}`
                  : `Step ${gate.step} · ${gate.title}`;
              const leave = gate.step === 5 ? endJobLeaveClock(job) : null;
              const marker = active ? approach.reading?.proximity : null;
              const crossed = active && marker === 'red' ? approach.reading?.crossedAt : null;
              const crossedLabel = crossed
                ? gate.step === 5
                  ? `Left the winery at ${gateClock(crossed)}. End the job.`
                  : gate.step === 3
                    ? `GPS left the fence at ${gateClock(crossed)}`
                    : `GPS entered the fence at ${gateClock(crossed)}`
                : null;
              return (
                <button
                  key={gate.step}
                  type="button"
                  disabled={!active || savingStep != null || confirm != null}
                  title={hover ?? undefined}
                  onClick={() => {
                    if (watch) return;
                    void passGate(gate.step);
                  }}
                  className={
                    active
                      ? 'flex min-h-[3.15rem] w-full items-center gap-2 rounded-2xl bg-[#1f9d55] px-4 py-2 text-left text-lg font-semibold text-white disabled:opacity-60'
                      : 'flex h-[3.15rem] w-full items-center rounded-2xl bg-[#e4e7ec] px-4 text-left text-base font-medium text-[#98a2b3]'
                  }
                >
                  <span className="min-w-0 flex-1">
                    <span className="block truncate">{savingStep === gate.step ? 'Saving…' : label}</span>
                    {crossedLabel ? (
                      <span className="mt-0.5 block truncate text-[11px] font-medium leading-tight text-white/90" title={crossed ?? undefined}>
                        {crossedLabel}
                      </span>
                    ) : null}
                  </span>
                  {activity ? (
                    <span
                      className={`ml-2 shrink-0 text-xs font-semibold ${activity === 'hard' ? 'text-[#1f9d55]' : 'text-[#b54708]'}`}
                    >
                      {activity === 'hard' ? 'Hard' : activity === 'soft' ? 'Soft' : 'Manual'}
                      {gps && activity !== 'manual' ? ` ${gateClock(gps)}` : ''}
                      {leave && !gps ? ` · left ${gateClock(leave)}` : ''}
                    </span>
                  ) : null}
                  {marker === 'yellow' || marker === 'red' ? (
                    <ProximityMark
                      kind={marker}
                      reminded={approach.reading?.remind === true}
                      title={
                        approach.reading?.speechKey === 'leaving-vineyard'
                          ? 'Are you leaving the vineyard?'
                          : gate.step === 5 && marker === 'red'
                            ? 'You have left the winery. End the job.'
                            : undefined
                      }
                    />
                  ) : null}
                </button>
              );
            })}
            {nextStep == null && (
              <p className="text-center text-base font-medium text-[#1f9d55]">Job finished</p>
            )}
          </div>
          {confirm && (
            <div className="fixed inset-0 z-[80] flex items-center justify-center bg-black/45 p-4" role="dialog" aria-modal="true">
              <div className="w-full max-w-[22rem] rounded-2xl bg-white p-5 shadow-xl">
                <p className="text-lg leading-snug text-[#1c2430]">{confirm.message}</p>
                {confirm.kind === 'start' || confirm.kind === 'rewind' ? (
                  <div className="mt-5 flex flex-col gap-2">
                    {confirm.choices.map((choice) => (
                      <button
                        key={choice.id}
                        type="button"
                        disabled={savingStep != null}
                        onClick={() =>
                          void passGate(
                            confirm.step,
                            confirm.kind === 'start'
                              ? { startChoice: choice.id as 'drive' | 'winery' | 'now' }
                              : { rewindChoice: choice.id as 'fence' | 'now' },
                          )
                        }
                        className={`min-h-12 rounded-2xl px-3 py-2 text-left text-base font-semibold disabled:opacity-60 ${
                          choice.id === 'now' ? 'bg-[#e4e7ec] text-[#1c2430]' : 'bg-[#1f9d55] text-white'
                        }`}
                      >
                        <span className="block">{choice.label}</span>
                        {choice.note ? <span className={`mt-0.5 block text-sm font-medium ${choice.id === 'now' ? 'text-[#475467]' : 'text-white/90'}`}>{choice.note}</span> : null}
                      </button>
                    ))}
                    <button
                      type="button"
                      onClick={() => void declineGate(confirm)}
                      className="h-12 rounded-2xl bg-white text-base font-semibold text-[#475467]"
                    >
                      Cancel
                    </button>
                  </div>
                ) : confirm.kind === 'fields' ? (
                  <div className="mt-5 flex flex-col gap-2">
                    <button
                      type="button"
                      onClick={() => {
                        setFieldFocus(confirm.missing[0] ?? null);
                        setConfirm(null);
                      }}
                      className="h-12 rounded-2xl bg-[#1f9d55] text-base font-semibold text-white"
                    >
                      Enter them
                    </button>
                    <button
                      type="button"
                      onClick={() => setConfirm(null)}
                      className="h-12 rounded-2xl bg-[#e4e7ec] text-base font-semibold text-[#1c2430]"
                    >
                      Cancel
                    </button>
                  </div>
                ) : (
                <div className="mt-5 flex gap-3">
                  <button
                    type="button"
                    onClick={() => {
                      if (confirm.kind === 'gate') void declineGate(confirm);
                      else setConfirm(null);
                    }}
                    className="h-12 flex-1 rounded-2xl bg-[#e4e7ec] text-base font-semibold text-[#1c2430]"
                  >
                    Cancel
                  </button>
                  <button
                    type="button"
                    disabled={savingStep != null}
                    onClick={() =>
                      void passGate(
                        confirm.step,
                        confirm.kind === 'diversion' ? { endDiversion: true } : { confirmed: true },
                      )
                    }
                    className="h-12 flex-1 rounded-2xl bg-[#1f9d55] text-base font-semibold text-white disabled:opacity-60"
                  >
                    {savingStep === confirm.step ? 'Saving…' : confirm.kind === 'diversion' ? 'End diversion' : 'Yes'}
                  </button>
                </div>
                )}
              </div>
            </div>
          )}
        </>
          )}
        </>
      )}
    </div>
  );
}
