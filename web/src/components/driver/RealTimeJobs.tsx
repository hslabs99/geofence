'use client';

import { useEffect, useMemo, useState, type ReactNode } from 'react';
import DriverJobLog from '@/components/driver/DriverJobLog';
import GateTrack, { type CheckpointMark, type GpsTruckTip, type TruckMeters } from '@/components/driver/GateTrack';
import { locationAgeSeconds } from '@/components/driver/useLocationAge';
import {
  DRIVER_GATES,
  completedGateCount,
  gateChoiceDetail,
  gateClock,
  gateJobSummaries,
  type GateChoiceEvent,
  gateManual,
  jobDetailsConfirmed,
  minutesBetween,
  truckStage,
  wineryArrivalEta,
  type DriverJob,
} from '@/lib/driver-jobs';
import type { LiveDriverJob, LivePlace } from '@/lib/live-driver-jobs';
import { journeyCaptureKeys, journeyFieldFilled, type JourneyCaptureKey } from '@/lib/journey-capture';
import { driverReadWaitMs, type DriverReadSchedule } from '@/lib/driver-read-schedule';

const POLL_MS = 30_000;

const selectCls =
  'w-full max-w-[16rem] rounded border border-zinc-300 bg-white px-2 py-1 text-xs dark:border-zinc-600 dark:bg-zinc-800';

const MODES = [
  { id: 'to-winery', title: 'To winery', match: (done: number) => done === 3 },
  { id: 'unloading', title: 'Unloading', match: (done: number) => done === 4 },
  { id: 'loading', title: 'Loading', match: (done: number) => done === 2 },
  { id: 'to-vineyard', title: 'To vineyard', match: (done: number) => done === 1 },
] as const;

function jobMode(done: number): string | null {
  return MODES.find((mode) => mode.match(done))?.title ?? null;
}

function RefreshClock({
  secondsLeft,
  pollSeconds,
  refreshing,
  onRefresh,
}: {
  secondsLeft: number | null;
  pollSeconds: number;
  refreshing: boolean;
  onRefresh: () => void;
}) {
  const fraction =
    secondsLeft == null || pollSeconds <= 0 ? 0 : Math.min(1, Math.max(0, secondsLeft / pollSeconds));
  const radius = 14;
  const circumference = 2 * Math.PI * radius;
  const label =
    refreshing || (secondsLeft != null && secondsLeft <= 0)
      ? 'Refreshing'
      : secondsLeft == null
        ? 'Waiting for the next refresh'
        : `Next refresh in ${secondsLeft} seconds`;

  return (
    <div className="flex items-center gap-2">
      <div className="relative h-9 w-9 shrink-0" role="timer" aria-label={label} title={label}>
        <svg viewBox="0 0 36 36" className="h-9 w-9 -rotate-90" aria-hidden="true">
          <circle cx="18" cy="18" r={radius} fill="none" className="stroke-zinc-200 dark:stroke-zinc-700" strokeWidth="3" />
          <circle
            cx="18"
            cy="18"
            r={radius}
            fill="none"
            className="stroke-blue-600 transition-[stroke-dashoffset] duration-1000 ease-linear dark:stroke-blue-400"
            strokeWidth="3"
            strokeLinecap="round"
            strokeDasharray={circumference}
            strokeDashoffset={circumference * (1 - fraction)}
          />
        </svg>
        <span className="absolute inset-0 flex items-center justify-center text-[11px] font-semibold tabular-nums text-zinc-900 dark:text-zinc-100">
          {secondsLeft == null ? '…' : secondsLeft}
        </span>
      </div>
      <button
        type="button"
        onClick={onRefresh}
        disabled={refreshing}
        className="rounded border border-zinc-300 px-2.5 py-1 text-xs font-medium text-zinc-800 hover:bg-zinc-50 disabled:opacity-50 dark:border-zinc-600 dark:text-zinc-100 dark:hover:bg-zinc-800"
      >
        {refreshing ? 'Refreshing…' : 'Refresh now'}
      </button>
    </div>
  );
}

/** Started, and step 5 has not been recorded. */
function isLiveJob(job: DriverJob): boolean {
  return Boolean(job.step_1_click?.trim()) && !job.step_5_click?.trim();
}

/** Share of this road already behind the truck. Outbound uses the start fix. The return uses the two fences. */
function journeyShare(total: number | null, remaining: number | null): number | null {
  if (total == null || remaining == null || total <= 0) return null;
  return Math.min(100, Math.max(0, Math.round((1 - remaining / total) * 100)));
}

function minuteLabel(seconds: number | null): string | null {
  if (seconds == null) return null;
  const mins = Math.max(0, Math.round(seconds / 60));
  return mins === 1 ? '1 min' : `${mins} min`;
}

/** Minutes still to go, from the time already spent on the share already covered. */
function etaMinutesLeft(legStart: string | null | undefined, percent: number | null, now: Date): number | null {
  if (percent == null || percent < 5 || percent >= 100) return null;
  const elapsed = locationAgeSeconds(legStart, now);
  if (elapsed == null || elapsed < 60) return null;
  const remainingSec = (elapsed * (100 - percent)) / percent;
  if (!Number.isFinite(remainingSec)) return null;
  return Math.max(0, Math.round(remainingSec / 60));
}

/** Rough arrival clock from the time already spent on the share already covered. */
function progressEta(legStart: string | null | undefined, percent: number | null, now: Date): string | null {
  const mins = etaMinutesLeft(legStart, percent, now);
  if (mins == null) return null;
  const eta = new Date(now.getTime() + mins * 60 * 1000);
  const clock = new Intl.DateTimeFormat('en-GB', {
    timeZone: 'Pacific/Auckland',
    hour: '2-digit',
    minute: '2-digit',
    hourCycle: 'h23',
  }).format(eta);
  const day = new Intl.DateTimeFormat('en-GB', {
    timeZone: 'Pacific/Auckland',
    day: '2-digit',
    month: '2-digit',
  }).format(eta);
  const today = new Intl.DateTimeFormat('en-GB', {
    timeZone: 'Pacific/Auckland',
    day: '2-digit',
    month: '2-digit',
  }).format(now);
  return day === today ? clock : `${day} ${clock}`;
}

function textOf(value: string | null | undefined): string {
  const s = value == null ? '' : String(value).trim();
  return s || '—';
}

function distinct(rows: LiveDriverJob[], key: 'driver' | 'winery_name' | 'vineyard_name'): string[] {
  const seen = new Set<string>();
  for (const row of rows) {
    const value = row[key]?.trim();
    if (value) seen.add(value);
  }
  return [...seen].sort((a, b) => a.localeCompare(b, undefined, { sensitivity: 'base' }));
}

function metersOrInfinity(meters: number | null): number {
  return meters == null ? Number.POSITIVE_INFINITY : meters;
}

/** Coming-in trucks first, then at the winery, at the vineyard, then outbound. */
function stageRank(done: number): number {
  if (done === 3) return 0;
  if (done === 4) return 1;
  if (done === 2) return 2;
  if (done === 1) return 3;
  return 4;
}

function compareJobs(a: LiveDriverJob, b: LiveDriverJob): number {
  const doneA = completedGateCount(a);
  const doneB = completedGateCount(b);
  const liveA = isLiveJob(a);
  const liveB = isLiveJob(b);
  if (liveA !== liveB) return liveA ? -1 : 1;
  if (!liveA) {
    const endedA = a.step_5_click?.trim() || '';
    const endedB = b.step_5_click?.trim() || '';
    if (endedA !== endedB) return endedB.localeCompare(endedA);
    return a.job_id.localeCompare(b.job_id, undefined, { sensitivity: 'base' });
  }
  const rank = stageRank(doneA) - stageRank(doneB);
  if (rank !== 0) return rank;
  if (doneA === 3) {
    const delta = metersOrInfinity(a.place.wineryMeters) - metersOrInfinity(b.place.wineryMeters);
    if (delta !== 0) return delta;
  }
  if (doneA === 1) {
    const delta = metersOrInfinity(a.place.vineyardMeters) - metersOrInfinity(b.place.vineyardMeters);
    if (delta !== 0) return delta;
  }
  return a.job_id.localeCompare(b.job_id, undefined, { sensitivity: 'base' });
}

function manualLabels(job: DriverJob): string[] {
  return DRIVER_GATES.filter((gate) => gateManual(job, gate.step)).map((gate) => `step ${gate.step} ${gate.title}`);
}

/** Device, the assigned driver, and the name typed at stage 0 once that stage is saved. */
function deviceDriverLine(job: DriverJob): string {
  const device = textOf(job.truck_id);
  const assigned = job.driver?.trim() ?? '';
  const entered = job.confirmed_driver?.trim() ?? '';
  const base = assigned ? `${device} · ${assigned}` : device;
  if (!jobDetailsConfirmed(job) || !entered) return base;
  if (assigned.toLowerCase() === entered.toLowerCase()) return `${device} · entered ${entered}`;
  return `${base} · entered ${entered}`;
}

function accountLabel(account: string | null | undefined): string {
  if (account === 'delegat') return 'Delegat';
  if (account === 'others') return 'Others';
  return '';
}

/** Client and VWork template. A job with no client and no template was added by hand. */
function clientTemplateLine(job: DriverJob): string {
  const client = job.company_name?.trim() ?? '';
  const template = job.template?.trim() ?? '';
  const account = accountLabel(job.vwork_account);
  if (!client && !template) return account ? `manual job · ${account}` : 'manual job';
  if (client && template) return `${client} (${template})`;
  return client || template || account || '—';
}

function checkpointText(
  step: 2 | 3 | 4 | 5 | null,
  alert: 'yellow' | 'red' | null,
  crossedAt: string | null,
  remind: boolean,
): string | null {
  if (step == null || alert == null) return null;
  if (alert === 'yellow') return `Soft alert · close to the ${step === 4 ? 'winery' : 'vineyard'}`;
  if (step === 5) {
    const clock = gateClock(crossedAt);
    return clock === '--:--' ? 'Left the winery · end the job' : `Left the winery · end the job · ${clock}`;
  }
  if (step === 3 && remind) return 'Hard alert · heading to the winery';
  if (step === 3) {
    const clock = gateClock(crossedAt);
    return clock === '--:--' ? 'Hard alert · left the vineyard' : `Hard alert · left the vineyard · ${clock}`;
  }
  return step === 4 ? 'Hard alert · inside the winery' : 'Hard alert · inside the vineyard';
}

function travelMeters(job: DriverJob, place: LivePlace): TruckMeters | null {
  const done = completedGateCount(job);
  if (done === 1) return { meters: place.vineyardMeters, inside: place.vineyardInside };
  if (done === 3) return { meters: place.wineryMeters, inside: place.wineryInside };
  return null;
}

function expectedLabel(value: string | null): string {
  if (value === '60+') return 'more than 60 min';
  if (value === '15' || value === '30' || value === '45' || value === '60') return `${value} min`;
  return '—';
}

function formatClock(seconds: number): string {
  const s = Math.max(0, seconds);
  const h = Math.floor(s / 3600);
  const m = Math.floor((s % 3600) / 60);
  const sec = s % 60;
  const pad = (n: number) => String(n).padStart(2, '0');
  if (h > 0) return `${h}:${pad(m)}:${pad(sec)}`;
  return `${pad(m)}:${pad(sec)}`;
}

function yesNoLabel(value: string | null | undefined): string {
  const text = value?.trim().toLowerCase();
  if (text === 'yes') return 'Yes';
  if (text === 'no') return 'No';
  return 'Not entered';
}

function JourneyIcons({ job }: { job: LiveDriverJob }) {
  const [photoUrl, setPhotoUrl] = useState<string | null>(null);
  const keys = job.captureKeys ?? journeyCaptureKeys(job.vwork_account);
  const finalLoad = yesNoLabel(job.final_load);
  const containsMog = yesNoLabel(job.contains_mog);
  const docket = job.field_docket_number?.trim() || 'Not entered';
  const weight = job.weighbridge_weight?.trim() || 'Not entered';
  const hasPhoto = job.has_weighbridge_photo === true;

  useEffect(() => {
    return () => {
      if (photoUrl) URL.revokeObjectURL(photoUrl);
    };
  }, [photoUrl]);

  function loadPhoto() {
    if (!hasPhoto) return;
    fetch(`/api/driver-jobs/${job.id}/weighbridge-photo`, { cache: 'no-store' })
      .then(async (response) => (response.ok ? response.blob() : null))
      .then((blob) => {
        if (!blob) return;
        setPhotoUrl((current) => {
          if (current) URL.revokeObjectURL(current);
          return URL.createObjectURL(blob);
        });
      })
      .catch(() => undefined);
  }

  if (keys.length === 0) return null;

  function iconFor(key: JourneyCaptureKey) {
    const filled = journeyFieldFilled(key, job);
    if (key === 'fieldDocket') return <HoverIcon key={key} label={`Field docket: ${docket}`} filled={filled} icon={<DocketIcon />} />;
    if (key === 'finalLoad') return <HoverIcon key={key} label={`Final load: ${finalLoad}`} filled={filled} icon={<FlagIcon />} />;
    if (key === 'containsMog') return <HoverIcon key={key} label={`Contains MOG: ${containsMog}`} filled={filled} icon={<MogIcon />} />;
    if (key === 'weight') return <HoverIcon key={key} label={`Weighbridge weight: ${weight}`} filled={filled} icon={<WeightIcon />} />;
    return (
      <HoverIcon
        key={key}
        label={hasPhoto ? 'Weighbridge docket photo' : 'No weighbridge photo'}
        filled={filled}
        onOpen={loadPhoto}
        icon={<CameraIcon />}
        detail={
          hasPhoto ? (
            photoUrl ? (
              // eslint-disable-next-line @next/next/no-img-element
              <img src={photoUrl} alt="Weighbridge docket" className="mt-1 max-h-36 max-w-[12rem] rounded bg-white object-contain" />
            ) : (
              <span className="mt-1 block text-center">Loading photo…</span>
            )
          ) : null
        }
      />
    );
  }

  return <div className="flex items-center gap-1.5 pt-1">{keys.map((key) => iconFor(key))}</div>;
}

function HoverIcon({
  label,
  filled,
  onOpen,
  icon,
  detail,
}: {
  label: string;
  filled: boolean;
  onOpen?: () => void;
  icon: ReactNode;
  detail?: ReactNode;
}) {
  return (
    <span className="group/tip relative inline-flex" onMouseEnter={onOpen} onFocus={onOpen}>
      <span
        tabIndex={0}
        className={`inline-flex h-5 w-5 items-center justify-center rounded ${filled ? 'text-[#1f9d55]' : 'text-[#b42318]'}`}
        aria-label={label}
      >
        {icon}
      </span>
      <span className="pointer-events-none invisible absolute left-full top-0 z-30 ml-2 w-max max-w-[13rem] rounded-md bg-zinc-900 px-2 py-1 text-[11px] font-medium leading-snug text-white shadow-lg group-hover/tip:visible group-focus-within/tip:visible">
        {label}
        {detail}
      </span>
    </span>
  );
}

function DocketIcon() {
  return (
    <svg width="16" height="16" viewBox="0 0 18 18" fill="none" stroke="currentColor" strokeWidth="1.6" aria-hidden="true">
      <path d="M5 2.8h5.2L13.5 6v9.2H5z" />
      <path d="M10 2.8V6h3.4M7 9h4M7 11.5h4" />
    </svg>
  );
}

function FlagIcon() {
  return (
    <svg width="16" height="16" viewBox="0 0 18 18" fill="none" stroke="currentColor" strokeWidth="1.6" aria-hidden="true">
      <path d="M4.5 3.5v11" />
      <path d="M4.5 4h8l-1.4 2.4L12.5 9h-8" />
    </svg>
  );
}

function MogIcon() {
  return (
    <svg width="16" height="16" viewBox="0 0 18 18" fill="none" stroke="currentColor" strokeWidth="1.6" aria-hidden="true">
      <circle cx="9" cy="9" r="5.5" />
      <path d="M9 6.2v5.6M6.2 9h5.6" />
    </svg>
  );
}

function WeightIcon() {
  return (
    <svg width="16" height="16" viewBox="0 0 18 18" fill="none" stroke="currentColor" strokeWidth="1.6" aria-hidden="true">
      <path d="M4 13.5h10" />
      <path d="M9 13.5V7.2" />
      <path d="M5.2 7.2h7.6L11.4 9.6H6.6z" />
    </svg>
  );
}

function CameraIcon() {
  return (
    <svg width="16" height="16" viewBox="0 0 18 18" fill="none" stroke="currentColor" strokeWidth="1.6" aria-hidden="true">
      <path d="M3.2 6.2h2.2l1-1.6h5.2l1 1.6h2.2v7.2H3.2z" />
      <circle cx="9" cy="9.8" r="2.1" />
    </svg>
  );
}

function JobRow({ job }: { job: LiveDriverJob }) {
  const done = completedGateCount(job);
  const stage = truckStage(done);
  const manual = manualLabels(job);
  const finished = Boolean(job.step_5_click?.trim());
  const status = finished ? 'Finished' : jobMode(done) ?? (stage ? stage.label.replace('\n', ' ') : done === 0 ? 'Not started' : 'Open');
  const [openDetail, setOpenDetail] = useState(false);
  const [logOpen, setLogOpen] = useState(false);
  const [summaryOpen, setSummaryOpen] = useState(false);
  const [choiceByStep, setChoiceByStep] = useState<Map<number, string | null> | null>(null);
  const [elapsed, setElapsed] = useState('00:00');
  const [nowMs, setNowMs] = useState(() => Date.now());
  const running = job.diversion;
  const now = new Date(nowMs);
  const travelling = done === 1 || done === 3;
  const remaining = done === 1 ? job.place.vineyardMeters : done === 3 ? job.place.wineryMeters : null;
  const total = done === 1 ? job.place.outMeters : done === 3 ? job.place.backMeters : null;
  const share = travelling ? journeyShare(total, remaining) : null;
  const legStart = done === 1 ? job.step_1_click : done === 2 ? job.step_2_click : done === 3 ? job.step_3_click : done === 4 ? job.step_4_click : null;
  const travelledMin = minuteLabel(locationAgeSeconds(legStart, now));
  const etaMins = travelling ? etaMinutesLeft(legStart, share, now) : null;
  const liveEta = travelling ? progressEta(legStart, share, now) : null;
  const fallbackEta = !liveEta && done === 3 ? wineryArrivalEta(job) : null;
  const travelled =
    total != null && remaining != null ? Math.min(total, Math.max(0, total - remaining)) : null;
  const place = done === 0 ? job.vineyard_name : done === 1 || done === 2 ? job.vineyard_name : job.winery_name;
  const leg = finished
    ? 'Step 5'
    : done === 1
      ? 'Step 1 → 2'
      : done === 2
        ? 'Step 2'
        : done === 3
          ? 'Step 3 → 4'
          : done === 4
            ? 'Step 4'
            : done === 0
              ? 'Waiting'
              : 'Step';
  const jobMinutes = finished ? minutesBetween(job.step_1_click, job.step_5_click) : null;
  const mapHref = job.place.lat != null && job.place.lng != null ? `https://www.google.com/maps?q=${job.place.lat},${job.place.lng}` : null;
  const imei = job.imei?.trim() ?? '';
  const truckId = job.truck_id?.trim() ?? '';
  const currentHref = imei
    ? `/api/current-locations/map?imei=${encodeURIComponent(imei)}`
    : truckId
      ? `/api/current-locations/map?truck=${encodeURIComponent(truckId)}`
      : null;
  const gpsMapHref = currentHref ?? mapHref;
  const gpsTip: GpsTruckTip = {
    truck: job.truck_id,
    lat: job.place.lat,
    lng: job.place.lng,
    gpstimeNz: job.place.gpstimeNz,
    fetchedAt: job.place.fetchedAt,
    vineyardMeters: job.place.vineyardMeters,
    wineryMeters: job.place.wineryMeters,
    mapHref: gpsMapHref,
    diversion: running
      ? `${running.typeName}${running.note?.trim() ? ` · ${running.note.trim()}` : ''} · started ${running.startedAt}`
      : null,
  };
  const currentTitle = imei
    ? `Latest GPS fix for IMEI ${imei}. Opens in Google Maps, including before the job starts.`
    : truckId
      ? `This job has no IMEI. Opens the latest GPS fix for truck ${truckId} in Google Maps.`
      : 'This job has no IMEI';
  const alertText = checkpointText(
    job.place.checkpointStep,
    job.place.checkpointAlert,
    job.place.checkpointCrossedAt,
    job.place.checkpointRemind,
  );
  const checkpoint: CheckpointMark =
    job.place.checkpointStep == null
      ? null
      : { step: job.place.checkpointStep, alert: job.place.checkpointAlert };

  useEffect(() => {
    if (!running) return;
    const tick = () => setElapsed(formatClock(locationAgeSeconds(running.startedAt) ?? 0));
    tick();
    const id = setInterval(tick, 1000);
    return () => clearInterval(id);
  }, [running]);

  useEffect(() => {
    const id = setInterval(() => setNowMs(Date.now()), 30_000);
    return () => clearInterval(id);
  }, []);

  useEffect(() => {
    if (!summaryOpen) return;
    let cancelled = false;
    fetch(`/api/driver-jobs/${job.id}/log`, { cache: 'no-store' })
      .then(async (response) => {
        const data = (await response.json()) as { events?: GateChoiceEvent[]; error?: string };
        if (!response.ok) throw new Error(data.error ?? response.statusText);
        return Array.isArray(data.events) ? data.events : [];
      })
      .then((events) => {
        if (cancelled) return;
        const next = new Map<number, string | null>();
        for (const gate of [1, 2, 3, 4, 5]) {
          const stored =
            gate === 1
              ? job.step_1_click
              : gate === 2
                ? job.step_2_click
                : gate === 3
                  ? job.step_3_click
                  : gate === 4
                    ? job.step_4_click
                    : job.step_5_click;
          next.set(gate, gateChoiceDetail(events, gate, stored?.trim() || null));
        }
        setChoiceByStep(next);
      })
      .catch(() => {
        if (!cancelled) setChoiceByStep(new Map());
      });
    return () => {
      cancelled = true;
    };
  }, [summaryOpen, job.id, job.step_1_click, job.step_2_click, job.step_3_click, job.step_4_click, job.step_5_click]);

  const summary = gateJobSummaries(job, choiceByStep, job.place.ghost);

  return (
    <article className="relative overflow-hidden rounded-lg border border-zinc-200 bg-white dark:border-zinc-700 dark:bg-zinc-900">
      <div className="flex flex-wrap items-start justify-between gap-x-4 gap-y-1 border-b border-[#b7c0cb] bg-[#c5ced8] px-3 py-2.5 dark:border-zinc-700 dark:bg-zinc-950">
        <div className="min-w-0">
          <p className="text-lg font-bold leading-tight text-zinc-950 dark:text-zinc-50">
            <span className="font-mono">{textOf(job.job_id)}</span>
            {' · '}
            {textOf(job.vineyard_name)} → {textOf(job.winery_name)}
          </p>
          <p className="mt-1 text-sm font-semibold text-zinc-800 dark:text-zinc-200">{deviceDriverLine(job)}</p>
          <p className="mt-0.5 text-sm text-zinc-700 dark:text-zinc-300">{clientTemplateLine(job)}</p>
        </div>
        <div className="text-right text-xs">
          <p className="flex items-center justify-end gap-3">
            <a
              href={`/driver/job/${job.id}?mode=watch`}
              target="_blank"
              rel="noopener noreferrer"
              className="font-semibold text-[#175cd3] hover:underline"
              title="Open a read-only view of this driver's buttons and fence alerts"
            >
              Watch
            </a>
            <a
              href={`/driver/job/${job.id}?mode=control`}
              target="_blank"
              rel="noopener noreferrer"
              className="font-semibold text-[#b54708] hover:underline"
              title="Open this job and act for the driver. Your name is stored in the job log."
            >
              Control
            </a>
            <button type="button" onClick={() => setLogOpen(true)} className="font-semibold text-[#175cd3] hover:underline">
              Job log
            </button>
            {mapHref ? (
              <a href={mapHref} target="_blank" rel="noopener noreferrer" className="font-semibold text-[#175cd3] hover:underline">
                Map
              </a>
            ) : (
              <span className="text-zinc-400">Map</span>
            )}
            {currentHref ? (
              <a
                href={currentHref}
                target="_blank"
                rel="noopener noreferrer"
                className="font-semibold text-[#175cd3] hover:underline"
                title={currentTitle}
              >
                Current location
              </a>
            ) : (
              <span className="text-zinc-400" title={currentTitle}>
                Current location
              </span>
            )}
          </p>
          {liveEta && (
            <p className="mt-1 font-semibold text-[#1f9d55]" title="Rough estimate from the share of the journey already covered">
              {done === 1 ? 'Vineyard' : 'Winery'} ETA {liveEta}
            </p>
          )}
          {fallbackEta && <p className="mt-1 font-semibold text-[#1f9d55]">Winery ETA {fallbackEta}</p>}
          <p className={manual.length ? 'font-semibold text-[#b54708]' : 'text-zinc-500 dark:text-zinc-400'}>
            {manual.length ? `Manual override: ${manual.join(', ')}` : 'No manual override'}
          </p>
          <p className="tabular-nums text-zinc-700 dark:text-zinc-200">
            {job.place.gpstimeNz ? `Last GPS point ${job.place.gpstimeNz}` : 'No GPS fix'}
          </p>
          {running && (
            <button
              type="button"
              onClick={() => setOpenDetail((value) => !value)}
              className="mt-1 rounded-full bg-[#b54708] px-2.5 py-1 text-left text-[11px] font-semibold text-white"
            >
              Diversion · {running.typeName} · {elapsed}
            </button>
          )}
        </div>
      </div>
      {running && openDetail && (
        <div className="border-t border-zinc-200 px-3 py-2 text-xs text-zinc-700 dark:border-zinc-700 dark:text-zinc-200">
          <p>Running for {elapsed}. Expected {expectedLabel(running.expectedDuration)}.</p>
          <p className="mt-1 tabular-nums">Started {running.startedAt}</p>
          {running.note ? <p className="mt-1">{running.note}</p> : <p className="mt-1 text-zinc-500">No note.</p>}
        </div>
      )}
      <div className="flex items-stretch bg-[#f3f5f7]">
        <div className="flex w-[14.5rem] shrink-0 flex-col justify-center gap-1 border-r border-[#e4e7ec] px-3 py-3">
          <p className="text-left text-xs font-semibold text-[#175cd3]">{status}</p>
          <JourneyIcons job={job} />
          <p className="text-xs font-semibold text-zinc-800">{leg}</p>
          <p className="truncate text-[11px] text-zinc-600" title={place ?? ''}>{textOf(place)}</p>
          {travelling ? (
            <>
              <p className="text-[11px] tabular-nums text-zinc-800">
                {travelled != null && total != null
                  ? `${travelled.toLocaleString('en-NZ')} of ${total.toLocaleString('en-NZ')} m`
                  : 'Metres not available'}
              </p>
              <p className="text-[11px] text-zinc-600">{travelledMin ? `Travelling ${travelledMin}` : 'Travelling —'}</p>
              <p className="text-[11px] font-semibold text-[#1f9d55]" title="Rough estimate from the share of the journey already covered">
                {etaMins != null ? `${etaMins === 1 ? '1 min' : `${etaMins} min`} to ETA` : 'ETA —'}
              </p>
            </>
          ) : finished ? (
            <>
              <p className="text-[11px] tabular-nums text-zinc-800">Ended {gateClock(job.step_5_click)}</p>
              <p className="text-[11px] text-zinc-600">
                {jobMinutes != null ? `${jobMinutes === 1 ? '1 min' : `${jobMinutes} min`} from start to end` : 'Start to end —'}
              </p>
            </>
          ) : (
            <p className="text-[11px] text-zinc-600">
              {done === 0 ? 'Not started' : done === 2 ? 'Loading' : done === 4 ? 'Unloading' : 'On this step'}{' '}
              {done === 0 ? '' : (travelledMin ?? '—')}
            </p>
          )}
          <p className="text-[11px] tabular-nums text-zinc-700">
            {job.place.gpstimeNz ? `Last GPS ${job.place.gpstimeNz}` : 'No GPS fix'}
          </p>
          {alertText ? (
            <p className={`text-[11px] font-semibold ${job.place.checkpointAlert === 'red' ? 'text-[#b42318]' : 'text-[#b54708]'}`}>
              {alertText}
            </p>
          ) : null}
          <button
            type="button"
            onClick={() => setSummaryOpen((open) => !open)}
            aria-expanded={summaryOpen}
            className="mt-1 w-fit rounded border border-[#175cd3] bg-white px-2 py-1 text-left text-[11px] font-semibold text-[#175cd3] hover:bg-[#eff4ff]"
          >
            {summaryOpen ? 'Hide job summary' : 'Show Job Summary'}
          </button>
        </div>
        <div className="min-w-0 flex-1">
      <GateTrack
        live
        checkpoint={checkpoint}
        job={job}
        travelMeters={travelMeters(job, job.place)}
        placeNames={{ vineyard: job.vineyard_name, winery: job.winery_name }}
        journey={{
          outMeters: done >= 1 ? job.place.outMeters : null,
          backMeters: job.place.backMeters,
          active: done === 1 ? 'out' : done === 3 ? 'back' : null,
          remaining,
          eta: liveEta,
        }}
        ghost={job.place.ghost}
        gpsTip={gpsTip}
      />
        </div>
      </div>
      {summaryOpen && (
        <div className="border-t border-[#e4e7ec] bg-white px-3 py-3 dark:border-zinc-700 dark:bg-zinc-900">
          <p className="mb-2 text-xs font-semibold text-zinc-800 dark:text-zinc-100">Job summary</p>
          <div className="overflow-x-auto">
            <table className="w-full min-w-[52rem] text-left text-xs">
              <thead>
                <tr className="border-b border-zinc-200 text-[11px] font-medium text-zinc-500">
                  <th className="px-2 py-1.5">Gate</th>
                  <th className="px-2 py-1.5">GPS event</th>
                  <th className="px-2 py-1.5">GPS time</th>
                  <th className="px-2 py-1.5">Driver event</th>
                  <th className="px-2 py-1.5">Driver time</th>
                  <th className="px-2 py-1.5">Final</th>
                  <th className="px-2 py-1.5">Using</th>
                </tr>
              </thead>
              <tbody>
                {summary.map((row) => (
                  <tr key={row.step} className="border-b border-zinc-100 align-top">
                    <td className="whitespace-nowrap px-2 py-2 font-medium text-zinc-800 dark:text-zinc-100">
                      {row.step}. {row.title}
                    </td>
                    <td className="px-2 py-2 text-blue-800">
                      {row.gps.map((item) => (
                        <span key={`${item.event}-${item.time}`} className="block">
                          {item.event}
                        </span>
                      ))}
                    </td>
                    <td className="px-2 py-2 tabular-nums text-blue-800">
                      {row.gps.map((item) => (
                        <span key={`${item.event}-${item.time}`} className="block">
                          {item.time}
                        </span>
                      ))}
                    </td>
                    <td className="px-2 py-2 text-zinc-800 dark:text-zinc-100">{row.driver?.event ?? ''}</td>
                    <td className="px-2 py-2 tabular-nums text-zinc-800 dark:text-zinc-100">{row.driver?.time ?? ''}</td>
                    <td className="px-2 py-2 tabular-nums font-semibold text-green-900 dark:text-green-400">{row.finalTime ?? ''}</td>
                    <td className="px-2 py-2">
                      {row.using === 'gps' ? <span className="font-semibold text-[#1f9d55]">✓ GPS</span> : null}
                      {row.using === 'tap' ? <span className="text-zinc-500">Tap</span> : null}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <p className="mt-2 text-[11px] text-zinc-500">
            Final is the time sent to analytics. ✓ GPS means that time is a fence clock. Tap means the driver’s own tap was kept.
          </p>
        </div>
      )}
      {logOpen && (
        <div className="fixed inset-0 z-[80] flex items-center justify-center bg-black/45 p-4" role="dialog" aria-modal="true">
          <div className="flex max-h-[80vh] w-full max-w-lg flex-col overflow-hidden rounded-2xl bg-white shadow-xl">
            <div className="flex items-center justify-between border-b border-zinc-200 px-4 py-3">
              <p className="text-sm font-semibold text-zinc-900">Job log · {textOf(job.job_id)}</p>
              <button type="button" onClick={() => setLogOpen(false)} className="text-sm font-semibold text-[#175cd3]">
                Close
              </button>
            </div>
            <div className="min-h-0 flex-1 overflow-auto bg-[#f4f7f8]">
              <DriverJobLog jobId={job.id} />
            </div>
          </div>
        </div>
      )}
    </article>
  );
}

export default function RealTimeJobs() {
  const [rows, setRows] = useState<LiveDriverJob[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [pollMs, setPollMs] = useState(POLL_MS);
  const [filterDriver, setFilterDriver] = useState('');
  const [filterWinery, setFilterWinery] = useState('');
  const [filterVineyard, setFilterVineyard] = useState('');
  const [filterStatus, setFilterStatus] = useState('');
  const [onlyLive, setOnlyLive] = useState(false);
  const [showLogic, setShowLogic] = useState(false);
  const [nowMs, setNowMs] = useState(() => Date.now());
  const [nextRefreshAt, setNextRefreshAt] = useState<number | null>(null);
  const [refreshing, setRefreshing] = useState(false);
  const [refreshNonce, setRefreshNonce] = useState(0);

  useEffect(() => {
    const id = setInterval(() => setNowMs(Date.now()), 1000);
    return () => clearInterval(id);
  }, []);

  useEffect(() => {
    let cancelled = false;
    let timer: ReturnType<typeof setTimeout> | null = null;

    async function load() {
      setRefreshing(true);
      try {
        const res = await fetch('/api/driver-jobs/live', { cache: 'no-store' });
        const data = (await res.json()) as DriverReadSchedule & { rows?: LiveDriverJob[]; error?: string };
        const arrived = Date.now();
        if (!res.ok) throw new Error(data?.error ?? res.statusText);
        if (cancelled) return;
        setRows(Array.isArray(data?.rows) ? data.rows : []);
        setError(null);
        if (typeof data.intervalSeconds === 'number' && data.intervalSeconds >= 5) setPollMs(data.intervalSeconds * 1000);
        const wait = driverReadWaitMs(data, arrived);
        if (data.nextReadAtMs != null && typeof data.serverNowMs === 'number') {
          const serverNow = data.serverNowMs + (Date.now() - arrived);
          setNextRefreshAt(Date.now() + (data.nextReadAtMs - serverNow));
        } else {
          setNextRefreshAt(Date.now() + wait);
        }
        timer = setTimeout(() => void load(), wait);
      } catch (err) {
        if (!cancelled) setError(err instanceof Error ? err.message : String(err));
        if (!cancelled) timer = setTimeout(() => void load(), 10_000);
      } finally {
        if (!cancelled) {
          setRefreshing(false);
          setLoading(false);
        }
      }
    }

    void load();
    return () => {
      cancelled = true;
      if (timer) clearTimeout(timer);
    };
  }, [refreshNonce]);

  const pollSeconds = Math.max(1, Math.round(pollMs / 1000));
  const secondsLeft =
    nextRefreshAt == null ? null : Math.min(pollSeconds, Math.max(0, Math.ceil((nextRefreshAt - nowMs) / 1000)));
  const refreshLabel =
    loading && nextRefreshAt == null ? 'Loading…' : secondsLeft == null ? '…' : secondsLeft <= 0 ? 'Refreshing…' : `Next refresh in ${secondsLeft}s`;

  const drivers = useMemo(() => distinct(rows, 'driver'), [rows]);
  const wineries = useMemo(() => distinct(rows, 'winery_name'), [rows]);
  const vineyards = useMemo(() => distinct(rows, 'vineyard_name'), [rows]);

  const visible = useMemo(() => {
    return rows
      .filter((row) => {
        if (filterDriver && row.driver?.trim() !== filterDriver) return false;
        if (filterWinery && row.winery_name?.trim() !== filterWinery) return false;
        if (filterVineyard && row.vineyard_name?.trim() !== filterVineyard) return false;
        if (filterStatus && jobMode(completedGateCount(row)) !== filterStatus) return false;
        if (onlyLive && !isLiveJob(row)) return false;
        return true;
      })
      .sort(compareJobs);
  }, [rows, filterDriver, filterWinery, filterVineyard, filterStatus, onlyLive]);

  return (
    <div>
      <button
        type="button"
        onClick={() => setShowLogic((open) => !open)}
        aria-expanded={showLogic}
        className="mb-3 text-sm font-medium text-blue-700 hover:underline dark:text-blue-300"
      >
        {showLogic ? 'Hide logic' : 'Read logic'}
      </button>
      {showLogic && (
      <p className="mb-3 text-sm text-zinc-600 dark:text-zinc-400">
        Every job stays on this list, including ones that have finished step 5, so the log is still here for a debrief.
        Turn on Only live jobs to hide finished jobs and jobs that have not started. The long gaps are the roads to and from the vineyard.
        Steps 2 and 3 sit inside the vineyard wheel, with a clock for how long the truck has been there.
        Steps 4 and 5 sit inside the winery wheel.
        On the road to the vineyard, the truck steps along in 20% increments of the gap from its location at job start to the vineyard fence. On the road back, it uses the gap between the vineyard fence and the winery fence. Soft and hard marks match the alert on the driver button.
        The grey GPS truck follows the fences on its own. Click the vineyard zone or the winery zone for the last GPS point, the soft and hard crossings, and a map link. Click either truck for that same GPS picture. The link in the box opens the fix in a new tab. The vineyard and the winery each have a soft container and a hard container on that line. The truck drives into the soft container when it is near the fence, then fully into the hard container when it is inside. A soft crossing and a hard crossing are stamped in that container. After the truck leaves the vineyard, including a soft visit, it sits on the road between the vineyard and the winery. End job is prompted after a soft or hard leave, and also when a manual arrival then drives further away from the winery.
        A recorded tap is Hard inside the fence, Soft inside the soft band, and Manual only when the truck is outside the soft fence as well.
        The clock in the circle is the button tap. The clock under Soft or Hard is the GPS time for that fence. Winding a vineyard exit or a winery exit back to the hard fence stores that exit as hard. End job keeps the tap time, and the hard-fence leave shows beside it once the truck is outside the winery, including when that leave is after the tap. Click a gate circle for the fence GPS times and the gap to the button tap. Click the same circle, zone, or truck again to close the box, or click elsewhere.
        Show Job Summary, under the live place, lists each gate’s GPS event and time, the driver’s tap, and the final time sent to analytics. ✓ GPS means the final time is a fence clock.
        Step 1 shows the day and date the job started. Each row shows the last GPS point received for that truck. Once the job has finished, that time stops at the end of the job, so a later ping on the same truck does not move it. Current location opens the latest stored fix for that IMEI in a new Google Maps tab, including when the job has not started. The ring at the top right counts down to the next refresh, 3 seconds after each TrackSolid location fetch. Refresh now loads the list immediately.
        Filter by mode together with a vineyard or winery to see what is about to arrive. Live trucks are listed first, then finished jobs with the latest ending time first.
      </p>
      )}

      <div className="mb-4 rounded-lg border border-zinc-200 bg-white p-3 dark:border-zinc-700 dark:bg-zinc-900">
        <h2 className="mb-2 text-xs font-semibold uppercase tracking-wide text-zinc-500 dark:text-zinc-400">Filters</h2>
        <div className="flex flex-wrap items-end gap-3">
          <div>
            <label className="mb-0.5 block text-[11px] font-medium text-zinc-500 dark:text-zinc-400">Driver</label>
            <select value={filterDriver} onChange={(e) => setFilterDriver(e.target.value)} className={selectCls}>
              <option value="">All</option>
              {drivers.map((name) => (
                <option key={name} value={name}>
                  {name}
                </option>
              ))}
            </select>
          </div>
          <div>
            <label className="mb-0.5 block text-[11px] font-medium text-zinc-500 dark:text-zinc-400">Winery</label>
            <select value={filterWinery} onChange={(e) => setFilterWinery(e.target.value)} className={selectCls}>
              <option value="">All</option>
              {wineries.map((name) => (
                <option key={name} value={name}>
                  {name}
                </option>
              ))}
            </select>
          </div>
          <div>
            <label className="mb-0.5 block text-[11px] font-medium text-zinc-500 dark:text-zinc-400">Mode</label>
            <select value={filterStatus} onChange={(e) => setFilterStatus(e.target.value)} className={selectCls}>
              <option value="">All</option>
              {MODES.map((mode) => (
                <option key={mode.id} value={mode.title}>
                  {mode.title}
                </option>
              ))}
            </select>
          </div>
          <div>
            <label className="mb-0.5 block text-[11px] font-medium text-zinc-500 dark:text-zinc-400">Vineyard</label>
            <select value={filterVineyard} onChange={(e) => setFilterVineyard(e.target.value)} className={selectCls}>
              <option value="">All</option>
              {vineyards.map((name) => (
                <option key={name} value={name}>
                  {name}
                </option>
              ))}
            </select>
          </div>
          <label className="flex items-center gap-2 pb-1 text-xs font-medium text-zinc-700 dark:text-zinc-200">
            <input
              type="checkbox"
              checked={onlyLive}
              onChange={(e) => setOnlyLive(e.target.checked)}
              className="h-4 w-4 rounded border-zinc-300"
            />
            Only live jobs
          </label>
        </div>
      </div>

      <div className="sticky top-0 z-10 mb-3 flex items-center justify-between rounded-lg border border-zinc-200 bg-white px-3 py-2 text-sm dark:border-zinc-700 dark:bg-zinc-900">
        <span className="text-zinc-600 dark:text-zinc-300">
          {loading
            ? 'Loading jobs…'
            : `${visible.length} ${onlyLive ? 'live ' : ''}job${visible.length === 1 ? '' : 's'}`}
        </span>
        <RefreshClock
          secondsLeft={secondsLeft}
          pollSeconds={pollSeconds}
          refreshing={refreshing}
          onRefresh={() => setRefreshNonce((nonce) => nonce + 1)}
        />
      </div>

      {error && (
        <div className="mb-4 rounded bg-red-100 p-3 text-red-800 dark:bg-red-900/30 dark:text-red-200">{error}</div>
      )}

      {loading ? (
        <p className="text-zinc-600 dark:text-zinc-400">Loading jobs…</p>
      ) : visible.length === 0 ? (
        <p className="text-sm text-zinc-500 dark:text-zinc-400">
          {onlyLive
            ? 'No live jobs. A live job has started and has not finished step 5. Turn off Only live jobs to see finished jobs.'
            : 'No jobs.'}
        </p>
      ) : (
        <div className="flex flex-col gap-3">
          {visible.map((job) => (
            <JobRow key={job.id} job={job} />
          ))}
        </div>
      )}

      <p className="mt-3 text-xs text-zinc-500 dark:text-zinc-400">
        {loading ? '…' : `${visible.length} ${onlyLive ? 'live ' : ''}job${visible.length === 1 ? '' : 's'}`}
        {` · ${refreshLabel}`}
      </p>
    </div>
  );
}
