'use client';

import { type CSSProperties, type ReactNode } from 'react';
import { GatePointCard, GpsInfoCard, useClickCard, type GpsTruckTip } from '@/components/driver/FleetHover';
import { useLocationAge } from '@/components/driver/useLocationAge';
import type { GpsGhost, GpsPlaceBand } from '@/lib/gate-proximity';
import { DRIVER_GATES, completedGateCount, endJobLeaveClock, gateActivity, gateClock, gateFenceHover, gateShownGps, gateStartDate, minutesBetween, secondsBetween, truckStage, wineryArrivalEta, type DriverJob, type GateFenceKind, type TruckLoad } from '@/lib/driver-jobs';

export type { GpsTruckTip };

function TruckIcon({ load, scale = 1 }: { load: TruckLoad; scale?: number }) {
  return (
    <svg width={44 * scale} height={26 * scale} viewBox="0 0 48 28" aria-hidden="true" className="text-[#1f9d55]">
      <rect x="1.5" y="3.5" width="27" height="14" rx="1.4" fill="#f7f8fa" stroke="currentColor" strokeWidth="1.6" />
      {load === 'half' && <rect x="3.2" y="10.6" width="23.6" height="5.5" fill="currentColor" />}
      {load === 'full' && <rect x="3.2" y="5.2" width="23.6" height="10.9" fill="currentColor" />}
      <path d="M28.6 8.8h5.4l6.2 4.4v4.3H28.6V8.8z" fill="currentColor" />
      <circle cx="12" cy="21.6" r="2.7" fill="currentColor" />
      <circle cx="36.5" cy="21.6" r="2.7" fill="currentColor" />
    </svg>
  );
}

/** Minutes for a finished leg, sitting on the route where the truck was. */
function PhaseMinutes({ minutes, left }: { minutes: number; left: string }) {
  return (
    <div
      className="absolute top-[1.15rem] z-[1] -translate-x-1/2 -translate-y-1/2 text-center"
      style={{ left }}
      aria-label={`${minutes} minutes`}
    >
      <span className="block rounded bg-[#f3f5f7] px-0.5 text-[12px] font-bold leading-none tabular-nums text-[#1f9d55]">
        {minutes}
      </span>
      <span className="mt-1.5 block text-[8px] font-bold uppercase leading-none tracking-wide text-[#1f9d55]">min</span>
    </div>
  );
}

/** Metres to the next fence, shown under the truck on the way to the vineyard or the winery. */
export type TruckMeters = { meters: number | null; inside: boolean };

/**
 * The two road lengths.
 * Out is the GPS fix at job start to the vineyard fence.
 * Back is the vineyard fence to the winery fence.
 */
export type JourneyMeters = {
  outMeters: number | null;
  backMeters: number | null;
  /** Which connector the truck is on, when it is travelling. */
  active: 'out' | 'back' | null;
  remaining: number | null;
  /** Rough clock, from the share of the journey already covered. */
  eta: string | null;
};

const OUT_TITLE =
  'Metres from the truck location at job start to the vineyard fence. The percentage compares metres still to go with that trip.';
const BACK_TITLE =
  'Metres between the vineyard fence and the winery fence. The percentage compares metres still to go with that trip.';

function journeyPercent(total: number, remaining: number | null): number | null {
  if (remaining == null || total <= 0) return null;
  return Math.min(100, Math.max(0, Math.round((1 - remaining / total) * 100)));
}

function JourneyOnBar({
  meters,
  percent,
  remaining,
  eta,
  left,
  title,
}: {
  meters: number;
  percent: number | null;
  remaining: number | null;
  eta: string | null;
  left: string;
  title: string;
}) {
  return (
    <div
      className="absolute top-[2.05rem] z-[1] -translate-x-1/2 text-center"
      style={{ left }}
      title={title}
    >
      <span className="block whitespace-nowrap rounded bg-[#f3f5f7] px-0.5 text-[11px] font-bold leading-none tabular-nums text-[#344054]">
        {meters.toLocaleString('en-NZ')} m
      </span>
      {percent != null ? (
        <span className="mt-0.5 block whitespace-nowrap text-[9px] font-bold leading-none text-[#175cd3]">
          {percent}%{remaining != null ? ` · ${remaining.toLocaleString('en-NZ')} m left` : ''}
        </span>
      ) : null}
      {eta ? <span className="mt-0.5 block whitespace-nowrap text-[9px] font-semibold leading-none text-[#1f9d55]">ETA {eta}</span> : null}
    </div>
  );
}

const FENCE_WORD: Record<GateFenceKind, string> = { hard: 'Hard', soft: 'Soft', manual: 'Manual' };

function fenceCircleClass(kind: GateFenceKind): string {
  if (kind === 'soft') return 'bg-[#e0a100] text-[11px] font-semibold text-[#1c2430] shadow-sm';
  if (kind === 'manual') return 'bg-[#b54708] text-[11px] font-semibold text-white shadow-sm';
  return 'bg-[#1f9d55] text-[11px] font-semibold text-white shadow-sm';
}

function FenceWord({ kind, gps }: { kind: GateFenceKind; gps: string | null }) {
  const tone = kind === 'hard' ? 'text-[#1f9d55]' : 'text-[#b54708]';
  const clock = gps ? gateClock(gps) : null;
  return (
    <span className="mt-1 text-center">
      <span className={`block text-[8px] font-bold uppercase leading-none ${tone}`}>{FENCE_WORD[kind]}</span>
      {clock && clock !== '--:--' ? (
        <span className={`mt-0.5 block text-[9px] font-semibold tabular-nums leading-none ${tone}`}>{clock}</span>
      ) : null}
    </span>
  );
}

/** Portrait gate strip: done gates show the tap time, the truck sits on the way to the next gate. */
function PhoneGateTrack({
  job,
  travelMeters,
  placeNames,
  journey,
}: {
  job: DriverJob;
  travelMeters?: TruckMeters | null;
  /** Staff listing only. Vineyard under gate 2, winery under gate 4. */
  placeNames?: { vineyard?: string | null; winery?: string | null } | null;
  /** Staff listing only. Outbound metres from the start fix, and the return between the fences. */
  journey?: JourneyMeters | null;
}) {
  const done = completedGateCount(job);
  const stage = truckStage(done);
  const eta = done === 3 ? wineryArrivalEta(job) : null;
  const metersLabel = !travelMeters
    ? null
    : travelMeters.inside
      ? 'At fence'
      : travelMeters.meters != null
        ? `${travelMeters.meters.toLocaleString('en-NZ')} m`
        : null;
  const outMeters = journey?.outMeters ?? null;
  const backMeters = journey?.backMeters ?? null;
  const showJourney = outMeters != null || backMeters != null;
  const finishedLegs = DRIVER_GATES.slice(0, -1).flatMap((gate, index) => {
    if (done <= index + 1) return [];
    const minutes = minutesBetween(job[gate.key], job[DRIVER_GATES[index + 1].key]);
    if (minutes == null) return [];
    return [{ step: gate.step, minutes, left: `${(index + 1) * 20}%` }];
  });

  return (
    <div className="bg-[#f3f5f7] px-1 pb-1 pt-2">
      <div className="grid grid-cols-5">
        {DRIVER_GATES.map((gate) => (
          <div key={gate.step} className="px-0.5 text-center">
            <div className="text-[9px] font-semibold uppercase tracking-wide text-[#9aa3ad]">Gate {gate.step}</div>
            <div className="mt-0.5 min-h-[2.35em] text-[10px] leading-tight text-[#6d7580]">{gate.title}</div>
            {placeNames && (gate.step === 2 || gate.step === 4) ? (
              <div className="mt-0.5 line-clamp-2 text-[11px] font-semibold leading-tight text-[#1c2430]" title={gate.step === 2 ? placeNames.vineyard ?? '' : placeNames.winery ?? ''}>
                {(gate.step === 2 ? placeNames.vineyard : placeNames.winery)?.trim() || '—'}
              </div>
            ) : null}
          </div>
        ))}
      </div>
      <div className={`relative mt-1 ${showJourney ? 'min-h-[5.4rem]' : 'min-h-[4.6rem]'}`}>
        <div className="absolute left-[10%] right-[10%] top-[1.05rem] h-[2px] bg-[#d5dbe3]" />
        <div className="relative grid grid-cols-5">
          {DRIVER_GATES.map((gate, index) => {
            const stamp = job[gate.key];
            const complete = index < done;
            const activity = complete ? gateActivity(job, gate.step) : null;
            const gps = activity ? gateShownGps(job, gate.step) : null;
            const hover = activity ? gateFenceHover(job, gate.step) : null;
            const leave = gate.step === 5 ? endJobLeaveClock(job) : null;
            const estimate = !complete && gate.step === 4 && eta ? (eta.match(/(\d{2}:\d{2})$/)?.[1] ?? eta) : null;
            return (
              <div key={gate.step} className="flex flex-col items-center" title={hover ?? undefined}>
                <div
                  className={
                    activity
                      ? `flex h-9 w-9 items-center justify-center rounded-full ${fenceCircleClass(activity)}`
                      : complete
                        ? 'flex h-9 w-9 items-center justify-center rounded-full bg-[#1f9d55] text-[11px] font-semibold text-white shadow-sm'
                        : estimate
                          ? 'flex h-9 w-9 items-center justify-center rounded-full border-2 border-dashed border-[#1f9d55] bg-[#f7f8fa] text-[10px] font-semibold text-[#1f9d55]'
                          : 'flex h-9 w-9 items-center justify-center rounded-full border-2 border-dashed border-[#c5ccd6] bg-[#f7f8fa] text-[11px] font-medium text-[#b0b7c3]'
                  }
                >
                  {complete ? gateClock(stamp) : estimate ?? '--:--'}
                </div>
                {activity ? <FenceWord kind={activity} gps={gps} /> : null}
                {leave && !gps ? (
                  <span className="mt-0.5 block text-[8px] font-bold leading-none text-[#3f6212]">Left {gateClock(leave)}</span>
                ) : null}
              </div>
            );
          })}
        </div>
        {finishedLegs.map((leg) => (
          <PhaseMinutes key={leg.step} minutes={leg.minutes} left={leg.left} />
        ))}
        {outMeters != null && (
          <JourneyOnBar
            meters={outMeters}
            percent={journey?.active === 'out' ? journeyPercent(outMeters, journey.remaining) : null}
            remaining={journey?.active === 'out' ? journey.remaining : null}
            eta={journey?.active === 'out' ? journey.eta : null}
            left="20%"
            title={OUT_TITLE}
          />
        )}
        {backMeters != null && (
          <JourneyOnBar
            meters={backMeters}
            percent={journey?.active === 'back' ? journeyPercent(backMeters, journey.remaining) : null}
            remaining={journey?.active === 'back' ? journey.remaining : null}
            eta={journey?.active === 'back' ? journey.eta : null}
            left="60%"
            title={BACK_TITLE}
          />
        )}
        {stage && (
          <div
            className="absolute top-0 z-[2] flex w-[4.6rem] -translate-x-1/2 flex-col items-center"
            style={{ left: `${done * 20}%` }}
          >
            <div className="mt-2.5">
              <TruckIcon load={stage.load} scale={0.5} />
            </div>
            {journey?.active ? null : (
              <span className="mt-0.5 whitespace-pre-line text-center text-[9px] font-bold leading-tight text-[#1f9d55]">
                {stage.label}
              </span>
            )}
            {metersLabel && !journey ? (
              <span className="mt-0.5 text-center text-[10px] font-bold tabular-nums leading-none text-[#1c2430]">{metersLabel}</span>
            ) : null}
          </div>
        )}
      </div>
    </div>
  );
}

/** Same yellow/red marker the driver button shows. Step 5 is the prompt to end the job. */
export type CheckpointMark = {
  step: 2 | 3 | 4 | 5;
  alert: 'yellow' | 'red' | null;
} | null;

const LIVE_COLS = '3.25rem minmax(0,1fr) auto minmax(0,1fr) auto';
const POD_COLS = 'minmax(0,3.25rem) 5.2rem minmax(0,3.25rem)';
/** Border plus padding that insets the place circles, so the road meets their rims. */
const POD_INSET = 6;
const CIRCLE_CENTER = POD_INSET + 18;
/** Gate 1 is 3.25rem wide and its circle is 2.25rem, so 8px reaches the rim and stops short of the time. */
const RIM_REACH = 8;

function snappedShare(percent: number | null): number {
  if (percent == null) return 0;
  return Math.min(100, Math.max(0, Math.round(percent / 20) * 20));
}

function formatDuration(seconds: number): string {
  const s = Math.max(0, seconds);
  const h = Math.floor(s / 3600);
  const m = Math.floor((s % 3600) / 60);
  const sec = s % 60;
  const pad = (n: number) => String(n).padStart(2, '0');
  if (h > 0) return `${h}:${pad(m)}:${pad(sec)}`;
  return `${pad(m)}:${pad(sec)}`;
}

function LiveHeading({ step }: { step: number }) {
  const gate = DRIVER_GATES[step - 1];
  return (
    <div className="min-w-0 overflow-hidden px-0.5 text-center">
      <div className="text-[9px] font-semibold uppercase tracking-wide text-[#9aa3ad]">Gate {gate.step}</div>
      <div className="mt-0.5 min-h-[2.35em] text-[10px] leading-tight text-[#6d7580]">{gate.title}</div>
    </div>
  );
}

function LiveGateDot({
  job,
  step,
  alert,
  eta,
}: {
  job: DriverJob;
  step: number;
  alert: 'yellow' | 'red' | null;
  eta: string | null;
}) {
  const gate = DRIVER_GATES[step - 1];
  const done = completedGateCount(job);
  const complete = step <= done;
  const activity = complete ? gateActivity(job, step) : null;
  const gps = activity ? gateShownGps(job, step) : null;
  const hoverText = activity ? gateFenceHover(job, step) : null;
  const leave = step === 5 ? endJobLeaveClock(job) : null;
  const estimate = !complete && step === 4 && eta ? (eta.match(/(\d{2}:\d{2})$/)?.[1] ?? eta) : null;
  const stamp = job[gate.key];
  const startedOn = step === 1 && complete ? gateStartDate(stamp) : null;
  const card = useClickCard();
  const face = activity
    ? fenceCircleClass(activity)
    : complete
      ? 'bg-[#1f9d55] text-[11px] font-semibold text-white shadow-sm'
      : alert === 'red'
        ? 'border-2 border-[#f04438] bg-[#fef3f2] text-[11px] font-semibold text-[#b42318]'
        : alert === 'yellow'
          ? 'border-2 border-[#e0a100] bg-[#fffaeb] text-[11px] font-semibold text-[#b54708]'
          : estimate
            ? 'border-2 border-dashed border-[#1f9d55] bg-[#f7f8fa] text-[10px] font-semibold text-[#1f9d55]'
            : 'border-2 border-dashed border-[#c5ccd6] bg-[#f7f8fa] text-[11px] font-medium text-[#b0b7c3]';
  const label = hoverText
    ? `Gate ${step} ${gate.title}. ${hoverText}`
    : complete
      ? `Gate ${step} ${gate.title}. Tapped ${stamp?.trim() || 'with no time stored'}`
      : `Gate ${step} ${gate.title}. Not tapped yet`;
  return (
    <>
      <div
        role="button"
        tabIndex={0}
        className="relative z-[2] flex cursor-pointer flex-col items-center"
        aria-label={label}
        aria-expanded={card.open}
        onClick={(event) => card.pick(event)}
        onKeyDown={(event) => {
          if (event.key !== 'Enter' && event.key !== ' ') return;
          event.preventDefault();
          card.pick(event);
        }}
      >
        <div className={`flex h-9 w-9 items-center justify-center rounded-full transition hover:ring-2 hover:ring-[#175cd3] hover:ring-offset-2 hover:ring-offset-[#f3f5f7] ${card.open ? 'ring-2 ring-[#175cd3] ring-offset-2 ring-offset-[#f3f5f7]' : ''} ${face}`}>
          {complete ? gateClock(stamp) : estimate ?? '--:--'}
        </div>
        {alert === 'yellow' || alert === 'red' ? (
          <span className={`mt-1 text-[8px] font-bold uppercase leading-none ${alert === 'red' ? 'text-[#b42318]' : 'text-[#b54708]'}`}>
            {alert === 'red' ? 'Hard' : 'Soft'}
          </span>
        ) : activity ? (
          <FenceWord kind={activity} gps={gps} />
        ) : startedOn ? (
          <span className="mt-1 whitespace-nowrap text-[9px] font-semibold leading-none text-[#344054]">
            {startedOn}
          </span>
        ) : (
          <span className="mt-1 block h-[8px]" />
        )}
        {leave && !gps ? (
          <span className="mt-0.5 block text-[8px] font-bold leading-none text-[#3f6212]">Left {gateClock(leave)}</span>
        ) : null}
      </div>
      <GatePointCard
        open={card.open}
        anchor={card.anchor}
        nodeRef={card.nodeRef}
        onDismiss={card.close}
        job={job}
        step={step}
        alert={alert}
      />
    </>
  );
}

/** Running while step 3 is open. Frozen at step 3 minus step 2 once the truck has left. */
function VineyardStay({ job }: { job: DriverJob }) {
  const open = !job.step_3_click?.trim();
  const live = useLocationAge(open ? job.step_2_click : null);
  if (!job.step_2_click?.trim()) return null;
  const seconds = open ? live : secondsBetween(job.step_2_click, job.step_3_click);
  if (seconds == null) return null;
  return (
    <div className="mt-1 text-center" aria-label={open ? 'Time in the vineyard' : 'Time spent in the vineyard'}>
      <span className="block text-[12px] font-bold tabular-nums leading-none text-[#1f9d55]">{formatDuration(seconds)}</span>
      <span className="mt-0.5 block text-[8px] font-bold uppercase leading-none tracking-wide text-[#1f9d55]">
        {open ? 'in vineyard' : 'vineyard'}
      </span>
    </div>
  );
}

function RoadLeg({
  connect,
  truck,
  load,
  percent,
  meters,
  remaining,
  eta,
  minutes,
  title,
  brief,
}: {
  /** Outbound line starts at the gate 1 rim. The return road runs between the two places. */
  connect: 'from-previous' | 'between';
  truck: boolean;
  load: TruckLoad;
  percent: number | null;
  meters: number | null;
  remaining: number | null;
  eta: string | null;
  minutes: number | null;
  title: string;
  brief: TruckBrief | null;
}) {
  const snapped = snappedShare(truck ? percent : null);
  const reach = connect === 'from-previous' ? RIM_REACH : 0;
  const truckLeft =
    connect === 'from-previous'
      ? `calc(${snapped}% - ${(1 - snapped / 100) * reach}px)`
      : `${snapped}%`;
  return (
    <div className="relative min-h-[5.8rem]">
      <div
        className="absolute h-[2px] bg-[#d5dbe3]"
        style={
          connect === 'from-previous'
            ? { top: CIRCLE_CENTER - 1, left: -reach, right: 0 }
            : { top: CIRCLE_CENTER - 1, left: 0, right: 0 }
        }
      />
      {minutes != null && (
        <div className="absolute left-1/2 z-[1] -translate-x-1/2 -translate-y-1/2 text-center" style={{ top: CIRCLE_CENTER }}>
          <span className="block rounded bg-[#f3f5f7] px-0.5 text-[12px] font-bold leading-none tabular-nums text-[#1f9d55]">{minutes}</span>
          <span className="mt-1.5 block text-[8px] font-bold uppercase leading-none tracking-wide text-[#1f9d55]">min</span>
        </div>
      )}
      {meters != null && (
        <div
          className="absolute inset-x-0 z-[1] text-center"
          style={{ top: 42 }}
          title={title}
        >
          <span className="block whitespace-nowrap text-[11px] font-bold leading-none tabular-nums text-[#344054]">
            {meters.toLocaleString('en-NZ')} m
          </span>
          {percent != null ? (
            <span className="mt-0.5 block whitespace-nowrap text-[9px] font-bold leading-none text-[#175cd3]">
              {percent}%{remaining != null ? ` · ${remaining.toLocaleString('en-NZ')} m left` : ''}
            </span>
          ) : null}
          {eta ? <span className="mt-0.5 block whitespace-nowrap text-[9px] font-semibold leading-none text-[#1f9d55]">ETA {eta}</span> : null}
        </div>
      )}
      {truck && (
        <TruckBriefAnchor
          brief={brief}
          className="absolute z-[2] flex w-[4.6rem] -translate-x-1/2 flex-col items-center"
          style={{ top: 2, left: truckLeft }}
        >
          <TruckIcon load={load} />
        </TruckBriefAnchor>
      )}
    </div>
  );
}

type TruckBrief = {
  tip: GpsTruckTip | null;
  ghost: GpsGhost | null;
};

function TruckBriefAnchor({
  brief,
  className,
  style,
  children,
}: {
  brief: TruckBrief | null;
  className?: string;
  style?: CSSProperties;
  children: ReactNode;
}) {
  const card = useClickCard();
  if (!brief) {
    return (
      <div className={className} style={style}>
        {children}
      </div>
    );
  }
  return (
    <div
      role="button"
      tabIndex={0}
      aria-label="Show this truck GPS fix"
      aria-expanded={card.open}
      className={`cursor-pointer ${className ?? ''}`}
      style={style}
      onClick={(event) => card.pick(event)}
      onKeyDown={(event) => {
        if (event.key !== 'Enter' && event.key !== ' ') return;
        event.preventDefault();
        card.pick(event);
      }}
    >
      {children}
      <GpsInfoCard
        open={card.open}
        anchor={card.anchor}
        nodeRef={card.nodeRef}
        onDismiss={card.close}
        tip={brief.tip}
        ghost={brief.ghost}
      />
    </div>
  );
}

function GhostMark({ band }: { band: GpsPlaceBand }) {
  const tone = band === 'hard' ? 'text-[#3f6212]' : band === 'soft' ? 'text-[#b54708]' : 'text-[#667085]';
  return (
    <svg width="28" height="16" viewBox="0 0 48 28" aria-hidden="true" className={tone}>
      <rect x="1.5" y="3.5" width="27" height="14" rx="1.4" fill="#f3f5f7" stroke="currentColor" strokeWidth="2.2" />
      <path d="M28.6 8.8h5.4l6.2 4.4v4.3H28.6V8.8z" fill="currentColor" />
      <circle cx="12" cy="21.6" r="2.7" fill="currentColor" />
      <circle cx="36.5" cy="21.6" r="2.7" fill="currentColor" />
    </svg>
  );
}

function GpsTruck({
  tip,
  band = null,
  onPick,
}: {
  tip: GpsTruckTip;
  band?: GpsPlaceBand | null;
  onPick: (event: { currentTarget: HTMLElement; clientX?: number }) => void;
}) {
  return (
    <button
      type="button"
      aria-label={tip.gpstimeNz ? `GPS fix ${tip.gpstimeNz}` : 'GPS fix'}
      className="relative z-[3] inline-flex cursor-pointer rounded p-0.5 hover:bg-white"
      onClick={(event) => {
        event.stopPropagation();
        onPick(event);
      }}
    >
      <GhostMark band={band ?? null} />
    </button>
  );
}

function GhostFenceStamp({
  softAt,
  hardAt,
  verb,
}: {
  softAt: string | null;
  hardAt: string | null;
  verb: 'Entered' | 'Left';
}) {
  const line = (at: string | null, word: string, mark: string, tone: string) => {
    const clock = at ? gateClock(at) : '';
    const shown = clock && clock !== '--:--' ? clock : '';
    if (!shown) return null;
    return (
      <span className={`block rounded bg-[#f3f5f7] px-0.5 text-[8px] font-bold leading-none tabular-nums ${tone}`} aria-label={`${word} ${verb.toLowerCase()} the fence at ${at}`}>
        {mark} {shown}
      </span>
    );
  };
  const soft = line(softAt, 'Soft', 'S', 'text-[#b54708]');
  const hard = line(hardAt, 'Hard', 'H', 'text-[#3f6212]');
  return (
    <span className="relative z-[2] block text-center">
      {soft}
      {hard ? <span className={soft ? 'mt-0.5 block' : 'block'}>{hard}</span> : null}
      {!soft && !hard ? '\u00a0' : null}
    </span>
  );
}

/** Shared top of the GPS line, so a taller place cell still meets the road. */
const GPS_LINE = 26;
const GPS_ROW = 'relative min-h-[3.5rem]';

function GhostLine() {
  return <div className="pointer-events-none absolute inset-x-0 h-px bg-[#98a2b3]" style={{ top: GPS_LINE }} />;
}

function GhostTruckAt({
  percent,
  tip,
  onPick,
}: {
  percent: number | null;
  tip: GpsTruckTip;
  onPick: (event: { currentTarget: HTMLElement; clientX?: number }) => void;
}) {
  const snapped = snappedShare(percent);
  return (
    <div className="absolute z-[2] -translate-x-1/2 -translate-y-1/2" style={{ top: GPS_LINE, left: `${snapped}%` }}>
      <GpsTruck tip={tip} onPick={onPick} />
    </div>
  );
}

/** The GPS truck is drawn in a place container when the latest fix is in that band. */
function gpsTruckSite(ghost: GpsGhost): 'vineyard' | 'winery' | 'out' | 'back' | 'away' {
  if (ghost.place === 'vineyard' || (ghost.vineyard && ghost.place === 'out')) return 'vineyard';
  if (ghost.place === 'winery' || ghost.winery) return ghost.place === 'away' ? 'away' : 'winery';
  if (ghost.place === 'away') return 'away';
  if (ghost.place === 'back') return 'back';
  return 'out';
}

/**
 * Outer pill is the soft band. Inner pill is the hard fence.
 * The truck drives into the outer container, then fully into the inner one.
 */
function GpsNest({
  name,
  band,
  truckHere,
  leftInside,
  enter,
  leave,
  tip,
  onPick,
}: {
  name: 'Vineyard' | 'Winery';
  band: GpsPlaceBand;
  truckHere: boolean;
  leftInside: boolean;
  enter: { softAt: string | null; hardAt: string | null };
  leave: { softAt: string | null; hardAt: string | null };
  tip: GpsTruckTip;
  onPick: (event: { currentTarget: HTMLElement; clientX?: number }) => void;
}) {
  const inSoft = band === 'soft' || band === 'hard';
  const inHard = band === 'hard';
  const hardTruck = truckHere && inHard;
  const softTruck = truckHere && !inHard;
  return (
    <div
      tabIndex={0}
      className={`flex h-9 cursor-pointer items-center rounded-full border-2 px-1 hover:ring-2 hover:ring-[#175cd3] ${inSoft ? 'border-[#b54708] bg-[#fff6eb]' : 'border-[#d0d5dd] bg-[#f7f8fa]'}`}
      aria-label={`${name} GPS zone. Soft entrance, hard entrance, and the last fix.`}
      onClick={(event) => onPick(event)}
      onKeyDown={(event) => {
        if (event.key !== 'Enter' && event.key !== ' ') return;
        event.preventDefault();
        onPick(event);
      }}
    >
      <div className="flex w-8 shrink-0 justify-center">
        {softTruck && !leftInside ? (
          <GpsTruck tip={tip} band="soft" onPick={onPick} />
        ) : (
          <span className={`text-[8px] font-bold uppercase leading-none ${inSoft ? 'text-[#b54708]' : 'text-[#98a2b3]'}`}>Soft</span>
        )}
      </div>
      <div className="min-w-0 flex-1 text-center">
        <GhostFenceStamp softAt={enter.softAt} hardAt={enter.hardAt} verb="Entered" />
      </div>
      <div
        className={`flex h-7 min-w-[3.6rem] shrink-0 items-center justify-center rounded-full border-2 px-1 ${inHard ? 'border-[#3f6212] bg-[#eef6e8]' : 'border-[#c5ccd6] bg-white'}`}
        aria-label={`${name} hard fence`}
      >
        {hardTruck ? <GpsTruck tip={tip} band="hard" onPick={onPick} /> : (
          <span className={`text-[8px] font-bold uppercase leading-none ${inHard ? 'text-[#3f6212]' : 'text-[#98a2b3]'}`}>Hard</span>
        )}
      </div>
      <div className="min-w-0 flex-1 text-center">
        <GhostFenceStamp softAt={leave.softAt} hardAt={leave.hardAt} verb="Left" />
      </div>
      <div className="flex w-8 shrink-0 justify-center">
        {softTruck && leftInside ? <GpsTruck tip={tip} band="soft" onPick={onPick} /> : null}
      </div>
    </div>
  );
}

/** Grey GPS cells. They share the driver-track columns, so the times sit under the same gates. */
function GpsGhostCells({
  ghost,
  tip,
}: {
  ghost: GpsGhost;
  tip: GpsTruckTip;
}) {
  const site = gpsTruckSite(ghost);
  const card = useClickCard();
  const lane = GPS_ROW;
  return (
    <>
      <div className={lane} aria-label="GPS lane">
        <GhostLine />
        <span
          className="absolute left-1/2 z-[2] -translate-x-1/2 -translate-y-1/2 rounded bg-[#f3f5f7] px-0.5 text-[8px] font-bold uppercase tracking-wide text-[#667085]"
          style={{ top: GPS_LINE }}
        >
          GPS
        </span>
      </div>
      <div className={lane} aria-label="GPS lane to the vineyard">
        <GhostLine />
        {site === 'out' ? <GhostTruckAt percent={ghost.percent} tip={tip} onPick={card.pick} /> : null}
      </div>
      <div className={lane} aria-label="Vineyard GPS">
        <GhostLine />
        <div className="absolute inset-x-0.5 z-[2] -translate-y-1/2" style={{ top: GPS_LINE }}>
          <GpsNest
            name="Vineyard"
            band={ghost.vineyard}
            truckHere={site === 'vineyard'}
            leftInside={Boolean(ghost.vineyardLeave.hardAt)}
            enter={ghost.vineyardEnter}
            leave={ghost.vineyardLeave}
            tip={tip}
            onPick={card.pick}
          />
        </div>
      </div>
      <div className={lane} aria-label="GPS lane to the winery">
        <GhostLine />
        {site === 'back' ? <GhostTruckAt percent={ghost.percent} tip={tip} onPick={card.pick} /> : null}
      </div>
      <div className={lane} aria-label="Winery GPS">
        <GhostLine />
        <div className="absolute inset-x-0.5 z-[2] -translate-y-1/2" style={{ top: GPS_LINE, right: site === 'away' ? 30 : 2 }}>
          <GpsNest
            name="Winery"
            band={site === 'away' ? null : ghost.winery}
            truckHere={site === 'winery'}
            leftInside={Boolean(ghost.wineryLeave.hardAt)}
            enter={ghost.wineryEnter}
            leave={ghost.wineryLeave}
            tip={tip}
            onPick={card.pick}
          />
        </div>
        {site === 'away' ? (
          <div className="absolute right-0 z-[3] -translate-y-1/2" style={{ top: GPS_LINE }}>
            <GpsTruck tip={tip} onPick={card.pick} />
          </div>
        ) : null}
      </div>
      <GpsInfoCard
        open={card.open}
        anchor={card.anchor}
        nodeRef={card.nodeRef}
        onDismiss={card.close}
        tip={tip}
        ghost={ghost}
      />
    </>
  );
}

/**
 * Staff live track. The two long gaps are the roads.
 * Steps 2 and 3 sit inside the vineyard. Steps 4 and 5 sit inside the winery.
 * The green truck follows the driver taps. The grey truck under it follows GPS.
 */
function LiveGateTrack({
  job,
  placeNames,
  journey,
  checkpoint,
  ghost,
  gpsTip,
}: {
  job: DriverJob;
  placeNames?: { vineyard?: string | null; winery?: string | null } | null;
  journey?: JourneyMeters | null;
  checkpoint?: CheckpointMark;
  ghost?: GpsGhost | null;
  gpsTip?: GpsTruckTip | null;
}) {
  const done = completedGateCount(job);
  const stage = truckStage(done);
  const eta = done === 3 ? wineryArrivalEta(job) : null;
  const alertFor = (step: 2 | 3 | 4 | 5) => (checkpoint?.step === step ? checkpoint.alert : null);
  const outMeters = journey?.outMeters ?? null;
  const backMeters = journey?.backMeters ?? null;
  const outPercent = journey?.active === 'out' && outMeters != null ? journeyPercent(outMeters, journey.remaining) : null;
  const backPercent = journey?.active === 'back' && backMeters != null ? journeyPercent(backMeters, journey.remaining) : null;
  const outMinutes = done > 1 ? minutesBetween(job.step_1_click, job.step_2_click) : null;
  const backMinutes = done > 3 ? minutesBetween(job.step_3_click, job.step_4_click) : null;
  const unloadMinutes = done > 4 ? minutesBetween(job.step_4_click, job.step_5_click) : null;
  const load = stage?.load ?? 'empty';
  const brief: TruckBrief = { tip: gpsTip ?? null, ghost: ghost ?? null };

  return (
    <div className="bg-[#f3f5f7] px-1 pb-2 pt-2">
      <div className="grid items-end" style={{ gridTemplateColumns: LIVE_COLS }}>
        <LiveHeading step={1} />
        <div />
        <div className="rounded-full border-2 border-transparent px-1.5">
          <div className="grid" style={{ gridTemplateColumns: POD_COLS }}>
            <LiveHeading step={2} />
            <div />
            <LiveHeading step={3} />
          </div>
          {placeNames ? (
            <div className="truncate text-center text-[11px] font-semibold leading-tight text-[#1c2430]" title={placeNames.vineyard ?? ''}>
              {placeNames.vineyard?.trim() || '—'}
            </div>
          ) : null}
        </div>
        <div />
        <div className="rounded-full border-2 border-transparent px-1.5">
          <div className="grid" style={{ gridTemplateColumns: POD_COLS }}>
            <LiveHeading step={4} />
            <div />
            <LiveHeading step={5} />
          </div>
          {placeNames ? (
            <div className="truncate text-center text-[11px] font-semibold leading-tight text-[#1c2430]" title={placeNames.winery ?? ''}>
              {placeNames.winery?.trim() || '—'}
            </div>
          ) : null}
        </div>
      </div>
      <div className="relative mt-1 grid items-start" style={{ gridTemplateColumns: LIVE_COLS }}>
        <div style={{ paddingTop: POD_INSET }}>
          <LiveGateDot job={job} step={1} alert={null} eta={eta} />
        </div>
        <RoadLeg
          connect="from-previous"
          truck={done === 1}
          load={load}
          percent={outPercent}
          meters={outMeters}
          remaining={journey?.active === 'out' ? journey.remaining : null}
          eta={journey?.active === 'out' ? journey.eta : null}
          minutes={outMinutes}
          title={OUT_TITLE}
          brief={brief}
        />
        <div className="relative z-[1] rounded-full border-2 border-[#3f6212] bg-[#eef6e8] px-1.5 py-1">
          <div className="grid items-start" style={{ gridTemplateColumns: POD_COLS }}>
            <LiveGateDot job={job} step={2} alert={alertFor(2)} eta={eta} />
            <div className="flex flex-col items-center">
              {done === 2 && (
                <TruckBriefAnchor brief={brief} style={{ marginTop: -4 }}>
                  <TruckIcon load={load} />
                </TruckBriefAnchor>
              )}
              <VineyardStay job={job} />
            </div>
            <LiveGateDot job={job} step={3} alert={alertFor(3)} eta={eta} />
          </div>
        </div>
        <RoadLeg
          connect="between"
          truck={done === 3}
          load={load}
          percent={backPercent}
          meters={backMeters}
          remaining={journey?.active === 'back' ? journey.remaining : null}
          eta={journey?.active === 'back' ? journey.eta : null}
          minutes={backMinutes}
          title={BACK_TITLE}
          brief={brief}
        />
        <div className="relative z-[1] rounded-full border-2 border-[#3f6212] bg-[#eef6e8] px-1.5 py-1">
          <div className="grid items-start" style={{ gridTemplateColumns: POD_COLS }}>
            <LiveGateDot job={job} step={4} alert={alertFor(4)} eta={eta} />
            <div className="flex flex-col items-center">
              {done === 4 && (
                <TruckBriefAnchor brief={brief} className="flex flex-col items-center" style={{ marginTop: -4 }}>
                  <TruckIcon load={load} />
                  <span className="mt-0.5 block whitespace-pre-line text-center text-[9px] font-bold leading-tight text-[#1f9d55]">
                    Unloading
                  </span>
                </TruckBriefAnchor>
              )}
              {unloadMinutes != null && (
                <div className="mt-1 text-center">
                  <span className="block text-[12px] font-bold leading-none tabular-nums text-[#1f9d55]">{unloadMinutes}</span>
                  <span className="mt-1.5 block text-[8px] font-bold uppercase leading-none tracking-wide text-[#1f9d55]">min</span>
                </div>
              )}
            </div>
            <LiveGateDot job={job} step={5} alert={alertFor(5)} eta={eta} />
          </div>
        </div>
        {ghost && gpsTip ? <GpsGhostCells ghost={ghost} tip={gpsTip} /> : null}
      </div>
    </div>
  );
}

/** Driver phone keeps the even gate strip. The live board stretches the two roads and pods the vineyard. */
export default function GateTrack({
  live,
  ...props
}: {
  job: DriverJob;
  travelMeters?: TruckMeters | null;
  placeNames?: { vineyard?: string | null; winery?: string | null } | null;
  journey?: JourneyMeters | null;
  /** Staff listing. Draws the road / vineyard wheel and moves the truck along the active road. */
  live?: boolean;
  checkpoint?: CheckpointMark;
  /** Staff listing. GPS truck and fence times, drawn under the driver track. */
  ghost?: GpsGhost | null;
  /** Staff listing. Hover and click details for the grey GPS truck. */
  gpsTip?: GpsTruckTip | null;
}) {
  if (live) {
    return (
      <LiveGateTrack
        job={props.job}
        placeNames={props.placeNames}
        journey={props.journey}
        checkpoint={props.checkpoint}
        ghost={props.ghost}
        gpsTip={props.gpsTip}
      />
    );
  }
  return <PhoneGateTrack job={props.job} travelMeters={props.travelMeters} placeNames={props.placeNames} journey={props.journey} />;
}
