'use client';

import { useCallback, useEffect, useLayoutEffect, useRef, useState, type ReactNode, type RefObject } from 'react';
import { createPortal } from 'react-dom';
import { useLocationAge } from '@/components/driver/useLocationAge';
import type { GpsGhost, GpsPlaceBand } from '@/lib/gate-proximity';
import {
  DRIVER_GATES,
  completedGateCount,
  gateActivity,
  gateClock,
  gateFenceFacts,
  type DriverJob,
  type GateFenceKind,
} from '@/lib/driver-jobs';

/** Facts for the grey GPS truck on the live board. Click and the map link open the same current fix. */
export type GpsTruckTip = {
  truck: string | null;
  lat: number | null;
  lng: number | null;
  /** Verbatim GPS clock. */
  gpstimeNz: string | null;
  /** Verbatim clock when this fix was pulled. */
  fetchedAt: string | null;
  vineyardMeters: number | null;
  wineryMeters: number | null;
  /** Latest stored fix. Opens in a new tab. */
  mapHref: string | null;
  /** Open diversion, when the driver has one running. */
  diversion: string | null;
};

export type HoverAnchor = { top: number; bottom: number; left: number; right: number };

const VIEW_MARGIN = 12;
const VISUAL_GAP = 8;

export function anchorFromEvent(event: { currentTarget: HTMLElement; clientX?: number }): HoverAnchor {
  const rect = event.currentTarget.getBoundingClientRect();
  if (typeof event.clientX === 'number' && rect.width > 220) {
    const x = Math.min(rect.right - 8, Math.max(rect.left + 8, event.clientX));
    return { top: rect.top, bottom: rect.bottom, left: x - 14, right: x + 14 };
  }
  return { top: rect.top, bottom: rect.bottom, left: rect.left, right: rect.right };
}

export function useClickCard() {
  const nodeRef = useRef<HTMLDivElement | null>(null);
  const triggerRef = useRef<HTMLElement | null>(null);
  const [open, setOpen] = useState(false);
  const [anchor, setAnchor] = useState<HoverAnchor | null>(null);

  const close = useCallback(() => setOpen(false), []);

  const pick = useCallback((event: { currentTarget: HTMLElement; clientX?: number }) => {
    const el = event.currentTarget;
    if (open && triggerRef.current === el) {
      setOpen(false);
      return;
    }
    triggerRef.current = el;
    setAnchor(anchorFromEvent(event));
    setOpen(true);
  }, [open]);

  useEffect(() => {
    if (!open) return;
    const onPointer = (event: PointerEvent) => {
      const target = event.target;
      if (!(target instanceof Node)) return;
      if (nodeRef.current?.contains(target)) return;
      if (triggerRef.current?.contains(target)) return;
      setOpen(false);
    };
    document.addEventListener('pointerdown', onPointer);
    return () => document.removeEventListener('pointerdown', onPointer);
  }, [open]);

  return { open, anchor, pick, close, nodeRef };
}

function HoverFrame({
  open,
  anchor,
  widthClass,
  nodeRef,
  onDismiss,
  label,
  children,
}: {
  open: boolean;
  anchor: HoverAnchor | null;
  widthClass: string;
  nodeRef: RefObject<HTMLDivElement | null>;
  onDismiss: () => void;
  label: string;
  children: ReactNode;
}) {
  const [pos, setPos] = useState<{ top: number; left: number; place: 'above' | 'below' } | null>(null);

  useLayoutEffect(() => {
    const el = nodeRef.current;
    if (!open || !anchor || !el) return;
    const height = el.offsetHeight;
    const width = el.offsetWidth;
    const vw = window.innerWidth;
    const vh = window.innerHeight;
    const center = (anchor.left + anchor.right) / 2;
    let left = center - width / 2;
    left = Math.min(vw - width - VIEW_MARGIN, Math.max(VIEW_MARGIN, left));
    const belowTop = anchor.bottom + VISUAL_GAP;
    const aboveTop = anchor.top - VISUAL_GAP - height;
    const fitsBelow = belowTop + height <= vh - VIEW_MARGIN;
    const fitsAbove = aboveTop >= VIEW_MARGIN;
    const placeBelow = fitsBelow || !fitsAbove;
    const top = placeBelow
      ? Math.max(VIEW_MARGIN, Math.min(belowTop, vh - height - VIEW_MARGIN))
      : Math.max(VIEW_MARGIN, aboveTop);
    setPos({ top, left, place: placeBelow ? 'below' : 'above' });
  }, [open, anchor, children, nodeRef]);

  useEffect(() => {
    if (!open) return;
    const dismiss = (event: Event) => {
      const node = nodeRef.current;
      if (node && event.target instanceof Node && node.contains(event.target)) return;
      onDismiss();
    };
    const onKey = (event: KeyboardEvent) => {
      if (event.key === 'Escape') onDismiss();
    };
    window.addEventListener('scroll', dismiss, true);
    window.addEventListener('resize', dismiss);
    window.addEventListener('keydown', onKey);
    return () => {
      window.removeEventListener('scroll', dismiss, true);
      window.removeEventListener('resize', dismiss);
      window.removeEventListener('keydown', onKey);
    };
  }, [open, onDismiss, nodeRef]);

  if (!open || !anchor || typeof document === 'undefined') return null;

  return createPortal(
    <div
      ref={nodeRef}
      className={`fixed z-[90] ${widthClass} max-w-[calc(100vw-1.5rem)]`}
      style={{
        top: pos?.top ?? 0,
        left: pos?.left ?? VIEW_MARGIN,
        visibility: pos ? 'visible' : 'hidden',
      }}
      aria-label={label}
    >
      <div className="overflow-hidden rounded-xl border-2 border-[#c5ced8] bg-white shadow-[0_22px_50px_rgba(16,24,40,0.28)]">
        {children}
      </div>
    </div>,
    document.body,
  );
}

function Section({ title, children }: { title: string; children: ReactNode }) {
  return (
    <section className="border-t border-[#eaecf0] px-4 py-3">
      <h3 className="text-[10px] font-bold uppercase tracking-[0.16em] text-[#98a2b3]">{title}</h3>
      <div className="mt-2">{children}</div>
    </section>
  );
}

function Fact({ label, value, mono = false }: { label: string; value: string; mono?: boolean }) {
  return (
    <>
      <dt className="pt-0.5 text-[11px] font-semibold uppercase tracking-wide text-[#667085]">{label}</dt>
      <dd className={`min-w-0 text-[13px] font-medium leading-snug text-[#1c2430] ${mono ? 'font-mono text-[12.5px] font-medium' : ''}`}>
        {value}
      </dd>
    </>
  );
}

function FactList({ children }: { children: ReactNode }) {
  return <dl className="grid grid-cols-[6.8rem_minmax(0,1fr)] items-baseline gap-x-3 gap-y-1.5">{children}</dl>;
}

const KIND_BADGE: Record<GateFenceKind, { label: string; className: string }> = {
  hard: { label: 'Hard', className: 'bg-[#d1fadf] text-[#146c43]' },
  soft: { label: 'Soft', className: 'bg-[#fef0c7] text-[#b54708]' },
  manual: { label: 'Manual', className: 'bg-[#ffead5] text-[#9a3412]' },
};

function agePhrase(seconds: number | null): string {
  if (seconds == null) return '—';
  if (seconds < 5) return 'Just now';
  if (seconds < 60) return seconds === 1 ? '1 sec ago' : `${seconds} sec ago`;
  const mins = Math.floor(seconds / 60);
  if (mins < 60) return mins === 1 ? '1 min ago' : `${mins} min ago`;
  const hours = Math.floor(mins / 60);
  const rem = mins % 60;
  if (hours < 48) {
    if (rem === 0) return hours === 1 ? '1 hour ago' : `${hours} hours ago`;
    return `${hours} h ${rem} min ago`;
  }
  const days = Math.floor(hours / 24);
  return days === 1 ? '1 day ago' : `${days} days ago`;
}

function ageTone(seconds: number | null): string {
  if (seconds == null) return 'bg-[#f2f4f7] text-[#667085]';
  if (seconds < 180) return 'bg-[#d1fadf] text-[#146c43]';
  if (seconds < 900) return 'bg-[#fef0c7] text-[#b54708]';
  return 'bg-[#fee4e2] text-[#b42318]';
}

function placeLine(ghost: GpsGhost): string {
  if (ghost.place === 'out') {
    return ghost.percent != null ? `On the road to the vineyard · ${ghost.percent}% of the trip` : 'On the road to the vineyard';
  }
  if (ghost.place === 'vineyard') return bandPlace('the vineyard', ghost.vineyard, Boolean(ghost.vineyardLeave.hardAt));
  if (ghost.place === 'back') {
    return ghost.percent != null ? `On the road to the winery · ${ghost.percent}% of the trip` : 'On the road to the winery';
  }
  if (ghost.place === 'winery') return bandPlace('the winery', ghost.winery, Boolean(ghost.wineryLeave.hardAt));
  return 'Left the winery';
}

function bandPlace(name: string, band: GpsPlaceBand, leftInside: boolean): string {
  if (band === 'hard') return `Inside ${name} · hard fence`;
  if (band === 'soft') return leftInside ? `Near ${name} · soft band` : `At the soft entrance to ${name}`;
  return name === 'the vineyard' ? 'At the vineyard' : 'At the winery';
}

function distanceLine(meters: number | null, band: GpsPlaceBand): string {
  if (band === 'hard') return 'Inside the hard fence';
  if (band === 'soft') {
    return meters != null && meters > 0 ? `Soft band · ${meters.toLocaleString('en-NZ')} m from the fence` : 'In the soft band';
  }
  if (meters == null) return '—';
  if (meters === 0) return 'At the fence';
  return `${meters.toLocaleString('en-NZ')} m`;
}

function coordPair(lat: number | null, lng: number | null): string {
  if (lat == null || lng == null) return 'No position stored';
  return `${lat.toFixed(6)}, ${lng.toFixed(6)}`;
}

function alertCopy(step: number, alert: 'yellow' | 'red'): string {
  if (alert === 'yellow') return step === 4 ? 'Soft alert. The truck is close to the winery.' : 'Soft alert. The truck is close to the vineyard.';
  if (step === 5) return 'Hard alert. The truck has left the winery. End the job.';
  if (step === 3) return 'Hard alert. The truck has left the vineyard, or it is heading to the winery.';
  if (step === 4) return 'Hard alert. The truck is inside the winery.';
  return 'Hard alert. The truck is inside the vineyard.';
}

function CrossBlock({ title, softAt, hardAt }: { title: string; softAt: string | null; hardAt: string | null }) {
  const soft = softAt?.trim() || '';
  const hard = hardAt?.trim() || '';
  return (
    <div>
      <p className="text-[11px] font-semibold uppercase tracking-wide text-[#667085]">{title}</p>
      {!soft && !hard ? (
        <p className="mt-0.5 text-[13px] text-[#98a2b3]">No crossing stored</p>
      ) : (
        <div className="mt-0.5 space-y-0.5">
          <p className="font-mono text-[12.5px] text-[#1c2430]">
            <span className="mr-2 font-sans text-[10px] font-bold uppercase tracking-wide text-[#b54708]">Soft</span>
            {soft || '—'}
          </p>
          <p className="font-mono text-[12.5px] text-[#1c2430]">
            <span className="mr-2 font-sans text-[10px] font-bold uppercase tracking-wide text-[#3f6212]">Hard</span>
            {hard || '—'}
          </p>
        </div>
      )}
    </div>
  );
}

export function GatePointCard({
  open,
  anchor,
  nodeRef,
  onDismiss,
  job,
  step,
  alert,
}: {
  open: boolean;
  anchor: HoverAnchor | null;
  nodeRef: RefObject<HTMLDivElement | null>;
  onDismiss: () => void;
  job: DriverJob;
  step: number;
  alert: 'yellow' | 'red' | null;
}) {
  const gate = DRIVER_GATES[step - 1];
  const done = completedGateCount(job);
  const complete = step <= done;
  const stamp = job[gate.key]?.trim() || '';
  const facts = gateFenceFacts(job, step);
  const activity = facts?.kind ?? (complete ? gateActivity(job, step) : null);
  const hardLeave = step === 5 ? (facts?.hard || job.step_5_hard_gps?.trim() || null) : null;
  const gpsLead = hardLeave
    ? hardLeave
    : facts?.kind === 'hard'
      ? facts.hard
      : facts?.kind === 'soft'
        ? facts.soft
        : facts?.kind === 'manual'
          ? facts.awayGps
          : null;
  const gpsClock = gpsLead ? gateClock(gpsLead) : null;
  const badge = activity
    ? KIND_BADGE[activity]
    : alert === 'red'
      ? { label: 'Hard alert', className: 'bg-[#fee4e2] text-[#b42318]' }
      : alert === 'yellow'
        ? { label: 'Soft alert', className: 'bg-[#fef0c7] text-[#b54708]' }
        : { label: complete ? 'No fence GPS' : 'Waiting', className: 'bg-white/15 text-white' };
  const verb = facts?.verb ?? (step === 3 ? 'Left' : 'Entered');

  return (
    <HoverFrame
      open={open}
      anchor={anchor}
      widthClass="w-[26rem]"
      nodeRef={nodeRef}
      onDismiss={onDismiss}
      label={`Gate ${step} ${gate.title}`}
    >
      <div className="flex max-h-[min(34rem,calc(100vh-1.5rem))] flex-col">
        <header className="shrink-0 bg-[#10233f] px-4 py-3.5 text-white">
          <div className="flex items-start justify-between gap-3">
            <div className="min-w-0">
              <p className="text-[10px] font-bold uppercase tracking-[0.18em] text-[#9bb6e0]">Gate {step} GPS</p>
              <p className="mt-1 text-lg font-semibold leading-tight">{gate.title}</p>
            </div>
            <span className={`shrink-0 rounded-full px-2.5 py-1 text-[11px] font-bold uppercase tracking-wide ${badge.className}`}>
              {badge.label}
            </span>
          </div>
        </header>
        <div className="min-h-0 flex-1 overflow-y-auto">
          <div className="px-4 py-3">
            {gpsClock && gpsClock !== '--:--' ? (
              <>
                <p className="text-[28px] font-semibold leading-none tabular-nums tracking-tight text-[#1c2430]">{gpsClock}</p>
                <p className="mt-1 font-mono text-[12.5px] text-[#344054]">{gpsLead}</p>
                <p className="mt-1 text-[12px] text-[#667085]">
                  {hardLeave ? 'GPS left the hard fence' : facts?.kind === 'manual' ? 'Last GPS before this tap' : `GPS ${verb.toLowerCase()} the ${facts?.kind} fence`}
                </p>
              </>
            ) : (
              <p className="text-base font-semibold text-[#667085]">
                {complete ? 'No fence GPS stored for this tap' : 'No fence crossing yet'}
              </p>
            )}
          </div>
          <Section title="Fence GPS">
            <FactList>
              {step === 5 ? (
                <Fact
                  label="Left hard fence"
                  value={hardLeave || 'Not yet. It appears once the truck leaves the winery.'}
                  mono={Boolean(hardLeave)}
                />
              ) : null}
              {facts && facts.kind !== 'manual' ? (
                <>
                  <Fact label="Soft" value={facts.soft || 'No soft crossing'} mono={Boolean(facts.soft)} />
                  <Fact label="Hard" value={facts.hard || 'No hard crossing'} mono={Boolean(facts.hard)} />
                </>
              ) : facts?.kind === 'manual' ? (
                <>
                  <Fact label="Last GPS" value={facts.awayGps || 'No GPS before this tap'} mono={Boolean(facts.awayGps)} />
                  <Fact label="From fence" value={facts.awayLabel || 'Distance not stored'} />
                </>
              ) : null}
              <Fact label="Button" value={stamp || 'Not tapped'} mono={Boolean(stamp)} />
            </FactList>
            {facts?.fenceGap ? <p className="mt-3 text-[13px] leading-snug text-[#344054]">{facts.fenceGap}.</p> : null}
            {facts?.buttonGap ? <p className="mt-1.5 text-[13px] leading-snug text-[#344054]">{facts.buttonGap}.</p> : null}
            {facts?.note ? (
              <p className="mt-3 rounded-lg border border-[#f9dbaf] bg-[#fffaeb] px-3 py-2 text-[13px] leading-snug text-[#93370d]">
                {facts.note}
              </p>
            ) : null}
            {alert ? (
              <p
                className={`mt-3 rounded-lg border px-3 py-2 text-[13px] leading-snug ${alert === 'red' ? 'border-[#fecdca] bg-[#fef3f2] text-[#b42318]' : 'border-[#f9dbaf] bg-[#fffaeb] text-[#b54708]'}`}
              >
                {alertCopy(step, alert)}
              </p>
            ) : null}
          </Section>
        </div>
      </div>
    </HoverFrame>
  );
}

export function GpsInfoCard({
  open,
  anchor,
  nodeRef,
  onDismiss,
  tip,
  ghost,
}: {
  open: boolean;
  anchor: HoverAnchor | null;
  nodeRef: RefObject<HTMLDivElement | null>;
  onDismiss: () => void;
  tip: GpsTruckTip | null;
  ghost: GpsGhost | null;
}) {
  const pulledAge = useLocationAge(open ? tip?.fetchedAt : null);
  const gpsAge = useLocationAge(open ? tip?.gpstimeNz : null);
  const gpsTime = tip?.gpstimeNz?.trim() || '';
  const gpsClock = gpsTime ? gateClock(gpsTime) : null;
  const mapHref = tip?.mapHref ?? null;

  return (
    <HoverFrame
      open={open}
      anchor={anchor}
      widthClass="w-[28rem]"
      nodeRef={nodeRef}
      onDismiss={onDismiss}
      label="GPS fix details"
    >
      <div className="flex max-h-[min(36rem,calc(100vh-1.5rem))] flex-col">
        <header className="shrink-0 bg-[#10233f] px-4 py-3.5 text-white">
          <p className="text-[10px] font-bold uppercase tracking-[0.18em] text-[#9bb6e0]">Last GPS point</p>
          <p className="mt-1 text-lg font-semibold leading-tight">{gpsClock && gpsClock !== '--:--' ? gpsClock : 'No GPS fix'}</p>
          <p className="mt-1 font-mono text-[13px] text-white/80">{gpsTime || 'No position stored'}</p>
          <p className="mt-1 text-[13px] text-white/90">{ghost ? placeLine(ghost) : 'No GPS track yet'}</p>
        </header>
        <div className="min-h-0 flex-1 overflow-y-auto">
          <Section title="This fix">
            <div className="mb-2 flex flex-wrap gap-1.5">
              <span className={`rounded-full px-2 py-0.5 text-[11px] font-bold ${ageTone(gpsAge)}`}>
                Point {agePhrase(gpsAge)}
              </span>
              <span className={`rounded-full px-2 py-0.5 text-[11px] font-bold ${ageTone(pulledAge)}`}>
                Pulled {agePhrase(pulledAge)}
              </span>
            </div>
            <FactList>
              <Fact label="GPS time" value={gpsTime || 'No GPS fix'} mono />
              <Fact label="Pulled" value={tip?.fetchedAt?.trim() || '—'} mono />
              <Fact label="Position" value={coordPair(tip?.lat ?? null, tip?.lng ?? null)} mono />
              <Fact label="Vineyard" value={distanceLine(tip?.vineyardMeters ?? null, ghost?.vineyard ?? null)} />
              <Fact label="Winery" value={distanceLine(tip?.wineryMeters ?? null, ghost?.winery ?? null)} />
            </FactList>
          </Section>
          {ghost ? (
            <Section title="Zone crossings">
              <div className="grid grid-cols-2 gap-x-4 gap-y-3">
                <CrossBlock title="Vineyard entered" softAt={ghost.vineyardEnter.softAt} hardAt={ghost.vineyardEnter.hardAt} />
                <CrossBlock title="Vineyard left" softAt={ghost.vineyardLeave.softAt} hardAt={ghost.vineyardLeave.hardAt} />
                <CrossBlock title="Winery entered" softAt={ghost.wineryEnter.softAt} hardAt={ghost.wineryEnter.hardAt} />
                <CrossBlock title="Winery left" softAt={ghost.wineryLeave.softAt} hardAt={ghost.wineryLeave.hardAt} />
              </div>
            </Section>
          ) : null}
        </div>
        <footer className="shrink-0 border-t border-[#eaecf0] bg-[#f8fafc] px-4 py-3">
          {mapHref ? (
            <a
              href={mapHref}
              target="_blank"
              rel="noopener noreferrer"
              className="flex items-center justify-center gap-2 rounded-lg bg-[#175cd3] px-3 py-2.5 text-sm font-semibold text-white hover:bg-[#1849a9]"
            >
              Open this GPS point on the map
              <span aria-hidden="true">↗</span>
            </a>
          ) : (
            <p className="rounded-lg bg-[#f2f4f7] px-3 py-2.5 text-center text-sm font-medium text-[#667085]">
              No map is stored for this fix
            </p>
          )}
        </footer>
      </div>
    </HoverFrame>
  );
}
