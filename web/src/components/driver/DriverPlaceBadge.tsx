'use client';

import { useEffect, useRef, useState } from 'react';
import { createPortal } from 'react-dom';
import {
  clearPlaceAlert,
  placeBadgeLetter,
  placeChangeText,
  placeIdentity,
  readDriverPlace,
  readPlaceAlert,
  whereText,
  wineryLeaveToken,
  writeDriverPlace,
  writePlaceAlert,
  type DriverPlace,
  type PlaceAlert,
} from '@/lib/driver-place';

export function useDriverPlaceWatch(input: {
  enabled: boolean;
  who: string;
  place: DriverPlace | null;
  jobRunning: boolean;
  /** A winery departure in the recent GPS track. The phone speaks once for each departure. */
  wineryLeave?: { name: string; at: string } | null;
  /** The shell speaks. A screen's own meter only updates the badge. */
  speak?: boolean;
}) {
  const { enabled, who, place, jobRunning, wineryLeave, speak = true } = input;
  const [alert, setAlert] = useState<PlaceAlert | null>(null);
  const [open, setOpen] = useState(false);
  const [failStart, setFailStart] = useState(0);
  const badgeLeave = useRef('');

  useEffect(() => {
    if (!enabled || !who) return;
    setAlert(readPlaceAlert(who));
  }, [enabled, who]);

  useEffect(() => {
    if (!enabled || !who || !jobRunning) return;
    clearPlaceAlert(who);
    setAlert(null);
  }, [enabled, who, jobRunning]);

  useEffect(() => {
    if (!enabled || !who || !place) return;
    const previous = readDriverPlace(who);
    writeDriverPlace(who, place);
    if (!previous || placeIdentity(previous) === placeIdentity(place)) return;
    if (jobRunning) {
      clearPlaceAlert(who);
      setAlert(null);
      return;
    }
    const text = placeChangeText(previous, place);
    if (!text) return;
    const next = { text, seen: false };
    writePlaceAlert(who, next);
    setAlert(next);
  }, [enabled, who, place, jobRunning]);

  useEffect(() => {
    if (!enabled || !who || jobRunning || !wineryLeave?.name || !wineryLeave.at) return;
    const token = `${wineryLeave.name}\n${wineryLeave.at}`;
    const text = `You do not have a job running, but you have just left the ${wineryLeave.name}.`;
    if (badgeLeave.current !== token) {
      badgeLeave.current = token;
      const stored = readPlaceAlert(who);
      const next = stored?.text === text && stored.seen ? stored : { text, seen: false };
      if (next.seen !== true) writePlaceAlert(who, next);
      setAlert(next);
    }
    if (!speak) return;
    let spoken = '';
    try {
      spoken = sessionStorage.getItem(wineryLeaveToken(who)) ?? '';
    } catch {
      spoken = '';
    }
    if (spoken === token) return;
    try {
      sessionStorage.setItem(wineryLeaveToken(who), token);
    } catch {
      /* this departure still speaks once while the app is open */
    }
    setFailStart((count) => count + 1);
  }, [enabled, who, jobRunning, speak, wineryLeave?.name, wineryLeave?.at]);

  function openDetail() {
    setOpen(true);
    if (!who || !alert || alert.seen) return;
    const next = { ...alert, seen: true };
    writePlaceAlert(who, next);
    setAlert(next);
  }

  const flashing = Boolean(alert && !alert.seen && !jobRunning);
  return { alert, open, setOpen, openDetail, flashing, failStart };
}

export function DriverPlaceBadge({
  place,
  flashing,
  alignEnd,
  onClick,
}: {
  place: DriverPlace | null;
  flashing: boolean;
  alignEnd: boolean;
  onClick: () => void;
}) {
  const letter = place ? placeBadgeLetter(place) : null;
  const label = !place ? 'no read' : place.kind === 'none' || !place.name ? 'no fence' : place.name;
  const title = place ? whereText(place) : 'No GPS reading for this truck yet.';
  return (
    <button
      type="button"
      onClick={onClick}
      title={flashing ? `${title} Tap for the fence alert.` : title}
      aria-label={letter ? `${letter === 'W' ? 'Winery' : 'Vineyard'} ${label}` : label}
      className={`inline-flex max-w-[11rem] items-center gap-1 rounded-full px-2 py-0.5 text-left text-[11px] font-semibold leading-tight ${
        alignEnd ? 'self-end' : 'self-start'
      } ${
        flashing
          ? 'animate-pulse bg-[#f04438] text-white'
          : 'bg-white text-[#475467] ring-1 ring-[#e4e7ec]'
      }`}
    >
      {letter ? (
        <span
          className={`inline-flex h-4 w-4 shrink-0 items-center justify-center rounded-full text-[10px] font-bold text-white ${
            flashing ? 'bg-white/25' : letter === 'W' ? 'bg-[#175cd3]' : 'bg-[#1f9d55]'
          }`}
        >
          {letter}
        </span>
      ) : null}
      <span className="truncate">{label}</span>
    </button>
  );
}

export function DriverPlacePanel({
  place,
  alert,
  jobRunning,
  readAt,
  onClose,
}: {
  place: DriverPlace | null;
  alert: PlaceAlert | null;
  jobRunning: boolean;
  readAt: string | null;
  onClose: () => void;
}) {
  const where = place ? whereText(place) : 'This truck has no stored GPS reading yet.';
  const headline = alert?.text ?? where;
  const band = place?.band === 'soft' ? 'Near the fence, not inside it.' : null;
  const [frame, setFrame] = useState<HTMLElement | null>(null);
  useEffect(() => {
    const node = document.querySelector('[data-driver-frame]');
    setFrame(node instanceof HTMLElement ? node : null);
  }, []);
  const panel = (
    <div className="absolute inset-0 z-50 flex flex-col bg-[#f4f7f8]">
      <div className="flex items-center justify-between px-4 pt-[max(0.75rem,env(safe-area-inset-top))]">
        <p className="text-lg font-semibold text-[#1c2430]">Where the truck is</p>
        <button type="button" onClick={onClose} className="h-11 px-2 text-base font-medium text-[#175cd3]">
          Close
        </button>
      </div>
      <div className="flex flex-col gap-3 px-4 py-3">
        <p className="text-base leading-snug text-[#1c2430]">{headline}</p>
        {alert ? <p className="text-base leading-snug text-[#475467]">{where}</p> : null}
        {band ? <p className="text-sm text-[#667085]">{band}</p> : null}
        <p className="text-sm text-[#667085]">{jobRunning ? 'A job is running.' : 'No job is running.'}</p>
        <p className="font-mono text-sm text-[#667085]">{readAt ? `Last read ${readAt}` : 'No read time stored.'}</p>
      </div>
    </div>
  );
  if (!frame) return panel;
  return createPortal(panel, frame);
}
