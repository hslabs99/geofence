'use client';

import { useEffect, useRef, useState } from 'react';
import { usePathname } from 'next/navigation';
import { useDriverNavOptional } from '@/components/driver/driver-nav';
import { nzClockLabel, useLocationAge } from '@/components/driver/useLocationAge';
import { GEODATA_USER_STORAGE_KEY } from '@/contexts/ViewModeContext';
import { DriverPlaceBadge, DriverPlacePanel, useDriverPlaceWatch } from '@/components/driver/DriverPlaceBadge';
import GateSpeechPlayer from '@/components/driver/GateSpeechPlayer';
import { driverReadRemainSec, driverReadWaitMs } from '@/lib/driver-read-schedule';
import type { DriverPlace } from '@/lib/driver-place';

type Row = {
  id: number;
  truck_id: string | null;
  imei?: string | null;
  location: string | null;
  gpstime?: string | null;
  gpstime_nz: string | null;
  polltime: string | null;
  coordinates: string | null;
  fencename: string | null;
  softfencename: string | null;
  battery?: string | null;
};

type Status = {
  running: boolean;
  intervalSeconds: number;
  serverNowMs?: number;
  nextReadAtMs?: number | null;
  driverAppPollSeconds?: number;
  lastPolltime: string | null;
  truckId: string | null;
  imei?: string | null;
  battery?: string | null;
  deviceName?: string | null;
  deviceNote?: string | null;
  truck: Row | null;
  latest: Row | null;
  place?: DriverPlace | null;
  jobRunning?: boolean;
  wineryLeave?: { name: string; at: string } | null;
  error?: string;
};

type PhoneLogin = { email: string; name: string; truck: string };

function field(label: string, value: string | null | undefined) {
  return (
    <p className="mt-1 text-sm">
      <span className="font-medium opacity-70">{label} </span>
      {value?.trim() || '—'}
    </p>
  );
}

function RowCard({ title, row, empty, hideTimes = false }: { title: string; row: Row | null; empty: string; hideTimes?: boolean }) {
  const gpsAge = useLocationAge(row?.gpstime_nz);
  return (
    <div className="rounded-xl bg-white/80 px-3 py-2 text-[#1c2430]">
      <p className="text-xs font-semibold uppercase tracking-wide text-[#667085]">{title}</p>
      {row ? (
        <>
          <p className="mt-1 text-base font-semibold">{row.truck_id || '—'}</p>
          {row.imei ? field('IMEI', row.imei) : null}
          {row.battery ? field('Battery', row.battery) : null}
          {hideTimes ? null : field('Fetched', row.polltime ? `${row.polltime}` : null)}
          {hideTimes ? null : field('GPS', row.gpstime_nz ? `${row.gpstime_nz} NZ${gpsAge != null ? ` (${gpsAge}s)` : ''}` : row.gpstime || null)}
          {field('Where', row.location)}
          {field('Coordinates', row.coordinates)}
          {field('Fence', row.fencename)}
          {field('Soft fence', row.softfencename)}
        </>
      ) : (
        <p className="mt-1 text-sm text-[#667085]">{empty}</p>
      )}
    </div>
  );
}

function reading(status: Status | null): string {
  if (!status) return 'Checking the location service.';
  if (status.deviceNote) return status.deviceNote;
  if (!status.running) return 'The location service is stopped.';
  if (!status.truck) return 'The service is running. This login has no stored reading.';
  if (status.latest && status.truck.polltime && status.truck.polltime === status.latest.polltime) {
    return 'This device was in the latest poll.';
  }
  return 'A newer poll has a row for another device. This device was not in that poll.';
}

export default function LocationServiceStatus({
  variant,
  inline = false,
  align = 'end',
  look = 'meter',
}: {
  variant: 'phone' | 'staff';
  inline?: boolean;
  align?: 'start' | 'end';
  /** Queue is the small GPS caption and draining bar on the job list. */
  look?: 'meter' | 'queue';
}) {
  const routePath = usePathname();
  const driverNav = useDriverNavOptional();
  const pathname = driverNav?.pathname ?? routePath;
  const [status, setStatus] = useState<Status | null>(null);
  const [open, setOpen] = useState(false);
  const [login, setLogin] = useState<PhoneLogin>({ email: '', name: '', truck: '' });
  const [receivedAt, setReceivedAt] = useState<number | null>(null);
  const [now, setNow] = useState(() => Date.now());
  const fillRef = useRef(0);
  const gpsStamp =
    variant === 'phone'
      ? status?.truck?.gpstime_nz || status?.truck?.gpstime || null
      : status?.truck?.gpstime_nz || status?.latest?.gpstime_nz || null;

  const onJob = /^\/driver\/job\//.test(pathname);
  const onJobsList = pathname === '/driver/home';
  const inDriverApp = pathname === '/driver' || pathname.startsWith('/driver/');
  const signedOut = variant === 'phone' && (pathname === '/driver' || pathname === '/driver/install');
  const pageShowsOwnMeter = onJob || onJobsList || pathname === '/driver/gps';
  const concealed = variant === 'phone' && !inline && pageShowsOwnMeter;
  const idle = signedOut;
  const speakLeave = variant === 'phone' && !inline && inDriverApp && !signedOut;

  useEffect(() => {
    if (idle) return;
    let cancelled = false;
    async function resolveTruck() {
      if (variant !== 'phone') {
        if (!cancelled) setLogin({ email: '', name: '', truck: '' });
        return;
      }
      let email = driverNav?.email?.trim() || '';
      let name = driverNav?.driverName?.trim() || '';
      let truck = driverNav?.truckRego?.trim() || '';
      try {
        const raw = localStorage.getItem(GEODATA_USER_STORAGE_KEY);
        const user = raw
          ? (JSON.parse(raw) as { email?: string; driverName?: string; truckRego?: string })
          : null;
        email = email || (typeof user?.email === 'string' ? user.email.trim() : '');
        name = name || (typeof user?.driverName === 'string' ? user.driverName.trim() : '');
        truck = truck || (typeof user?.truckRego === 'string' ? user.truckRego.trim() : '');
      } catch {
        /* the nav identity still stands */
      }
      if (!cancelled) setLogin({ email, name, truck });
    }
    void resolveTruck();
    return () => {
      cancelled = true;
    };
  }, [driverNav?.driverName, driverNav?.email, driverNav?.truckRego, idle, variant]);

  useEffect(() => {
    if (idle) return;
    let cancelled = false;
    let timer: ReturnType<typeof setTimeout> | null = null;

    async function load() {
      try {
        const params = new URLSearchParams();
        if (login.email) params.set('email', login.email);
        if (login.name) params.set('name', login.name);
        if (login.truck) params.set('truck', login.truck);
        const qs = params.toString();
        const query = qs ? `?${qs}` : '';
        const res = await fetch(`/api/current-locations/status${query}`, { cache: 'no-store' });
        const data = (await res.json()) as Status;
        const arrived = Date.now();
        if (!res.ok) throw new Error(data?.error ?? res.statusText);
        if (cancelled) return;
        setStatus(data);
        setReceivedAt(arrived);
        if (variant === 'phone') timer = setTimeout(() => void load(), driverReadWaitMs(data, arrived));
      } catch {
        if (cancelled) return;
        setStatus(null);
        if (variant === 'phone') timer = setTimeout(() => void load(), 10_000);
      }
    }

    void load();
    if (variant === 'phone') {
      return () => {
        cancelled = true;
        if (timer) clearTimeout(timer);
      };
    }
    const id = setInterval(() => void load(), 10_000);
    return () => {
      cancelled = true;
      clearInterval(id);
      if (timer) clearTimeout(timer);
    };
  }, [idle, login.email, login.name, login.truck, variant]);

  useEffect(() => {
    if (idle || concealed || variant !== 'phone') return;
    const id = setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(id);
  }, [concealed, idle, variant]);

  const who = (login.email || login.name || login.truck).trim();
  const placeWatch = useDriverPlaceWatch({
    enabled: variant === 'phone' && !idle,
    who,
    place: status?.place ?? null,
    jobRunning: status?.jobRunning === true,
    wineryLeave: status?.jobRunning ? null : (status?.wineryLeave ?? null),
    speak: speakLeave,
  });
  const readAt = status?.truck?.gpstime_nz || status?.truck?.gpstime || null;

  if (idle) return null;

  const leaveSpeech = speakLeave && placeWatch.failStart > 0 ? (
    <GateSpeechPlayer key={placeWatch.failStart} speechKey="red-fail-start" />
  ) : null;
  const placePanel = placeWatch.open ? (
    <DriverPlacePanel
      place={status?.place ?? null}
      alert={placeWatch.alert}
      jobRunning={status?.jobRunning === true}
      readAt={readAt}
      onClose={() => placeWatch.setOpen(false)}
    />
  ) : null;

  const running = status?.running === true;
  const label = variant === 'phone' ? (running ? 'GPS polling' : 'GPS stopped') : running ? 'Service running' : 'Service stopped';
  const dot = running ? 'bg-[#12b76a]' : 'bg-[#f04438]';
  const remainSec = variant === 'phone' ? driverReadRemainSec(status, receivedAt ?? now, now) : null;
  const intervalSeconds = Math.max(5, status?.intervalSeconds ?? 30);
  const fill = remainSec == null ? 0 : Math.max(0, Math.min(1, remainSec / intervalSeconds));
  const clockNow = nzClockLabel(new Date(now));
  const gpsClock = gpsStamp?.match(/(\d{2}:\d{2}:\d{2})/)?.[1] ?? null;
  const gpsLabel = gpsClock ?? (status ? 'no read' : '—');
  const deviceTitle = [
    status?.imei ? `IMEI ${status.imei}` : null,
    status?.deviceName ? status.deviceName : null,
    status?.battery ? `Battery ${status.battery}` : null,
    gpsStamp,
    status?.deviceNote,
  ]
    .filter(Boolean)
    .join(' · ');
  const countLabel = remainSec == null ? '—' : String(remainSec);

  const alignStart = align === 'start';
  const draining = fill <= fillRef.current;
  fillRef.current = fill;
  const button =
    variant === 'phone' && look === 'queue' ? (
      <div className="flex max-w-[46%] shrink-0 flex-col items-end gap-1">
        <div className="flex w-28 flex-col gap-1">
        <p className="text-right font-mono text-[11px] leading-none tabular-nums text-ink" title={deviceTitle || undefined}>
          <span className="text-muted">GPS </span>
          {gpsLabel}
        </p>
        {status?.battery ? (
          <p className="text-right text-[11px] leading-none text-muted" title={deviceTitle || undefined}>
            {status.battery}
          </p>
        ) : null}
        <button
          type="button"
          onClick={() => setOpen(true)}
          title={deviceTitle || (running ? 'GPS polling' : 'GPS polling is stopped')}
          aria-label={gpsClock ? `GPS ${gpsClock}` : 'No GPS reading for this device'}
          className="w-full rounded-full focus-visible:outline focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-brand"
        >
          <span
            role="progressbar"
            aria-label="Time until next GPS refresh"
            aria-valuemin={0}
            aria-valuemax={intervalSeconds}
            aria-valuenow={remainSec ?? 0}
            aria-valuetext={remainSec == null ? 'GPS polling is stopped' : `${remainSec} seconds`}
            className="relative block h-1.5 overflow-hidden rounded-full bg-line"
          >
            <span
              className={`absolute inset-y-0 left-0 rounded-full ${running ? 'bg-[#1f9d55]' : 'bg-[#f04438]'} ${draining ? 'transition-[width] duration-1000 ease-linear' : ''}`}
              style={{ width: `${fill * 100}%` }}
            />
          </span>
        </button>
        </div>
        <DriverPlaceBadge
          place={status?.place ?? null}
          flashing={placeWatch.flashing}
          alignEnd
          onClick={placeWatch.openDetail}
        />
      </div>
    ) : variant === 'phone' ? (
      <div className={`flex max-w-[46%] shrink-0 flex-col gap-1 ${alignStart ? 'items-start' : 'items-end'}`}>
        <div className="flex w-[5.5rem] flex-col">
        <button
          type="button"
          onClick={() => setOpen(true)}
          title={
            running
              ? `Next location check in ${countLabel}s. TrackSolid fetches every ${intervalSeconds}s. This check is 3 seconds after each fetch.`
              : 'GPS polling is stopped'
          }
          aria-label={running ? `Next location check in ${countLabel} seconds` : 'GPS stopped'}
          className={`flex w-full flex-col ${alignStart ? 'items-start' : 'items-end'}`}
        >
          <span className="text-base font-semibold tabular-nums leading-none text-[#1c2430]">
            {remainSec == null ? countLabel : `${countLabel}s`}
          </span>
          <span className="relative mt-1 h-[0.45rem] w-full overflow-hidden bg-[#e4e7ec]">
            {running ? (
              <span className="absolute inset-y-0 right-0 bg-[#12b76a]" style={{ width: `${fill * 100}%` }} />
            ) : (
              <span className="absolute inset-0 bg-[#f04438]" />
            )}
          </span>
        </button>
        <p className="mt-1 text-[11px] font-semibold tabular-nums leading-none text-[#1c2430]">{clockNow}</p>
        <p className="mt-0.5 text-[11px] font-medium tabular-nums leading-none text-[#667085]" title={deviceTitle || undefined}>
          ({gpsLabel})
        </p>
        </div>
        <DriverPlaceBadge
          place={status?.place ?? null}
          flashing={placeWatch.flashing}
          alignEnd={!alignStart}
          onClick={placeWatch.openDetail}
        />
      </div>
    ) : (
      <button
        type="button"
        onClick={() => setOpen((value) => !value)}
        className="flex w-full items-center gap-2 rounded px-2 py-1.5 text-left text-xs font-medium text-zinc-700 hover:bg-zinc-100 dark:text-zinc-200 dark:hover:bg-zinc-800"
      >
        <span className={`h-2.5 w-2.5 shrink-0 rounded-full ${dot}`} />
        {label}
      </button>
    );

  const panel = open ? (
    <div
      className={
        variant === 'phone'
          ? 'absolute inset-0 z-40 flex flex-col bg-[#f4f7f8]'
          : 'absolute bottom-12 left-2 right-2 z-40 rounded-lg border border-zinc-200 bg-white p-3 shadow-lg dark:border-zinc-700 dark:bg-zinc-900'
      }
    >
      <div className={variant === 'phone' ? 'flex items-center justify-between px-4 pt-[max(0.75rem,env(safe-area-inset-top))]' : 'flex items-center justify-between'}>
        <p className={variant === 'phone' ? 'text-lg font-semibold text-[#1c2430]' : 'text-sm font-semibold text-zinc-900 dark:text-zinc-100'}>
          {label}
        </p>
        <button
          type="button"
          onClick={() => setOpen(false)}
          className={variant === 'phone' ? 'h-11 px-2 text-base font-medium text-[#175cd3]' : 'text-xs font-medium text-zinc-500'}
        >
          Close
        </button>
      </div>
      <div className={variant === 'phone' ? 'flex flex-col gap-3 px-4 py-3' : 'mt-2 flex flex-col gap-2 text-sm text-zinc-700 dark:text-zinc-200'}>
        <p className={variant === 'phone' ? 'text-sm text-[#475467]' : ''}>{reading(status)}</p>
        <p className={variant === 'phone' ? 'text-sm text-[#475467]' : 'text-xs text-zinc-500'}>
          {status?.lastPolltime ? `Last poll ${status.lastPolltime}` : 'No poll yet'}
          {variant === 'phone'
            ? ` · every ${intervalSeconds} sec, 3 sec after each TrackSolid fetch`
            : status
              ? ` · every ${status.intervalSeconds} sec`
              : ''}
        </p>
        {variant === 'phone' && (
          <RowCard
            title={status?.imei ? `This device · ${status.imei}` : 'This device'}
            row={status?.truck ?? null}
            empty={status?.imei ? 'No location row for this IMEI.' : 'No IMEI is stored on this login.'}
          />
        )}
        <RowCard
          title="Any truck"
          row={status?.latest ?? null}
          empty="No location rows yet."
          hideTimes={variant === 'phone'}
        />
      </div>
    </div>
  ) : null;

  if (variant === 'phone') {
    return (
      <>
        {leaveSpeech}
        {concealed ? null : (
          <>
            {inline ? button : <div className="flex justify-end px-3 pt-[max(0.4rem,env(safe-area-inset-top))]">{button}</div>}
            {panel}
            {placePanel}
          </>
        )}
      </>
    );
  }

  return (
    <div className="relative mb-2">
      {button}
      {panel}
    </div>
  );
}
