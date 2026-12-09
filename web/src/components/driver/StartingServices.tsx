'use client';

import { useEffect, useLayoutEffect, useRef, useState } from 'react';
import { usePathname } from 'next/navigation';
import { GEODATA_USER_STORAGE_KEY } from '@/contexts/ViewModeContext';
import { DRIVER_GPS_GATE_KEY, useDriverNav } from '@/components/driver/driver-nav';

type ServiceRow = { name: string; running: boolean };

type Phase = 'pending' | 'checking' | 'starting' | 'gps' | 'ready' | 'error';

type GpsStatus = 'checking' | 'fresh' | 'stale' | 'missing' | 'error';

type GpsResult = {
  found: boolean;
  fresh: boolean;
  ageSeconds: number | null;
  gpstime: string | null;
  gpstimeNz: string | null;
  polltime: string | null;
  truckId: string | null;
  location: string | null;
  coordinates: string | null;
  fence: string | null;
  softFence: string | null;
  battery: string | null;
  imei: string | null;
  deviceName: string | null;
  driverName: string | null;
  email: string | null;
  truckRego: string | null;
  note: string | null;
};

type DriverSession = { email: string; name: string; truck: string };

function readDriverSession(): DriverSession | null {
  try {
    const raw = localStorage.getItem(GEODATA_USER_STORAGE_KEY);
    const user = raw
      ? (JSON.parse(raw) as { userType?: string; email?: string; driverName?: string; truckRego?: string })
      : null;
    if (user?.userType !== 'Driver') return null;
    return {
      email: user.email?.trim() ?? '',
      name: user.driverName?.trim() ?? '',
      truck: user.truckRego?.trim() ?? '',
    };
  } catch {
    return null;
  }
}

function driverGateKey(session: DriverSession): string {
  return (session.email || session.name).trim().toLowerCase();
}

function gpsGatePassed(session: DriverSession): boolean {
  const key = driverGateKey(session);
  if (!key) return false;
  try {
    return sessionStorage.getItem(DRIVER_GPS_GATE_KEY) === key;
  } catch {
    return false;
  }
}

function markGpsGate(session: DriverSession): void {
  const key = driverGateKey(session);
  if (!key) return;
  try {
    sessionStorage.setItem(DRIVER_GPS_GATE_KEY, key);
  } catch {
    /* this visit still continues; the next visit checks again */
  }
}

function clearGpsGate(): void {
  try {
    sessionStorage.removeItem(DRIVER_GPS_GATE_KEY);
  } catch {
    /* ignore */
  }
}

function ageLabel(seconds: number): string {
  const span = Math.max(0, Math.round(seconds));
  if (span < 60) return `${span} second${span === 1 ? '' : 's'} ago`;
  const minutes = Math.round(span / 60);
  if (minutes < 60) return `${minutes} minute${minutes === 1 ? '' : 's'} ago`;
  const hours = Math.round(minutes / 60);
  return `${hours} hour${hours === 1 ? '' : 's'} ago`;
}

function gpsClock(stamp: string | null): string | null {
  const match = stamp?.match(/(\d{2}:\d{2}:\d{2})/);
  return match?.[1] ?? null;
}

/** Shows service and GPS status after sign-in. The driver can always open the job queue from here. */
function fact(label: string, value: string | null | undefined, mono = false) {
  return (
    <div className="flex items-baseline justify-between gap-4 border-b border-[#e4e7ec] py-2.5">
      <span className="shrink-0 text-sm text-[#667085]">{label}</span>
      <span className={`min-w-0 text-right text-sm font-medium text-[#1c2430] ${mono ? 'font-mono' : ''}`}>
        {value?.trim() || '—'}
      </span>
    </div>
  );
}

export default function StartingServices({ children }: { children: React.ReactNode }) {
  const nav = useDriverNav();
  const pathname = usePathname() || '/driver';
  const onLogin = pathname === '/driver';
  const onInstall = pathname === '/driver/install';
  const [signedIn, setSignedIn] = useState(false);
  const [phase, setPhase] = useState<Phase>('pending');
  const [services, setServices] = useState<ServiceRow[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [attempt, setAttempt] = useState(0);
  const [gpsStatus, setGpsStatus] = useState<GpsStatus>('checking');
  const [gps, setGps] = useState<GpsResult | null>(null);
  const skipped = useRef(false);

  function goToQueue() {
    skipped.current = true;
    markGpsGate(readDriverSession() ?? { email: '', name: '', truck: '' });
    setPhase('ready');
  }

  useLayoutEffect(() => {
    if (onInstall) return;
    if (onLogin) {
      setSignedIn(false);
      clearGpsGate();
      return;
    }
    const session = readDriverSession();
    setSignedIn(session != null);
    if (session && gpsGatePassed(session)) setPhase('ready');
  }, [onInstall, onLogin]);

  useEffect(() => {
    if (onLogin || onInstall || !signedIn) return;
    const session = readDriverSession();
    if (!session) return;
    const driver = session;
    if (gpsGatePassed(driver)) {
      setPhase('ready');
      return;
    }
    skipped.current = false;
    let cancelled = false;
    function stillHere(): boolean {
      return !cancelled && !skipped.current;
    }

    async function checkGps() {
      setPhase('gps');
      setGpsStatus('checking');
      setGps(null);
      setError(null);
      const params = new URLSearchParams();
      if (driver.email) params.set('email', driver.email);
      if (driver.name) params.set('name', driver.name);
      if (driver.truck) params.set('truck', driver.truck);
      const res = await fetch(`/api/driver-gps/freshness?${params.toString()}`, { cache: 'no-store' });
      const data = (await res.json()) as GpsResult & { error?: string };
      if (!res.ok) throw new Error(data.error ?? res.statusText);
      if (!stillHere()) return;
      setGps(data);
      if (!stillHere()) return;
      if (data.fresh) {
        setGpsStatus('fresh');
        await new Promise((resolve) => setTimeout(resolve, 1200));
        if (!stillHere()) return;
        markGpsGate(driver);
        setPhase('ready');
        return;
      }
      if (!stillHere()) return;
      setGpsStatus(data.found ? 'stale' : 'missing');
    }

    async function run() {
      setPhase('checking');
      setError(null);
      try {
        const first = await fetch('/api/driver-services/ensure', { cache: 'no-store' });
        const status = (await first.json()) as { error?: string; services?: ServiceRow[] };
        if (!first.ok) throw new Error(status.error ?? first.statusText);
        const rows = status.services ?? [];
        if (!stillHere()) return;
        if (!(rows.length > 0 && rows.every((row) => row.running))) {
          setServices(rows);
          setPhase('starting');
          const res = await fetch('/api/driver-services/ensure', { method: 'POST', cache: 'no-store' });
          const started = (await res.json()) as { error?: string; services?: ServiceRow[]; errors?: string[] };
          if (!res.ok) throw new Error(started.error ?? res.statusText);
          if (!stillHere()) return;
          const next = started.services ?? [];
          setServices(next);
          const problems = (started.errors ?? []).filter(Boolean);
          if (problems.length > 0 || next.some((row) => !row.running)) {
            setError(problems.join(' ') || 'A service did not start.');
            setPhase('error');
            return;
          }
          await new Promise((resolve) => setTimeout(resolve, 900));
          if (!stillHere()) return;
        }
        await checkGps();
      } catch (err) {
        if (!stillHere()) return;
        setError(err instanceof Error ? err.message : String(err));
        setPhase((current) => (current === 'gps' ? 'gps' : 'error'));
        setGpsStatus('error');
      }
    }
    void run();
    return () => {
      cancelled = true;
    };
  }, [attempt, onInstall, onLogin, signedIn]);

  if (onLogin || onInstall || !signedIn || phase === 'ready') return <>{children}</>;

  if (phase === 'gps') {
    const clock = gpsClock(gps?.gpstimeNz ?? gps?.gpstime ?? null);
    const age = gps?.ageSeconds != null ? ageLabel(gps.ageSeconds) : null;
    const title =
      gpsStatus === 'checking'
        ? 'Checking the device'
        : gpsStatus === 'fresh'
          ? 'Device is reading'
          : gpsStatus === 'missing'
            ? gps?.imei
              ? 'This IMEI is not reading'
              : 'No IMEI on this login'
            : gpsStatus === 'error'
              ? 'Device check did not finish'
              : 'Last reading is old';
    const detail =
      gps?.note?.trim() ||
      (gpsStatus === 'checking'
        ? 'Pause here while the IMEI on this truck login is matched to a stored reading.'
        : gpsStatus === 'fresh'
          ? `Last GPS ${clock ?? 'just now'}${age ? `, ${age}` : ''}. Opening the job queue.`
          : gpsStatus === 'error'
            ? 'The device reading could not be loaded. Try again, or go on to the job queue.'
            : 'The login IMEI has no current reading.');
    const reading =
      gpsStatus === 'checking' ? 'Checking' : gps?.found ? (gps.fresh ? 'Yes, current' : 'Yes, stored') : 'No';

    return (
      <div className="flex min-h-0 flex-1 flex-col overflow-y-auto px-5 pb-[max(1.5rem,env(safe-area-inset-bottom))] pt-[max(2.5rem,env(safe-area-inset-top))]">
        <p className="text-sm font-semibold uppercase tracking-[0.18em] text-[#1f9d55]">Driver</p>
        <h1 className="mt-2 text-3xl font-semibold tracking-tight text-[#1c2430]">{title}</h1>
        <p className="mt-4 text-base leading-snug text-[#667085]">{detail}</p>
        {gpsStatus === 'error' && error ? <p className="mt-3 text-base text-[#b42318]">{error}</p> : null}
        {gps ? (
          <div className="mt-4 rounded-2xl bg-white px-4">
            {fact('Truck', gps.driverName)}
            {fact('Login', gps.email)}
            {fact('Plate', gps.truckRego)}
            {fact('IMEI', gps.imei, true)}
            {fact('Device', gps.deviceName || gps.truckId)}
            {fact('Reading', reading)}
            {fact('Battery', gps.battery)}
            {fact('Last GPS', gps.gpstime, true)}
            {fact('New Zealand', gps.gpstimeNz ? `${gps.gpstimeNz}${age ? ` · ${age}` : ''}` : null, true)}
            {fact('Fetched', gps.polltime, true)}
            {fact('Where', gps.location)}
            {fact('Coordinates', gps.coordinates, true)}
            {fact('Fence', gps.fence)}
            {fact('Soft fence', gps.softFence)}
          </div>
        ) : null}
        <div className="mt-8 flex flex-col gap-3">
          <button
            type="button"
            onClick={goToQueue}
            className="h-14 w-full rounded-2xl bg-[#1f9d55] text-lg font-semibold text-white"
          >
            Proceed
          </button>
          {gpsStatus !== 'fresh' && (
            <button
              type="button"
              onClick={() => setAttempt((n) => n + 1)}
              className="h-14 w-full rounded-2xl border border-[#d0d5dd] bg-white text-lg font-semibold text-[#1c2430]"
            >
              Try again
            </button>
          )}
          <button type="button" onClick={() => nav.signOut()} className="h-14 w-full text-lg font-semibold text-[#175cd3]">
            Sign out
          </button>
        </div>
      </div>
    );
  }

  const title = phase === 'checking' || phase === 'pending' ? 'Checking services' : phase === 'error' ? 'Services did not start' : 'Starting services';
  const detail =
    phase === 'checking' || phase === 'pending'
      ? 'Pause here while the services are checked.'
      : phase === 'error'
        ? 'These services are still stopped.'
        : 'These services were stopped. Pause here until each one is running.';

  return (
    <div className="flex flex-1 flex-col px-5 pb-[max(1.5rem,env(safe-area-inset-bottom))] pt-[max(2.5rem,env(safe-area-inset-top))]">
      <p className="text-sm font-semibold uppercase tracking-[0.18em] text-[#1f9d55]">Driver</p>
      <h1 className="mt-2 text-3xl font-semibold tracking-tight text-[#1c2430]">{title}</h1>
      <p className="mt-2 text-base leading-snug text-[#667085]">{detail}</p>
      {phase !== 'checking' && phase !== 'pending' && (
        <ul className="mt-8 flex flex-col gap-3">
          {services.map((service) => (
            <li key={service.name} className="flex items-center justify-between gap-3 rounded-2xl bg-white px-4 py-3">
              <span className="text-base font-medium text-[#1c2430]">{service.name}</span>
              <span className={service.running ? 'text-sm font-semibold text-[#1f9d55]' : 'text-sm font-semibold text-[#b54708]'}>
                {service.running ? 'Running' : phase === 'error' ? 'Stopped' : 'Starting'}
              </span>
            </li>
          ))}
        </ul>
      )}
      {error && phase === 'error' && <p className="mt-4 text-base text-[#b42318]">{error}</p>}
      <div className="mt-8 flex flex-col gap-3">
        <button type="button" onClick={goToQueue} className="h-14 w-full rounded-2xl bg-[#1f9d55] text-lg font-semibold text-white">
          Proceed
        </button>
        {phase === 'error' && (
          <button
            type="button"
            onClick={() => setAttempt((n) => n + 1)}
            className="h-14 w-full rounded-2xl border border-[#d0d5dd] bg-white text-lg font-semibold text-[#1c2430]"
          >
            Try again
          </button>
        )}
        <button type="button" onClick={() => nav.signOut()} className="h-14 w-full text-lg font-semibold text-[#175cd3]">
          Sign out
        </button>
      </div>
    </div>
  );
}
