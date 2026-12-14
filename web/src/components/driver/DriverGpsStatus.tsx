'use client';

import { useCallback, useEffect, useState } from 'react';
import { useSearchParams } from 'next/navigation';
import { useDriverNav } from '@/components/driver/driver-nav';
import { whereText, type DriverPlace } from '@/lib/driver-place';

type Device = {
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
  vworkWorker: string | null;
  note: string | null;
};

type ServiceRow = {
  id: 'locations' | 'vwork' | 'gates' | 'alerts';
  name: string;
  running: boolean;
  detail: string | null;
  everySeconds: number;
  lastAt: string | null;
  deviceCount: number | null;
};

type Picture = {
  device: Device;
  place?: DriverPlace | null;
  services: ServiceRow[];
  queryNote?: string | null;
  error?: string;
};

function ageLabel(seconds: number): string {
  const span = Math.max(0, Math.round(seconds));
  if (span < 60) return `${span} second${span === 1 ? '' : 's'} ago`;
  const minutes = Math.round(span / 60);
  if (minutes < 60) return `${minutes} minute${minutes === 1 ? '' : 's'} ago`;
  const hours = Math.round(minutes / 60);
  return `${hours} hour${hours === 1 ? '' : 's'} ago`;
}

function returnLabel(fromJob: boolean, jobName: string): string {
  if (!fromJob) return 'Return to Job Queue';
  if (!jobName) return 'Return to Job';
  if (/^job\b/i.test(jobName)) return `Return to ${jobName}`;
  return `Return to Job ${jobName}`;
}

function mapHref(coordinates: string | null | undefined): string | null {
  const match = coordinates?.trim().match(/^(-?\d+(?:\.\d+)?)\s*,\s*(-?\d+(?:\.\d+)?)$/);
  if (!match) return null;
  return `https://www.google.com/maps?q=${match[1]},${match[2]}`;
}

function fact(label: string, value: string | null | undefined, mono = false) {
  return (
    <div key={label} className="flex items-baseline justify-between gap-4 border-b border-[#e4e7ec] py-2.5 last:border-b-0">
      <span className="shrink-0 text-sm text-[#667085]">{label}</span>
      <span className={`min-w-0 break-all text-right text-sm font-medium text-[#1c2430] ${mono ? 'font-mono' : ''}`}>
        {value?.trim() || '—'}
      </span>
    </div>
  );
}

export default function DriverGpsStatus() {
  const nav = useDriverNav();
  const routeSearch = useSearchParams();
  const origin = new URLSearchParams(nav.search || routeSearch.toString());
  const fromJob = origin.get('from') === 'job';
  const jobName = origin.get('job')?.trim() || '';
  const jobKey = origin.get('id')?.trim() || '';
  const backLabel = returnLabel(fromJob, jobName || jobKey);
  const [picture, setPicture] = useState<Picture | null>(null);
  const [loading, setLoading] = useState(true);
  const [busy, setBusy] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);

  const leave = useCallback(() => {
    if (fromJob && jobKey) nav.push(`/job/${encodeURIComponent(jobKey)}`);
    else nav.push('/home');
  }, [fromJob, jobKey, nav]);

  const query = useCallback(() => {
    const params = new URLSearchParams();
    if (nav.email) params.set('email', nav.email);
    if (nav.driverName) params.set('name', nav.driverName);
    if (nav.truckRego) params.set('truck', nav.truckRego);
    if (jobKey) params.set('job', jobKey);
    const qs = params.toString();
    return qs ? `?${qs}` : '';
  }, [jobKey, nav.driverName, nav.email, nav.truckRego]);

  const load = useCallback(async () => {
    const res = await fetch(`/api/driver-gps/status${query()}`, { cache: 'no-store' });
    const data = (await res.json()) as Picture;
    if (!res.ok) throw new Error(data.error ?? res.statusText);
    setPicture(data);
    setError(null);
  }, [query]);

  useEffect(() => {
    let cancelled = false;
    let timer: ReturnType<typeof setTimeout> | null = null;

    async function run(first: boolean) {
      if (first) setLoading(true);
      try {
        await load();
        if (!cancelled) setError(null);
      } catch (err) {
        if (!cancelled) setError(err instanceof Error ? err.message : String(err));
      } finally {
        if (!cancelled && first) setLoading(false);
      }
      if (!cancelled) timer = setTimeout(() => void run(false), 10_000);
    }

    void run(true);
    return () => {
      cancelled = true;
      if (timer) clearTimeout(timer);
    };
  }, [load]);

  async function act(action: string, service?: string) {
    const key = service ? `${action}:${service}` : action;
    setBusy(key);
    setError(null);
    try {
      const res = await fetch(`/api/driver-gps/status${query()}`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ action, service }),
      });
      const data = (await res.json()) as Picture;
      if (!res.ok) throw new Error(data.error ?? res.statusText);
      setPicture(data);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(null);
    }
  }

  const device = picture?.device ?? null;
  const age = device?.ageSeconds != null ? ageLabel(device.ageSeconds) : null;
  const fetched = device?.polltime?.trim() || null;
  const readAt = device?.gpstimeNz?.trim() || device?.gpstime?.trim() || null;
  const readLine = !device
    ? loading
      ? 'Checking the stored reading.'
      : '—'
    : device.found
      ? device.fresh
        ? `This is the latest GPS time for this IMEI.${fetched ? ` Fetched ${fetched}.` : ''}`
        : device.ageSeconds == null
          ? 'This is the latest stored GPS time for this IMEI. Its age is not known yet.'
          : `The latest GPS time for this IMEI is ${readAt || 'stored'}, ${age}.${fetched ? ` The tracker was fetched ${fetched}.` : ''}`
      : 'There is no stored read for this IMEI.';
  const place = picture?.place ?? null;
  const where = place ? whereText(place) : device?.location?.trim() || null;
  const address = place && device?.location?.trim() && device.location.trim() !== where ? device.location.trim() : null;
  const map = mapHref(device?.coordinates);

  return (
    <div className="flex min-h-0 flex-1 flex-col overflow-y-auto px-5 pb-[max(1.5rem,env(safe-area-inset-bottom))] pt-[max(0.75rem,env(safe-area-inset-top))]">
      <button type="button" onClick={leave} className="self-start text-base font-medium text-[#175cd3]">
        {backLabel}
      </button>
      <p className="mt-3 text-sm font-semibold uppercase tracking-[0.18em] text-[#1f9d55]">Driver</p>
      <h1 className="mt-1 text-3xl font-semibold tracking-tight text-[#1c2430]">GPS status</h1>
      {error ? <p className="mt-3 text-base text-[#b42318]">{error}</p> : null}
      {picture?.queryNote ? <p className="mt-3 text-base text-[#1c2430]">{picture.queryNote}</p> : null}

      <div className="mt-4 rounded-2xl bg-white px-4">
        {fact('Driver', device?.driverName || nav.driverName)}
        {fact('VWork truck worker', device?.vworkWorker)}
        {fact('IMEI', device?.imei, true)}
      </div>

      <h2 className="mt-8 text-lg font-semibold text-[#1c2430]">GPS data</h2>
      <p className="mt-2 text-base leading-snug text-[#1c2430]">{readLine}</p>
      <div className="mt-3 rounded-2xl bg-white px-4">
        {fact('Read at', readAt, true)}
        {fact('Device GPS time', device?.gpstime, true)}
        {fact('Fetched', device?.polltime, true)}
        {fact('Battery', device?.battery)}
        <div className={`flex items-start justify-between gap-4 py-2.5 ${device?.deviceName && device.deviceName !== device.vworkWorker ? 'border-b border-[#e4e7ec]' : ''}`}>
          <span className="shrink-0 text-sm text-[#667085]">Where</span>
          <span className="min-w-0 text-right text-sm font-medium text-[#1c2430]">
            <span className="block break-words">{where || '—'}</span>
            {address ? <span className="mt-0.5 block break-words text-[#667085]">{address}</span> : null}
            {map ? (
              <a href={map} target="_blank" rel="noopener noreferrer" className="mt-0.5 inline-block font-semibold text-[#175cd3]">
                Map
              </a>
            ) : null}
          </span>
        </div>
        {device?.deviceName && device.deviceName !== device.vworkWorker ? fact('Device name', device.deviceName) : null}
      </div>
      {device?.note?.trim() ? <p className="mt-3 text-sm leading-snug text-[#667085]">{device.note}</p> : null}

      <div className="mt-6 flex flex-col gap-3">
        <button
          type="button"
          disabled={busy != null}
          onClick={() => void act('read')}
          className="h-14 w-full rounded-2xl bg-[#1f9d55] text-lg font-semibold text-white disabled:opacity-60"
        >
          {busy === 'read' ? 'Reading…' : 'Read GPS now'}
        </button>
        <button
          type="button"
          disabled={busy != null}
          onClick={() => void act('refresh-devices')}
          className="h-14 w-full rounded-2xl border border-[#d0d5dd] bg-white text-lg font-semibold text-[#1c2430] disabled:opacity-60"
        >
          {busy === 'refresh-devices' ? 'Refreshing…' : 'Refresh device list'}
        </button>
        <button
          type="button"
          disabled={busy != null}
          onClick={() => void act('start-all')}
          className="h-14 w-full rounded-2xl border border-[#d0d5dd] bg-white text-lg font-semibold text-[#1c2430] disabled:opacity-60"
        >
          {busy === 'start-all' ? 'Starting…' : 'Start stopped services'}
        </button>
      </div>

      <h2 className="mt-8 text-lg font-semibold text-[#1c2430]">Services</h2>
      <ul className="mt-3 flex flex-col gap-3">
        {(picture?.services ?? []).map((service) => {
          const startKey = `start:${service.id}`;
          const stopKey = `stop:${service.id}`;
          return (
            <li key={service.id} className="rounded-2xl bg-white px-4 py-3">
              <div className="flex items-center justify-between gap-3">
                <p className="text-base font-medium text-[#1c2430]">{service.name}</p>
                <p className={service.running ? 'text-sm font-semibold text-[#1f9d55]' : 'text-sm font-semibold text-[#b54708]'}>
                  {service.running ? 'Running' : 'Stopped'}
                </p>
              </div>
              <p className="mt-1 text-sm leading-snug text-[#667085]">
                {service.detail || (service.lastAt ? `Last run ${service.lastAt}` : `Every ${service.everySeconds} seconds`)}
                {service.deviceCount != null ? ` · ${service.deviceCount} devices` : ''}
              </p>
              <div className="mt-3 flex gap-2">
                <button
                  type="button"
                  disabled={busy != null || service.running}
                  onClick={() => void act('start', service.id)}
                  className="h-11 flex-1 rounded-xl bg-[#1f9d55] text-base font-semibold text-white disabled:opacity-50"
                >
                  {busy === startKey ? 'Starting…' : 'Start'}
                </button>
                <button
                  type="button"
                  disabled={busy != null || !service.running}
                  onClick={() => void act('stop', service.id)}
                  className="h-11 flex-1 rounded-xl border border-[#d0d5dd] bg-white text-base font-semibold text-[#1c2430] disabled:opacity-50"
                >
                  {busy === stopKey ? 'Stopping…' : 'Stop'}
                </button>
              </div>
            </li>
          );
        })}
      </ul>

      <button
        type="button"
        onClick={leave}
        className="mt-8 h-14 w-full rounded-2xl border border-[#d0d5dd] bg-white text-lg font-semibold text-[#1c2430]"
      >
        {backLabel}
      </button>
    </div>
  );
}
