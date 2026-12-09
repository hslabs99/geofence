'use client';

import { useCallback, useEffect, useState } from 'react';

type DriverRow = {
  userid: string;
  email: string;
  firstname: string | null;
  surname: string | null;
  phone: string | null;
  userType: string;
  customer: string | null;
  truckRego: string | null;
  trailerRego: string | null;
  imei: string | null;
  password: string | null;
  lastLogin: string | null;
  queued: number;
  finished: number;
  finishedToday: number;
  finishedYesterday: number;
  finished7: number;
  finished30: number;
  battery: string | null;
};

type ListView = 'data' | 'analytics';

type TruckFix = {
  gpsTime: string | null;
  gpsTimeNz: string | null;
  polltime: string | null;
  location: string | null;
  coordinates: string | null;
  fence: string | null;
  battery: string | null;
};

type DriversResponse = {
  rows?: DriverRow[];
  missing?: number;
  filled?: { driverId: string; imei: string }[];
  stillMissing?: string[];
  tracksolidDevices?: number;
  jobsUpdated?: number;
  summary?: string;
  reported?: number;
  created?: string[];
  syncError?: string | null;
  imeiError?: string | null;
  error?: string;
};

type FormState = {
  truckId: string;
  password: string;
  firstname: string;
  surname: string;
  phone: string;
  customer: string;
  truckRego: string;
  trailerRego: string;
};

const emptyForm = (): FormState => ({
  truckId: '',
  password: '123456',
  firstname: '',
  surname: '',
  phone: '',
  customer: '',
  truckRego: '',
  trailerRego: '',
});

const VIEW_KEY = 'geodata-drivers-list-view';
const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];

function cell(value: string | null | undefined): string {
  const text = value == null ? '' : String(value).trim();
  return text || '—';
}

function nzDayKey(now = new Date()): string {
  const parts = new Intl.DateTimeFormat('en-GB', {
    timeZone: 'Pacific/Auckland',
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
  }).formatToParts(now);
  const pick = (type: Intl.DateTimeFormatPartTypes) => parts.find((part) => part.type === type)?.value ?? '';
  return `${pick('year')}-${pick('month')}-${pick('day')}`;
}

function shiftDayKey(key: string, days: number): string {
  const match = key.match(/^(\d{4})-(\d{2})-(\d{2})$/);
  if (!match) return key;
  const date = new Date(Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3])));
  date.setUTCDate(date.getUTCDate() + days);
  const pad = (n: number) => String(n).padStart(2, '0');
  return `${date.getUTCFullYear()}-${pad(date.getUTCMonth() + 1)}-${pad(date.getUTCDate())}`;
}

/** Shows the stored login clock. The digits are not shifted. */
function loginLabel(stamp: string | null): string {
  const raw = stamp?.trim() ?? '';
  if (!raw) return 'Not yet';
  const match = raw.match(/^(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2})/);
  if (!match) return raw;
  const key = `${match[1]}-${match[2]}-${match[3]}`;
  const time = `${match[4]}:${match[5]}`;
  const today = nzDayKey();
  if (key === today) return `Today · ${time}`;
  if (key === shiftDayKey(today, -1)) return `Yesterday · ${time}`;
  const month = MONTHS[Number(match[2]) - 1];
  const day = Number(match[3]);
  if (!month || !Number.isFinite(day)) return `${key} · ${time}`;
  return `${day} ${month} ${match[1]} · ${time}`;
}

function emailMessage(url: string): string {
  return `Open this link on the truck phone. It adds the app to the home screen. The icon is named Driver.\n\n${url}\n\nThen open it and sign in with the truck ID.`;
}

function EyeIcon() {
  return (
    <svg viewBox="0 0 24 24" className="h-4 w-4" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden="true">
      <path d="M2 12s3.5-7 10-7 10 7 10 7-3.5 7-10 7S2 12 2 12z" />
      <circle cx="12" cy="12" r="3" />
    </svg>
  );
}

function EyeOffIcon() {
  return (
    <svg viewBox="0 0 24 24" className="h-4 w-4" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden="true">
      <path d="M3 3l18 18" />
      <path d="M10.6 10.6a3 3 0 004.2 4.2" />
      <path d="M9.9 5.2A10.8 10.8 0 0112 5c6.5 0 10 7 10 7a18.4 18.4 0 01-3.2 4.2" />
      <path d="M6.1 6.1C3.8 7.8 2 12 2 12s3.5 7 10 7a10.7 10.7 0 004.2-.8" />
    </svg>
  );
}

function BatteryCell({ value }: { value: string | null }) {
  const text = value?.trim() ?? '';
  const percent = text.endsWith('%') ? Number(text.slice(0, -1)) : null;
  const tone =
    percent != null && percent <= 10
      ? 'font-semibold text-red-600 dark:text-red-400'
      : percent != null && percent <= 20
        ? 'font-medium text-amber-700 dark:text-amber-300'
        : 'text-zinc-700 dark:text-zinc-300';
  return <td className={`whitespace-nowrap px-3 py-2 tabular-nums ${text ? tone : 'text-zinc-400'}`}>{text || '—'}</td>;
}

function CountCell({ value, alertZero = false }: { value: number; alertZero?: boolean }) {
  const quiet = alertZero && value === 0;
  return (
    <td
      className={`whitespace-nowrap px-3 py-2 text-right tabular-nums ${
        quiet ? 'font-medium text-amber-700 dark:text-amber-300' : 'text-zinc-700 dark:text-zinc-300'
      }`}
    >
      {value}
    </td>
  );
}

function PasswordCell({ value }: { value: string | null }) {
  const [shown, setShown] = useState(false);
  if (!value) return <span className="text-zinc-400">Not on file</span>;
  return (
    <span className="inline-flex items-center gap-1.5">
      <span className="font-mono tracking-wider">{shown ? value : '••••••'}</span>
      <button
        type="button"
        onClick={() => setShown((open) => !open)}
        aria-label={shown ? 'Hide password' : 'Show password'}
        className="rounded p-0.5 text-zinc-500 hover:bg-zinc-100 hover:text-zinc-800 dark:hover:bg-zinc-800 dark:hover:text-zinc-100"
      >
        {shown ? <EyeOffIcon /> : <EyeIcon />}
      </button>
    </span>
  );
}

export function DriverLookup({ onChange }: { onChange?: (missing: number) => void }) {
  const [rows, setRows] = useState<DriverRow[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [note, setNote] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const [filling, setFilling] = useState(false);
  const [refreshing, setRefreshing] = useState(false);
  const [saving, setSaving] = useState(false);
  const [editing, setEditing] = useState<DriverRow | null>(null);
  const [adding, setAdding] = useState(false);
  const [form, setForm] = useState<FormState>(emptyForm);
  const [formError, setFormError] = useState<string | null>(null);
  const [showPassword, setShowPassword] = useState(false);
  const [view, setView] = useState<ListView>('analytics');
  const [installUrl, setInstallUrl] = useState('');
  const [copied, setCopied] = useState<'link' | 'email' | null>(null);
  const [historyFor, setHistoryFor] = useState<DriverRow | null>(null);
  const [history, setHistory] = useState<string[] | null>(null);
  const [historyTruncated, setHistoryTruncated] = useState(false);
  const [historyError, setHistoryError] = useState<string | null>(null);
  const [placeFor, setPlaceFor] = useState<DriverRow | null>(null);
  const [place, setPlace] = useState<TruckFix | null>(null);
  const [placeLoaded, setPlaceLoaded] = useState(false);
  const [placeError, setPlaceError] = useState<string | null>(null);

  const applyList = useCallback(
    (data: DriversResponse) => {
      setRows(data.rows ?? []);
      onChange?.(data.missing ?? 0);
    },
    [onChange],
  );

  const load = useCallback(() => {
    fetch('/api/driver-jobs/drivers', { cache: 'no-store' })
      .then(async (response) => {
        const data = (await response.json()) as DriversResponse;
        if (!response.ok) throw new Error(data.error ?? response.statusText);
        return data;
      })
      .then((data) => {
        applyList(data);
        setError(null);
      })
      .catch((err) => setError(err instanceof Error ? err.message : String(err)))
      .finally(() => setLoading(false));
  }, [applyList]);

  useEffect(() => {
    load();
  }, [load]);

  useEffect(() => {
    const stored = localStorage.getItem(VIEW_KEY);
    if (stored === 'data' || stored === 'analytics') setView(stored);
    setInstallUrl(`${window.location.origin}/driver/install`);
  }, []);

  function chooseView(next: ListView) {
    setView(next);
    localStorage.setItem(VIEW_KEY, next);
  }

  async function copyText(kind: 'link' | 'email') {
    const url = installUrl || `${window.location.origin}/driver/install`;
    const text = kind === 'email' ? emailMessage(url) : url;
    try {
      await navigator.clipboard.writeText(text);
      setCopied(kind);
      window.setTimeout(() => setCopied((current) => (current === kind ? null : current)), 2000);
    } catch {
      setError('Could not copy. Select the link and copy it.');
    }
  }

  function closeForm() {
    setAdding(false);
    setEditing(null);
    setForm(emptyForm());
    setFormError(null);
    setShowPassword(false);
  }

  function openAdd() {
    setForm(emptyForm());
    setFormError(null);
    setShowPassword(false);
    setEditing(null);
    setAdding(true);
  }

  function openEdit(row: DriverRow) {
    setForm({
      truckId: row.email,
      password: row.password ?? '',
      firstname: row.firstname ?? '',
      surname: row.surname ?? '',
      phone: row.phone ?? '',
      customer: row.customer ?? '',
      truckRego: row.truckRego ?? '',
      trailerRego: row.trailerRego ?? '',
    });
    setFormError(null);
    setShowPassword(false);
    setAdding(false);
    setEditing(row);
  }

  async function refreshLocations() {
    setRefreshing(true);
    setError(null);
    setNote(null);
    try {
      const response = await fetch('/api/driver-jobs/drivers/locations', { method: 'POST' });
      const data = (await response.json()) as DriversResponse;
      if (!response.ok) throw new Error(data.error ?? response.statusText);
      applyList(data);
      const created = data.created ?? [];
      const filled = data.filled?.length ?? 0;
      const reported = data.reported ?? 0;
      const total = data.rows?.length ?? 0;
      const summary = (data.summary ?? '').trim();
      const imported =
        created.length > 0
          ? `Added ${created.join(', ')}.`
          : 'No new trucks. A VWork name is a truck when it starts with a number, a hyphen, then the rest of the name.';
      const imeis = data.imeiError
        ? `IMEI lookup failed: ${data.imeiError}`
        : `Filled ${filled} IMEI${filled === 1 ? '' : 's'}.`;
      const places = data.syncError ? `VWork import failed: ${data.syncError}` : imported;
      setNote(
        `${places} ${imeis} ${summary ? `${summary}. ` : ''}Battery reported for ${reported} of ${total} truck${total === 1 ? '' : 's'}.`,
      );
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setRefreshing(false);
    }
  }

  async function fillMissing() {
    setFilling(true);
    setError(null);
    setNote(null);
    try {
      const response = await fetch('/api/driver-jobs/drivers', { method: 'POST' });
      const data = (await response.json()) as DriversResponse;
      if (!response.ok) throw new Error(data.error ?? response.statusText);
      applyList(data);
      const filled = data.filled?.length ?? 0;
      const missing = data.stillMissing ?? [];
      const jobs = data.jobsUpdated ?? 0;
      setNote(
        `TrackSolid listed ${data.tracksolidDevices ?? 0} devices. Filled ${filled} truck IMEI${filled === 1 ? '' : 's'}` +
          `${jobs > 0 ? ` and ${jobs} queued job${jobs === 1 ? '' : 's'}` : ''}.` +
          (missing.length > 0 ? ` Still missing: ${missing.join(', ')}.` : ' Every truck ID now has an IMEI.'),
      );
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setFilling(false);
    }
  }

  async function saveForm(event: React.FormEvent) {
    event.preventDefault();
    setFormError(null);
    setSaving(true);
    try {
      const body = {
        truckId: form.truckId.trim(),
        password: form.password,
        firstname: form.firstname.trim(),
        surname: form.surname.trim(),
        phone: form.phone.trim(),
        customer: form.customer.trim(),
        truckRego: form.truckRego.trim(),
        trailerRego: form.trailerRego.trim(),
      };
      const response = await fetch(
        editing ? `/api/driver-jobs/drivers/${encodeURIComponent(editing.userid)}` : '/api/driver-jobs/drivers',
        {
          method: editing ? 'PATCH' : 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(editing ? body : { ...body, create: true }),
        },
      );
      const data = (await response.json()) as DriversResponse;
      if (!response.ok) throw new Error(data.error ?? response.statusText);
      applyList(data);
      closeForm();
    } catch (err) {
      setFormError(err instanceof Error ? err.message : String(err));
    } finally {
      setSaving(false);
    }
  }

  async function openHistory(row: DriverRow) {
    setHistoryFor(row);
    setHistory(null);
    setHistoryTruncated(false);
    setHistoryError(null);
    try {
      const response = await fetch(`/api/driver-jobs/drivers/${encodeURIComponent(row.userid)}/logins`, { cache: 'no-store' });
      const data = (await response.json()) as { logins?: string[]; truncated?: boolean; error?: string };
      if (!response.ok) throw new Error(data.error ?? response.statusText);
      setHistory(Array.isArray(data.logins) ? data.logins : []);
      setHistoryTruncated(data.truncated === true);
    } catch (err) {
      setHistoryError(err instanceof Error ? err.message : String(err));
    }
  }

  function closeHistory() {
    setHistoryFor(null);
    setHistory(null);
    setHistoryTruncated(false);
    setHistoryError(null);
  }

  async function openPlace(row: DriverRow) {
    setPlaceFor(row);
    setPlace(null);
    setPlaceLoaded(false);
    setPlaceError(null);
    try {
      const response = await fetch(`/api/driver-jobs/drivers/${encodeURIComponent(row.userid)}/location`, { cache: 'no-store' });
      const data = (await response.json()) as { fix?: TruckFix | null; error?: string };
      if (!response.ok) throw new Error(data.error ?? response.statusText);
      setPlace(data.fix ?? null);
      setPlaceLoaded(true);
    } catch (err) {
      setPlaceError(err instanceof Error ? err.message : String(err));
    }
  }

  function closePlace() {
    setPlaceFor(null);
    setPlace(null);
    setPlaceLoaded(false);
    setPlaceError(null);
  }

  async function removeRow(row: DriverRow) {
    if (!confirm(`Delete truck ${row.email}?`)) return;
    setError(null);
    try {
      const response = await fetch(`/api/driver-jobs/drivers/${encodeURIComponent(row.userid)}`, { method: 'DELETE' });
      const data = (await response.json()) as DriversResponse;
      if (!response.ok) throw new Error(data.error ?? response.statusText);
      applyList(data);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    }
  }

  const formOpen = adding || editing != null;

  return (
    <div>
      <div className="mb-4 flex flex-wrap items-start justify-between gap-3">
        <p className="max-w-3xl text-sm text-zinc-600 dark:text-zinc-400">
          Each row is a truck. The truck ID is the login and the TrackSolid device name. Click it to see where that truck is. Battery is the latest charge from the one location check that covers every truck. A low charge is amber, and 10% or less is red. The name and phone kept here are the truck's contact. The person driving is entered on the job and can change from job to job. A truck ID with no truck registration is shown in red. Data is the truck record. Analytics hides those columns and shows last login, the queue, and jobs finished today, yesterday, and over the last 7 and 30 days.
        </p>
        <div className="flex shrink-0 gap-2">
          <button
            type="button"
            onClick={openAdd}
            className="rounded bg-blue-600 px-3 py-1.5 text-sm font-medium text-white"
          >
            Add truck
          </button>
          <button
            type="button"
            onClick={() => void fillMissing()}
            disabled={filling || refreshing}
            className="rounded border border-zinc-300 bg-white px-3 py-1.5 text-sm font-medium text-zinc-800 disabled:opacity-50 dark:border-zinc-600 dark:bg-zinc-800 dark:text-zinc-100"
          >
            {filling ? 'Looking up IMEIs…' : 'Fill missing IMEIs'}
          </button>
          <button
            type="button"
            onClick={() => void refreshLocations()}
            disabled={filling || refreshing}
            className="rounded border border-zinc-300 bg-white px-3 py-1.5 text-sm font-medium text-zinc-800 disabled:opacity-50 dark:border-zinc-600 dark:bg-zinc-800 dark:text-zinc-100"
          >
            {refreshing ? 'Refreshing…' : 'Refresh'}
          </button>
        </div>
      </div>
      <div className="mb-4 flex flex-wrap items-center justify-between gap-3">
        <div className="inline-flex rounded-lg border border-zinc-300 bg-white p-0.5 dark:border-zinc-600 dark:bg-zinc-900">
          {(
            [
              ['data', 'Data'],
              ['analytics', 'Analytics'],
            ] as const
          ).map(([id, label]) => (
            <button
              key={id}
              type="button"
              aria-pressed={view === id}
              onClick={() => chooseView(id)}
              className={`rounded-md px-3 py-1.5 text-sm font-medium ${
                view === id
                  ? 'bg-zinc-900 text-white dark:bg-zinc-100 dark:text-zinc-900'
                  : 'text-zinc-600 hover:text-zinc-900 dark:text-zinc-300 dark:hover:text-zinc-100'
              }`}
            >
              {label}
            </button>
          ))}
        </div>
        <p className="max-w-xl text-xs text-zinc-500 dark:text-zinc-400">
          {view === 'analytics'
            ? 'In queue has not finished. Finished is the total. Today, yesterday, 7 days, and 30 days are New Zealand days the job ended. 7 days and 30 days include today. A zero in Today or 7 days is amber.'
            : 'The truck contact and the other truck fields. Switch to Analytics to scan logins and finished jobs.'}
        </p>
      </div>
      <div className="mb-4 rounded-lg border border-zinc-200 bg-zinc-50 p-3 dark:border-zinc-700 dark:bg-zinc-900">
        <p className="text-sm font-medium text-zinc-900 dark:text-zinc-100">Phone shortcut</p>
        <p className="mt-1 max-w-3xl text-sm text-zinc-600 dark:text-zinc-400">
          Email this link. It is opened on the truck's phone and adds the app to the home screen. Last login updates when that truck ID signs in.
        </p>
        <div className="mt-2 flex flex-wrap items-center gap-2">
          <code className="rounded bg-white px-2 py-1 text-sm text-zinc-800 dark:bg-zinc-800 dark:text-zinc-100">
            {installUrl || '/driver/install'}
          </code>
          <button
            type="button"
            onClick={() => void copyText('link')}
            className="rounded border border-zinc-300 bg-white px-3 py-1.5 text-sm font-medium text-zinc-800 dark:border-zinc-600 dark:bg-zinc-800 dark:text-zinc-100"
          >
            {copied === 'link' ? 'Copied' : 'Copy link'}
          </button>
          <button
            type="button"
            onClick={() => void copyText('email')}
            className="rounded border border-zinc-300 bg-white px-3 py-1.5 text-sm font-medium text-zinc-800 dark:border-zinc-600 dark:bg-zinc-800 dark:text-zinc-100"
          >
            {copied === 'email' ? 'Copied' : 'Copy email'}
          </button>
        </div>
      </div>
      {error && <div className="mb-4 rounded bg-red-100 p-3 text-sm text-red-800 dark:bg-red-900/30 dark:text-red-200">{error}</div>}
      {note && <div className="mb-4 rounded bg-zinc-100 p-3 text-sm text-zinc-800 dark:bg-zinc-800 dark:text-zinc-100">{note}</div>}
      {loading ? (
        <p className="text-sm text-zinc-600">Loading…</p>
      ) : (
        <div className="overflow-x-auto rounded-lg border border-zinc-200 bg-white dark:border-zinc-700 dark:bg-zinc-900">
          <table className="min-w-full text-left text-sm">
            <thead>
              <tr className="border-b border-zinc-200 bg-zinc-100 dark:border-zinc-700 dark:bg-zinc-800">
                <th className="px-3 py-2 font-medium text-zinc-900 dark:text-zinc-100">Truck ID</th>
                <th className="px-3 py-2 font-medium text-zinc-900 dark:text-zinc-100" title="Latest charge from the fleet location check">Battery</th>
                {view === 'data' ? (
                  <>
                    <th className="px-3 py-2 font-medium text-zinc-900 dark:text-zinc-100">Type</th>
                    <th className="px-3 py-2 font-medium text-zinc-900 dark:text-zinc-100">Customer</th>
                    <th className="px-3 py-2 font-medium text-zinc-900 dark:text-zinc-100">Truck rego</th>
                    <th className="px-3 py-2 font-medium text-zinc-900 dark:text-zinc-100">Trailer rego</th>
                    <th className="px-3 py-2 font-medium text-zinc-900 dark:text-zinc-100">Contact</th>
                    <th className="px-3 py-2 font-medium text-zinc-900 dark:text-zinc-100">Contact surname</th>
                    <th className="px-3 py-2 font-medium text-zinc-900 dark:text-zinc-100">Contact phone</th>
                    <th className="px-3 py-2 font-medium text-zinc-900 dark:text-zinc-100">IMEI</th>
                    <th className="px-3 py-2 font-medium text-zinc-900 dark:text-zinc-100">Password</th>
                  </>
                ) : (
                  <>
                    <th className="px-3 py-2 font-medium text-zinc-900 dark:text-zinc-100">Last login</th>
                    <th className="px-3 py-2 text-right font-medium text-zinc-900 dark:text-zinc-100" title="Jobs that have not finished">In queue</th>
                    <th className="px-3 py-2 text-right font-medium text-zinc-900 dark:text-zinc-100" title="Jobs this truck has finished">Finished</th>
                    <th className="px-3 py-2 text-right font-medium text-zinc-900 dark:text-zinc-100" title="Finished today, New Zealand">Today</th>
                    <th className="px-3 py-2 text-right font-medium text-zinc-900 dark:text-zinc-100" title="Finished yesterday, New Zealand">Yesterday</th>
                    <th className="px-3 py-2 text-right font-medium text-zinc-900 dark:text-zinc-100" title="Finished in the last 7 New Zealand days, including today">7 days</th>
                    <th className="px-3 py-2 text-right font-medium text-zinc-900 dark:text-zinc-100" title="Finished in the last 30 New Zealand days, including today">30 days</th>
                  </>
                )}
                <th className="px-3 py-2 font-medium text-zinc-900 dark:text-zinc-100">Actions</th>
              </tr>
            </thead>
            <tbody>
              {rows.map((row) => (
                <tr key={row.userid} className="border-b border-zinc-100 dark:border-zinc-800">
                  <td className="whitespace-nowrap px-3 py-2">
                    <button
                      type="button"
                      onClick={() => void openPlace(row)}
                      title="Where this truck is"
                      className={`hover:underline ${
                        row.truckRego ? 'text-blue-700 dark:text-blue-300' : 'font-semibold text-red-600 dark:text-red-400'
                      }`}
                    >
                      {cell(row.email)}
                    </button>
                  </td>
                  <BatteryCell value={row.battery} />
                  {view === 'data' ? (
                    <>
                      <td className="whitespace-nowrap px-3 py-2 text-zinc-700 dark:text-zinc-300">Truck</td>
                      <td className="whitespace-nowrap px-3 py-2 text-zinc-700 dark:text-zinc-300">{cell(row.customer)}</td>
                      <td className="whitespace-nowrap px-3 py-2 text-zinc-700 dark:text-zinc-300">{cell(row.truckRego)}</td>
                      <td className="whitespace-nowrap px-3 py-2 text-zinc-700 dark:text-zinc-300">{cell(row.trailerRego)}</td>
                      <td className="whitespace-nowrap px-3 py-2 text-zinc-700 dark:text-zinc-300">{cell(row.firstname)}</td>
                      <td className="whitespace-nowrap px-3 py-2 text-zinc-700 dark:text-zinc-300">{cell(row.surname)}</td>
                      <td className="whitespace-nowrap px-3 py-2 text-zinc-700 dark:text-zinc-300">{cell(row.phone)}</td>
                      <td className="whitespace-nowrap px-3 py-2 font-mono text-zinc-700 dark:text-zinc-300">{cell(row.imei)}</td>
                      <td className="whitespace-nowrap px-3 py-2 text-zinc-700 dark:text-zinc-300">
                        <PasswordCell value={row.password} />
                      </td>
                    </>
                  ) : (
                    <>
                      <td
                        className={`whitespace-nowrap px-3 py-2 ${
                          row.lastLogin ? 'text-zinc-700 dark:text-zinc-300' : 'font-medium text-amber-700 dark:text-amber-300'
                        }`}
                      >
                        {loginLabel(row.lastLogin)}
                      </td>
                      <CountCell value={row.queued ?? 0} />
                      <CountCell value={row.finished ?? 0} />
                      <CountCell value={row.finishedToday ?? 0} alertZero />
                      <CountCell value={row.finishedYesterday ?? 0} />
                      <CountCell value={row.finished7 ?? 0} alertZero />
                      <CountCell value={row.finished30 ?? 0} />
                    </>
                  )}
                  <td className="whitespace-nowrap px-3 py-2">
                    <button type="button" onClick={() => openEdit(row)} className="mr-2 text-blue-600 hover:underline dark:text-blue-400">
                      Edit
                    </button>
                    <button type="button" onClick={() => void openHistory(row)} className="mr-2 text-blue-600 hover:underline dark:text-blue-400">
                      History
                    </button>
                    <button type="button" onClick={() => void removeRow(row)} className="text-red-600 hover:underline dark:text-red-400">
                      Delete
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
          {rows.length === 0 && <p className="p-4 text-zinc-500">No trucks yet.</p>}
        </div>
      )}

      {placeFor && (
        <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/50" onClick={(event) => { if (event.target === event.currentTarget) closePlace(); }}>
          <div className="max-h-[90vh] w-full max-w-lg overflow-y-auto rounded-lg bg-white p-6 shadow-lg dark:bg-zinc-900" onClick={(event) => event.stopPropagation()}>
            <h2 className="text-lg font-semibold text-zinc-900 dark:text-zinc-100">Where · {cell(placeFor.email)}</h2>
            {placeError && <p className="mt-3 text-sm text-red-600 dark:text-red-400">{placeError}</p>}
            {!placeLoaded && !placeError && <p className="mt-4 text-sm text-zinc-500">Loading…</p>}
            {placeLoaded && !place && !placeError && <p className="mt-4 text-sm text-zinc-500">No GPS reading is stored for this truck.</p>}
            {place && (
              <div className="mt-3 flex flex-col gap-2 text-sm text-zinc-700 dark:text-zinc-200">
                <p>
                  <span className="font-medium text-zinc-500">Last GPS </span>
                  {place.gpsTimeNz ? `${loginLabel(place.gpsTimeNz)} NZ` : place.gpsTime || 'No GPS reading stored'}
                </p>
                <p>
                  <span className="font-medium text-zinc-500">Battery </span>
                  {place.battery || 'Not reported'}
                </p>
                {place.polltime && (
                  <p>
                    <span className="font-medium text-zinc-500">Last fetched </span>
                    {loginLabel(place.polltime)}
                  </p>
                )}
                {place.location && <p>{place.location}</p>}
                {place.fence && <p className="text-zinc-500">{place.fence}</p>}
                {place.coordinates ? (
                  <>
                    <iframe
                      title={`Map of ${placeFor.email}`}
                      src={`https://maps.google.com/maps?q=${encodeURIComponent(place.coordinates)}&z=15&output=embed`}
                      className="mt-1 h-72 w-full rounded border border-zinc-200 dark:border-zinc-700"
                    />
                    <a
                      href={`https://www.google.com/maps?q=${encodeURIComponent(place.coordinates)}`}
                      target="_blank"
                      rel="noreferrer"
                      className="text-blue-600 hover:underline dark:text-blue-400"
                    >
                      Open in Google Maps
                    </a>
                  </>
                ) : (
                  <p className="text-zinc-500">No map point is stored for this truck.</p>
                )}
              </div>
            )}
            <div className="mt-5 flex justify-end">
              <button type="button" onClick={closePlace} className="rounded bg-zinc-200 px-4 py-2 text-sm hover:bg-zinc-300 dark:bg-zinc-700 dark:hover:bg-zinc-600">
                Close
              </button>
            </div>
          </div>
        </div>
      )}

      {historyFor && (
        <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/50" onClick={(event) => { if (event.target === event.currentTarget) closeHistory(); }}>
          <div className="max-h-[90vh] w-full max-w-md overflow-y-auto rounded-lg bg-white p-6 shadow-lg dark:bg-zinc-900" onClick={(event) => event.stopPropagation()}>
            <h2 className="text-lg font-semibold text-zinc-900 dark:text-zinc-100">Sign-ins · {cell(historyFor.email)}</h2>
            <p className="mt-1 text-sm text-zinc-500 dark:text-zinc-400">
              Each time this truck signs in on the phone. Earlier sign-ins, from before this list started, are not here.
            </p>
            {historyError && <p className="mt-3 text-sm text-red-600 dark:text-red-400">{historyError}</p>}
            {history == null && !historyError && <p className="mt-4 text-sm text-zinc-500">Loading…</p>}
            {history != null && history.length === 0 && <p className="mt-4 text-sm text-zinc-500">No sign-ins stored yet.</p>}
            {history != null && history.length > 0 && (
              <ol className="mt-4 flex flex-col gap-2">
                {history.map((stamp, index) => (
                  <li key={`${stamp}-${index}`} className="text-sm text-zinc-800 dark:text-zinc-100">
                    {loginLabel(stamp)}
                  </li>
                ))}
              </ol>
            )}
            {historyTruncated && <p className="mt-3 text-xs text-zinc-500">Showing the latest 500 sign-ins.</p>}
            <div className="mt-5 flex justify-end">
              <button type="button" onClick={closeHistory} className="rounded bg-zinc-200 px-4 py-2 text-sm hover:bg-zinc-300 dark:bg-zinc-700 dark:hover:bg-zinc-600">
                Close
              </button>
            </div>
          </div>
        </div>
      )}

      {formOpen && (
        <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/50" onClick={(event) => { if (event.target === event.currentTarget) closeForm(); }}>
          <div className="max-h-[90vh] w-full max-w-md overflow-y-auto rounded-lg bg-white p-6 shadow-lg dark:bg-zinc-900" onClick={(event) => event.stopPropagation()}>
            <h2 className="mb-4 text-lg font-semibold text-zinc-900 dark:text-zinc-100">{editing ? 'Edit truck' : 'Add truck'}</h2>
            <form onSubmit={(event) => void saveForm(event)} className="flex flex-col gap-3">
              {formError && <p className="text-sm text-red-600 dark:text-red-400">{formError}</p>}
              <div>
                <label className="mb-1 block text-xs font-medium text-zinc-500">Truck ID *</label>
                <input
                  value={form.truckId}
                  onChange={(event) => setForm((current) => ({ ...current, truckId: event.target.value }))}
                  required
                  disabled={editing != null}
                  autoComplete="off"
                  className="w-full rounded border border-zinc-300 px-2 py-1.5 text-sm disabled:opacity-60 dark:border-zinc-600 dark:bg-zinc-800 dark:text-zinc-100"
                />
              </div>
              <div>
                <label className="mb-1 block text-xs font-medium text-zinc-500">Password{editing ? '' : ' *'}</label>
                <div className="relative">
                  <input
                    type={showPassword ? 'text' : 'password'}
                    value={form.password}
                    onChange={(event) => setForm((current) => ({ ...current, password: event.target.value }))}
                    autoComplete="new-password"
                    className="w-full rounded border border-zinc-300 px-2 py-1.5 pr-9 text-sm dark:border-zinc-600 dark:bg-zinc-800 dark:text-zinc-100"
                  />
                  <button
                    type="button"
                    onClick={() => setShowPassword((open) => !open)}
                    aria-label={showPassword ? 'Hide password' : 'Show password'}
                    className="absolute right-1.5 top-1/2 -translate-y-1/2 rounded p-1 text-zinc-500 hover:text-zinc-800 dark:hover:text-zinc-100"
                  >
                    {showPassword ? <EyeOffIcon /> : <EyeIcon />}
                  </button>
                </div>
                <p className="mt-1 text-xs text-zinc-500">
                  {editing
                    ? 'Use the eye to read it. Change it to set a new one. Leave it blank to keep the current password.'
                    : 'Leave this as 123456 unless this truck needs a different password.'}
                </p>
              </div>
              <p className="text-xs text-zinc-500">The contact kept on this truck. The person driving is entered on each job.</p>
              <div>
                <label className="mb-1 block text-xs font-medium text-zinc-500">Contact first name</label>
                <input
                  value={form.firstname}
                  onChange={(event) => setForm((current) => ({ ...current, firstname: event.target.value }))}
                  className="w-full rounded border border-zinc-300 px-2 py-1.5 text-sm dark:border-zinc-600 dark:bg-zinc-800 dark:text-zinc-100"
                />
              </div>
              <div>
                <label className="mb-1 block text-xs font-medium text-zinc-500">Contact surname</label>
                <input
                  value={form.surname}
                  onChange={(event) => setForm((current) => ({ ...current, surname: event.target.value }))}
                  className="w-full rounded border border-zinc-300 px-2 py-1.5 text-sm dark:border-zinc-600 dark:bg-zinc-800 dark:text-zinc-100"
                />
              </div>
              <div>
                <label className="mb-1 block text-xs font-medium text-zinc-500">Contact phone</label>
                <input
                  value={form.phone}
                  onChange={(event) => setForm((current) => ({ ...current, phone: event.target.value }))}
                  className="w-full rounded border border-zinc-300 px-2 py-1.5 text-sm dark:border-zinc-600 dark:bg-zinc-800 dark:text-zinc-100"
                />
              </div>
              <div>
                <label className="mb-1 block text-xs font-medium text-zinc-500">Customer</label>
                <input
                  value={form.customer}
                  onChange={(event) => setForm((current) => ({ ...current, customer: event.target.value }))}
                  className="w-full rounded border border-zinc-300 px-2 py-1.5 text-sm dark:border-zinc-600 dark:bg-zinc-800 dark:text-zinc-100"
                />
              </div>
              <div>
                <label className="mb-1 block text-xs font-medium text-zinc-500">Truck rego</label>
                <input
                  value={form.truckRego}
                  onChange={(event) => setForm((current) => ({ ...current, truckRego: event.target.value }))}
                  autoCapitalize="characters"
                  className="w-full rounded border border-zinc-300 px-2 py-1.5 text-sm dark:border-zinc-600 dark:bg-zinc-800 dark:text-zinc-100"
                />
              </div>
              <div>
                <label className="mb-1 block text-xs font-medium text-zinc-500">Trailer rego</label>
                <input
                  value={form.trailerRego}
                  onChange={(event) => setForm((current) => ({ ...current, trailerRego: event.target.value }))}
                  autoCapitalize="characters"
                  placeholder="Blank when this truck has no trailer"
                  className="w-full rounded border border-zinc-300 px-2 py-1.5 text-sm dark:border-zinc-600 dark:bg-zinc-800 dark:text-zinc-100"
                />
              </div>
              <div className="flex justify-end gap-2 pt-2">
                <button type="button" onClick={closeForm} className="rounded bg-zinc-200 px-4 py-2 text-sm hover:bg-zinc-300 dark:bg-zinc-700 dark:hover:bg-zinc-600">
                  Cancel
                </button>
                <button type="submit" disabled={saving} className="rounded bg-blue-600 px-4 py-2 text-sm font-medium text-white hover:bg-blue-700 disabled:opacity-60">
                  {saving ? 'Saving…' : editing ? 'Update' : 'Create'}
                </button>
              </div>
            </form>
          </div>
        </div>
      )}
    </div>
  );
}
