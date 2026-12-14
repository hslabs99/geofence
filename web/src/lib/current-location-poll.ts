import { execute, getClient, query } from '@/lib/db';
import { ensureCurrentLocationsSchema, fillCurrentLocationGpsTimeNz } from '@/lib/ensure-current-locations-schema';
import { ensureDriverUserSchema } from '@/lib/ensure-driver-user';
import { ensureTblDevicesSchema } from '@/lib/ensure-tbl-devices-schema';
import { getStepsPlusSettings } from '@/lib/gps-fence-settings';
import {
  clearTokenCache,
  getAccessToken,
  getCurrentLocations,
  getTracksolidTokenStatus,
  listDevices,
  tracksolidNodeKey,
  TracksolidApiError,
  type CurrentLocationFix,
  type DeviceItem,
  type TracksolidTokenStatus,
} from '@/lib/tracksolid';
import { tracksolidCallBudget, type TracksolidCallBudget } from '@/lib/tracksolid-call-budget';
import { TRACKSOLID_IMEIS_PER_LOCATION_CALL } from '@/lib/tracksolid-call-math';

const LOGTYPE = 'current_location_poll';
const SETTINGS_TYPE = 'CurrentLocationPoll';

export type CurrentLocationSettings = {
  /** How often jimi.device.location.get runs. */
  pollIntervalSeconds: number;
  /** How often jimi.user.device.list runs. Names and IMEIs change rarely. */
  deviceListIntervalSeconds: number;
  flushOlderThanHours: number;
  flushEveryMinutes: number;
  /** Stored only. The phone reads locations on the TrackSolid interval, 3 seconds after each call. */
  driverAppPollSeconds: number;
  /** How often the driver phone reads the job list. Refresh on the phone checks immediately. */
  driverJobPollSeconds: number;
  /** Ask before recording an arrival when the truck is farther than this from the fence. */
  confirmAwayMeters: number;
};

const DEFAULT_SETTINGS: CurrentLocationSettings = {
  pollIntervalSeconds: 30,
  deviceListIntervalSeconds: 600,
  flushOlderThanHours: 72,
  flushEveryMinutes: 60,
  driverAppPollSeconds: 30,
  driverJobPollSeconds: 600,
  confirmAwayMeters: 100,
};
/** TrackSolid jimi.device.location.get accepts up to 100 IMEIs per call. The account is ~53, so one call covers every group. */
const IMEIS_PER_CALL = TRACKSOLID_IMEIS_PER_LOCATION_CALL;

/** YYYY-MM-DD HH:MM:SS from an API gpsTime, for an order comparison only. The stored value stays the original string. */
function gpsTimeKey(value: string | null | undefined): string | null {
  if (value == null) return null;
  const match = String(value).trim().match(/^(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2}):(\d{2})/);
  if (!match) return null;
  return `${match[1]}-${match[2]}-${match[3]} ${match[4]}:${match[5]}:${match[6]}`;
}

/** True when this GPS time is later than the newest one already stored for the truck. */
function gpsTimeIsNewer(incoming: string | null | undefined, stored: string | null | undefined): boolean {
  const next = gpsTimeKey(incoming);
  const previous = gpsTimeKey(stored);
  if (!previous) return next != null;
  if (!next) return false;
  return next > previous;
}

/** Server clock at the moment of the API call. Not derived from gpsTime. */
function pollClock(now = new Date()): string {
  const pad = (n: number) => String(n).padStart(2, '0');
  return `${now.getFullYear()}-${pad(now.getMonth() + 1)}-${pad(now.getDate())} ${pad(now.getHours())}:${pad(now.getMinutes())}:${pad(now.getSeconds())}`;
}

/** Same node as GPS import: HK unless TRACKSOLID_ENDPOINT is set. */
function tracksolidEndpoint(): string {
  const envKey = process.env.TRACKSOLID_ENDPOINT?.trim().toLowerCase();
  if (envKey === 'global' || envKey === 'hk' || envKey === 'eu' || envKey === 'us') return envKey;
  return 'hk';
}

type PollState = {
  /** Previous build stored the poll timer here. Cleared on load so two timers cannot run. */
  timer?: ReturnType<typeof setInterval> | null;
  pollTimer: ReturnType<typeof setInterval> | null;
  deviceListTimer: ReturnType<typeof setInterval> | null;
  flushTimer: ReturnType<typeof setInterval> | null;
  running: boolean;
  inFlight: boolean;
  flushing: boolean;
  settings: CurrentLocationSettings;
  /** Last successful device list. Location polls reuse this until the next refresh. */
  deviceCache: DeviceItem[] | null;
  lastPolltime: string | null;
  lastSummary: string | null;
  lastError: string | null;
  lastDeviceListAt: string | null;
  lastDeviceListCount: number | null;
  lastDeviceListError: string | null;
  lastFlushAt: string | null;
  lastFlushDeleted: number | null;
  nextPollAtMs: number | null;
  nextDeviceListAtMs: number | null;
  /** When the latest jimi.device.location.get actually started. Skipped ticks do not move this. */
  lastPollStartedAtMs: number | null;
  /** Bumped when the timer callback changes, so a running poll picks up the countdown. */
  generation: number;
  /** Set when the poll timer is armed or ticks. A stalled timer is restarted from this. */
  heartbeatMs: number;
};

const globalKey = '__geodataCurrentLocationPoll';

function state(): PollState {
  const g = globalThis as typeof globalThis & { [globalKey]?: PollState };
  if (!g[globalKey]) {
    g[globalKey] = {
      pollTimer: null,
      deviceListTimer: null,
      flushTimer: null,
      running: false,
      inFlight: false,
      flushing: false,
      settings: { ...DEFAULT_SETTINGS },
      deviceCache: null,
      lastPolltime: null,
      lastSummary: null,
      lastError: null,
      lastDeviceListAt: null,
      lastDeviceListCount: null,
      lastDeviceListError: null,
      lastFlushAt: null,
      lastFlushDeleted: null,
      nextPollAtMs: null,
      nextDeviceListAtMs: null,
      lastPollStartedAtMs: null,
      generation: 0,
      heartbeatMs: 0,
    };
  }
  const s = g[globalKey];
  if (s.timer) {
    clearInterval(s.timer);
    s.timer = null;
    s.running = false;
  }
  if (
    !s.settings ||
    s.settings.pollIntervalSeconds == null ||
    s.settings.deviceListIntervalSeconds == null ||
    s.settings.driverAppPollSeconds == null ||
    s.settings.driverJobPollSeconds == null ||
    s.settings.confirmAwayMeters == null
  ) {
    s.settings = { ...DEFAULT_SETTINGS, ...s.settings };
  }
  if (s.pollTimer === undefined) s.pollTimer = null;
  if (s.deviceListTimer === undefined) s.deviceListTimer = null;
  if (s.flushTimer === undefined) s.flushTimer = null;
  if (s.flushing === undefined) s.flushing = false;
  if (s.deviceCache === undefined) s.deviceCache = null;
  if (s.nextPollAtMs === undefined) s.nextPollAtMs = null;
  if (s.nextDeviceListAtMs === undefined) s.nextDeviceListAtMs = null;
  if (s.lastPollStartedAtMs === undefined) s.lastPollStartedAtMs = null;
  if (s.lastDeviceListAt === undefined) s.lastDeviceListAt = null;
  if (s.lastDeviceListCount === undefined) s.lastDeviceListCount = null;
  if (s.lastDeviceListError === undefined) s.lastDeviceListError = null;
  if (s.heartbeatMs == null) s.heartbeatMs = 0;
  if (s.running && s.pollTimer) {
    const intervalMs = Math.max(5, s.settings.pollIntervalSeconds) * 1000;
    const stalled = s.heartbeatMs === 0 || Date.now() - s.heartbeatMs > intervalMs + 15_000;
    if (stalled || !s.deviceListTimer) armTimers(s);
    else if (s.nextPollAtMs == null) markNextPoll(s);
  }
  return s;
}

function markNextPoll(s: PollState): void {
  s.nextPollAtMs = Date.now() + s.settings.pollIntervalSeconds * 1000;
}

function markNextDeviceList(s: PollState): void {
  s.nextDeviceListAtMs = Date.now() + s.settings.deviceListIntervalSeconds * 1000;
}

function clampInt(value: unknown, min: number, max: number, fallback: number): number {
  const n = typeof value === 'number' ? value : parseInt(String(value ?? ''), 10);
  if (!Number.isFinite(n)) return fallback;
  return Math.min(max, Math.max(min, Math.trunc(n)));
}

function normalizeSettings(input?: Partial<CurrentLocationSettings> | null): CurrentLocationSettings {
  return {
    pollIntervalSeconds: clampInt(input?.pollIntervalSeconds, 5, 3600, DEFAULT_SETTINGS.pollIntervalSeconds),
    deviceListIntervalSeconds: clampInt(input?.deviceListIntervalSeconds, 60, 86400, DEFAULT_SETTINGS.deviceListIntervalSeconds),
    flushOlderThanHours: clampInt(input?.flushOlderThanHours, 1, 8760, DEFAULT_SETTINGS.flushOlderThanHours),
    flushEveryMinutes: clampInt(input?.flushEveryMinutes, 1, 1440, DEFAULT_SETTINGS.flushEveryMinutes),
    driverAppPollSeconds: clampInt(input?.driverAppPollSeconds, 5, 3600, DEFAULT_SETTINGS.driverAppPollSeconds),
    driverJobPollSeconds: clampInt(input?.driverJobPollSeconds, 60, 86400, DEFAULT_SETTINGS.driverJobPollSeconds),
    confirmAwayMeters: clampInt(input?.confirmAwayMeters, 1, 100000, DEFAULT_SETTINGS.confirmAwayMeters),
  };
}

async function readSettings(): Promise<CurrentLocationSettings> {
  const rows = await query<{ settingname: string; settingvalue: string | null }>(
    `SELECT settingname, settingvalue
     FROM tbl_settings
     WHERE type = $1
       AND settingname IN ('pollIntervalSeconds', 'pollIntervalMinutes', 'deviceListIntervalSeconds', 'flushOlderThanHours', 'flushEveryMinutes', 'driverAppPollSeconds', 'driverJobPollSeconds', 'confirmAwayMeters')`,
    [SETTINGS_TYPE],
  );
  const found: Partial<CurrentLocationSettings> = {};
  for (const row of rows) {
    if (row.settingname === 'pollIntervalSeconds') found.pollIntervalSeconds = Number(row.settingvalue);
    if (row.settingname === 'deviceListIntervalSeconds') found.deviceListIntervalSeconds = Number(row.settingvalue);
    if (row.settingname === 'flushOlderThanHours') found.flushOlderThanHours = Number(row.settingvalue);
    if (row.settingname === 'flushEveryMinutes') found.flushEveryMinutes = Number(row.settingvalue);
    if (row.settingname === 'driverAppPollSeconds') found.driverAppPollSeconds = Number(row.settingvalue);
    if (row.settingname === 'driverJobPollSeconds') found.driverJobPollSeconds = Number(row.settingvalue);
    if (row.settingname === 'confirmAwayMeters') found.confirmAwayMeters = Number(row.settingvalue);
  }
  return normalizeSettings({ ...DEFAULT_SETTINGS, ...found });
}

async function writeSettings(settings: CurrentLocationSettings): Promise<void> {
  const client = await getClient();
  try {
    await client.query('BEGIN');
    await client.query('DELETE FROM tbl_settings WHERE type = $1 AND settingname = $2', [
      SETTINGS_TYPE,
      'pollIntervalMinutes',
    ]);
    for (const [name, value] of Object.entries(settings)) {
      await client.query('DELETE FROM tbl_settings WHERE type = $1 AND settingname = $2', [SETTINGS_TYPE, name]);
      await client.query(
        'INSERT INTO tbl_settings (type, settingname, settingvalue) VALUES ($1, $2, $3)',
        [SETTINGS_TYPE, name, String(value)],
      );
    }
    await client.query('COMMIT');
  } catch (err) {
    await client.query('ROLLBACK').catch(() => undefined);
    throw err;
  } finally {
    client.release();
  }
}

function clearTimers(s: PollState): void {
  if (s.timer) {
    clearInterval(s.timer);
    s.timer = null;
  }
  if (s.pollTimer) {
    clearInterval(s.pollTimer);
    s.pollTimer = null;
  }
  if (s.deviceListTimer) {
    clearInterval(s.deviceListTimer);
    s.deviceListTimer = null;
  }
  if (s.flushTimer) {
    clearInterval(s.flushTimer);
    s.flushTimer = null;
  }
}

function armDeviceListTimer(s: PollState): void {
  if (s.deviceListTimer) {
    clearInterval(s.deviceListTimer);
    s.deviceListTimer = null;
  }
  markNextDeviceList(s);
  s.deviceListTimer = setInterval(() => {
    markNextDeviceList(s);
    void refreshDeviceListOnce();
  }, s.settings.deviceListIntervalSeconds * 1000);
}

function armTimers(s: PollState): void {
  clearTimers(s);
  s.heartbeatMs = Date.now();
  markNextPoll(s);
  s.pollTimer = setInterval(() => {
    s.heartbeatMs = Date.now();
    markNextPoll(s);
    void pollCurrentLocationsOnce();
  }, s.settings.pollIntervalSeconds * 1000);
  armDeviceListTimer(s);
  s.flushTimer = setInterval(() => {
    void flushOldCurrentLocations();
  }, s.settings.flushEveryMinutes * 60 * 1000);
}

export async function loadCurrentLocationSettings(): Promise<CurrentLocationSettings> {
  const settings = await readSettings();
  state().settings = settings;
  return settings;
}

/** Saves the poll interval and flush settings. Restarts the timers when the service is already running. */
export async function saveCurrentLocationSettings(
  input: Partial<CurrentLocationSettings>,
): Promise<CurrentLocationSettings> {
  const settings = normalizeSettings({ ...state().settings, ...input });
  await writeSettings(settings);
  const s = state();
  s.settings = settings;
  if (s.running) armTimers(s);
  return settings;
}

/** Removes every current-location row so the next poll starts from an empty table. */
export async function emptyCurrentLocations(): Promise<{ deleted: number }> {
  await ensureCurrentLocationsSchema();
  const deleted = await execute('DELETE FROM tbl_current_locations');
  await writeLog('empty-table', { at: pollClock(), deleted });
  return { deleted };
}

/** Deletes location rows older than the configured number of hours. */
export async function flushOldCurrentLocations(): Promise<{ deleted: number }> {
  const s = state();
  if (s.flushing) return { deleted: 0 };
  s.flushing = true;
  const at = pollClock();
  try {
    await ensureCurrentLocationsSchema();
    const cutoff = pollClock(new Date(Date.now() - s.settings.flushOlderThanHours * 60 * 60 * 1000));
    const deleted = await execute(
      `DELETE FROM tbl_current_locations WHERE polltime IS NULL OR polltime < $1`,
      [cutoff],
    );
    s.lastFlushAt = at;
    s.lastFlushDeleted = deleted;
    await writeLog('flush', {
      at,
      olderThanHours: s.settings.flushOlderThanHours,
      cutoff,
      deleted,
    });
    return { deleted };
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    await writeLog('flush-error', { at, error: message });
    return { deleted: 0 };
  } finally {
    s.flushing = false;
  }
}

export type CurrentLocationRow = {
  id: number;
  truck_id: string | null;
  location: string | null;
  gpstime: string | null;
  gpstime_nz: string | null;
  polltime: string | null;
  coordinates: string | null;
  fencename: string | null;
  softfencename: string | null;
  imei: string | null;
};

type FenceMatch = { fencename: string | null; softfencename: string | null };

/** Written when the geofence check ran and this column matched no fence. */
const OUTSIDE_FENCE = 'outside fence';

function fenceOrOutside(name: string | null | undefined): string {
  const trimmed = name?.trim();
  return trimmed ? trimmed : OUTSIDE_FENCE;
}

/**
 * Inside tbl_geofences → fencename. Inside the GPS+ buffer but outside the fence → softfencename.
 * Buffer metres come from tbl_settings GPSplusGrowth (same value Steps+ uses).
 */
async function fenceNamesForPoints(
  points: { key: string; lat: number; lng: number }[],
  bufferMeters: number,
): Promise<Map<string, FenceMatch>> {
  const found = new Map<string, FenceMatch>();
  if (points.length === 0) return found;
  const rows = await query<{ key: string; fencename: string | null; softfencename: string | null }>(
    `WITH pts AS (
       SELECT u.key, u.lat, u.lng,
         ST_Transform(ST_SetSRID(ST_MakePoint(u.lng, u.lat), 4326), 3857) AS p
       FROM unnest($1::text[], $2::float8[], $3::float8[]) AS u(key, lat, lng)
       WHERE u.lat IS NOT NULL AND u.lng IS NOT NULL
     )
     SELECT pts.key,
       (
         SELECT string_agg(sub.fence_name, ', ' ORDER BY sub.fence_name)
         FROM (
           SELECT DISTINCT g.fence_name
           FROM tbl_geofences g
           WHERE g.geom IS NOT NULL
             AND g.fence_name IS NOT NULL
             AND ST_Within(pts.p, ST_Transform(ST_Force2D(g.geom), 3857))
         ) sub
       ) AS fencename,
       (
         SELECT string_agg(sub.fence_name, ', ' ORDER BY sub.fence_name)
         FROM (
           SELECT DISTINCT g.fence_name
           FROM tbl_geofences g
           WHERE g.geom IS NOT NULL
             AND g.fence_name IS NOT NULL
             AND ST_Within(pts.p, ST_Buffer(ST_Transform(ST_Force2D(g.geom), 3857), $4::numeric))
             AND NOT ST_Within(pts.p, ST_Transform(ST_Force2D(g.geom), 3857))
         ) sub
       ) AS softfencename
     FROM pts`,
    [points.map((p) => p.key), points.map((p) => p.lat), points.map((p) => p.lng), bufferMeters],
  );
  for (const row of rows) {
    found.set(row.key, {
      fencename: row.fencename?.trim() || null,
      softfencename: row.softfencename?.trim() || null,
    });
  }
  return found;
}

async function writeLog(stage: string, details: Record<string, unknown>): Promise<void> {
  try {
    await execute(
      'INSERT INTO tbl_logs (logtype, logcat1, logcat2, logdetails) VALUES ($1, $2, $3, $4)',
      [LOGTYPE, 'all', stage, JSON.stringify(details)],
    );
  } catch (err) {
    console.error('[current-location-poll] log failed', err);
  }
}

/**
 * The GPS time did not move, so no new row is written. The fetch clock on the
 * latest row is moved to this poll so the driver app can see we just checked.
 */
async function stampFetchedTime(rows: { truckId: string; imei: string; battery: string | null }[], polltime: string): Promise<void> {
  const truckIds: string[] = [];
  const batteries: string[] = [];
  const imeis: string[] = [];
  const imeiBatteries: string[] = [];
  for (const row of rows) {
    const truckId = row.truckId.trim();
    const imei = row.imei.trim();
    if (truckId) {
      truckIds.push(truckId);
      batteries.push(row.battery ?? '');
    }
    if (imei) {
      imeis.push(imei);
      imeiBatteries.push(row.battery ?? '');
    }
  }
  if (truckIds.length > 0) {
    await execute(
      `UPDATE tbl_current_locations AS loc
       SET polltime = $3,
           battery = COALESCE(NULLIF(src.battery, ''), loc.battery)
       FROM (
         SELECT DISTINCT ON (lower(btrim(c.truck_id))) c.id, incoming.battery
         FROM tbl_current_locations c
         JOIN unnest($1::text[], $2::text[]) AS incoming(truck_key, battery)
           ON lower(btrim(c.truck_id)) = lower(btrim(incoming.truck_key))
         ORDER BY lower(btrim(c.truck_id)), c.gpstime_nz DESC NULLS LAST, c.id DESC
       ) src
       WHERE loc.id = src.id`,
      [truckIds, batteries, polltime],
    );
  }
  if (imeis.length > 0) {
    await execute(
      `UPDATE tbl_current_locations AS loc
       SET polltime = $3,
           battery = COALESCE(NULLIF(src.battery, ''), loc.battery)
       FROM (
         SELECT DISTINCT ON (btrim(c.imei)) c.id, incoming.battery
         FROM tbl_current_locations c
         JOIN unnest($1::text[], $2::text[]) AS incoming(imei, battery)
           ON btrim(c.imei) = incoming.imei
          AND incoming.imei <> ''
         ORDER BY btrim(c.imei), c.gpstime_nz DESC NULLS LAST, c.id DESC
       ) src
       WHERE loc.id = src.id`,
      [imeis, imeiBatteries, polltime],
    );
  }
}

let locationFlight: Promise<{ inserted: number; summary: string }> | null = null;

/**
 * One location poll. A second call while that poll is running waits for it
 * instead of reporting that nothing was read.
 */
export function pollCurrentLocationsOnce(): Promise<{ inserted: number; summary: string }> {
  if (locationFlight) return locationFlight;
  const run = pollCurrentLocationsWork().finally(() => {
    if (locationFlight === run) locationFlight = null;
  });
  locationFlight = run;
  return run;
}

/** One jimi.user.device.list call. Location polls reuse the result until the next refresh. */
let deviceListFlight: Promise<{ count: number; summary: string }> | null = null;

export function refreshDeviceListOnce(): Promise<{ count: number; summary: string }> {
  if (deviceListFlight) return deviceListFlight;
  deviceListFlight = refreshDeviceListInner().finally(() => {
    deviceListFlight = null;
  });
  return deviceListFlight;
}

/** Immediate device-list call. When the service is running, the next automatic refresh waits a full interval. */
export async function refreshDeviceListNow(): Promise<{ count: number; summary: string }> {
  const result = await refreshDeviceListOnce();
  const s = state();
  if (s.running) armDeviceListTimer(s);
  return result;
}

async function refreshDeviceListInner(): Promise<{ count: number; summary: string }> {
  const s = state();
  const at = pollClock();
  try {
    const endpoint = tracksolidEndpoint();
    const token = { value: (await getAccessToken(endpoint)).token, refreshed: false };
    const listed = await withToken(endpoint, token, (accessToken) => listDevices(accessToken, endpoint));
    const devices = listed.devices.filter((d) => d.imei.trim() !== '');
    s.deviceCache = devices;
    s.lastDeviceListAt = at;
    s.lastDeviceListCount = devices.length;
    s.lastDeviceListError = null;
    const summary = `Device list: ${devices.length} truck(s)`;
    await writeLog('devices', {
      at,
      endpoint,
      method: 'jimi.user.device.list',
      deviceCount: devices.length,
      summary,
    });
    return { count: devices.length, summary };
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    s.lastDeviceListError = message;
    await writeLog('devices-error', { at, error: message, method: 'jimi.user.device.list' });
    return { count: s.deviceCache?.length ?? 0, summary: message };
  }
}

/** One poll: cached trucks, one jimi.device.location.get call, then one inserted row per truck whose GPS time moved. */
async function pollCurrentLocationsWork(): Promise<{ inserted: number; summary: string }> {
  const s = state();
  s.inFlight = true;
  s.lastPollStartedAtMs = Date.now();
  const polltime = pollClock();
  s.lastPolltime = polltime;
  try {
    await ensureCurrentLocationsSchema();
    const endpoint = tracksolidEndpoint();
    let devices = s.deviceCache;
    if (!devices) {
      const refreshed = await refreshDeviceListOnce();
      devices = state().deviceCache;
      if (!devices) {
        s.lastSummary = null;
        s.lastError = refreshed.summary;
        await writeLog('error', { polltime, error: refreshed.summary, method: 'jimi.user.device.list' });
        return { inserted: 0, summary: refreshed.summary };
      }
    }
    const groupsFound = [
      ...new Set(devices.map((d) => (d.deviceGroup ?? '').trim()).filter((g) => g !== '')),
    ];

    if (devices.length === 0) {
      const summary = 'No trucks on the TrackSolid account.';
      s.lastSummary = summary;
      s.lastError = null;
      await writeLog('empty', { polltime, endpoint, deviceCount: 0, groupsFound, summary });
      return { inserted: 0, summary };
    }

    const token = { value: (await getAccessToken(endpoint)).token, refreshed: false };
    const imeis = devices.map((d) => d.imei);
    const nameByImei = new Map(devices.map((d) => [d.imei, (d.deviceName ?? '').trim() || d.imei]));
    const groupByImei = new Map(devices.map((d) => [d.imei, (d.deviceGroup ?? '').trim() || null]));
    const fixes: CurrentLocationFix[] = [];
    let httpStatus = 0;
    let rawKeys: string[] = [];
    const calls = Math.ceil(imeis.length / IMEIS_PER_CALL);
    for (let i = 0; i < imeis.length; i += IMEIS_PER_CALL) {
      const located = await withToken(endpoint, token, (accessToken) =>
        getCurrentLocations(accessToken, imeis.slice(i, i + IMEIS_PER_CALL), endpoint),
      );
      httpStatus = located.debug.httpStatus;
      fixes.push(...located.fixes);
      if (rawKeys.length === 0) {
        const rawResult = (located.debug.fullResponse as { result?: unknown } | undefined)?.result;
        const rawRows = Array.isArray(rawResult) ? (rawResult as Record<string, unknown>[]) : [];
        rawKeys = rawRows[0] ? Object.keys(rawRows[0]) : [];
      }
    }

    const storedRows = await query<{ truck_id: string | null; gpstime: string | null }>(
      `SELECT DISTINCT ON (lower(truck_id)) truck_id, gpstime
       FROM tbl_current_locations
       ORDER BY lower(truck_id), id DESC`,
    );
    const storedGps = new Map<string, string | null>();
    for (const row of storedRows) {
      const key = (row.truck_id ?? '').trim().toLowerCase();
      if (key) storedGps.set(key, row.gpstime);
    }

    let inserted = 0;
    let skipped = 0;
    const unchangedTrucks: { truckId: string; imei: string; battery: string | null }[] = [];
    const pending: {
      truckId: string;
      imei: string | null;
      gpsTime: string | null;
      location: string | null;
      coordinates: string | null;
      lat: number | null;
      lng: number | null;
      group: string | null;
      battery: string | null;
    }[] = [];
    for (const fix of fixes) {
      const truckId = (fix.deviceName || nameByImei.get(fix.imei) || fix.imei).trim() || fix.imei;
      const previous = storedGps.get(truckId.toLowerCase());
      if (storedGps.has(truckId.toLowerCase()) && !gpsTimeIsNewer(fix.gpsTime, previous)) {
        skipped += 1;
        unchangedTrucks.push({ truckId, imei: fix.imei.trim(), battery: fix.battery });
        continue;
      }
      pending.push({
        truckId,
        imei: fix.imei.trim() || null,
        gpsTime: fix.gpsTime || null,
        location: fix.location,
        coordinates: fix.lat != null && fix.lng != null ? `${fix.lat},${fix.lng}` : null,
        lat: fix.lat,
        lng: fix.lng,
        group: groupByImei.get(fix.imei) ?? null,
        battery: fix.battery,
      });
    }

    const { bufferMeters } = await getStepsPlusSettings();
    let fenceMatches = new Map<string, FenceMatch>();
    let fenceLookupOk = true;
    const fencePoints = pending.filter((row) => row.lat != null && row.lng != null) as {
      truckId: string;
      lat: number;
      lng: number;
    }[];
    if (fencePoints.length > 0) {
      try {
        fenceMatches = await fenceNamesForPoints(
          fencePoints.map((row) => ({ key: row.truckId, lat: row.lat, lng: row.lng })),
          bufferMeters,
        );
      } catch (err) {
        fenceLookupOk = false;
        const message = err instanceof Error ? err.message : String(err);
        await writeLog('fence-error', { polltime, bufferMeters, error: message });
      }
    }

    const trucks: Record<string, unknown>[] = [];
    for (const row of pending) {
      const match = fenceMatches.get(row.truckId);
      const fencename = fenceLookupOk ? fenceOrOutside(match?.fencename) : null;
      const softfencename = fenceLookupOk ? fenceOrOutside(match?.softfencename) : null;
      await execute(
        `INSERT INTO tbl_current_locations (truck_id, imei, location, gpstime, polltime, coordinates, fencename, softfencename, battery)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
        [row.truckId, row.imei, row.location, row.gpsTime, polltime, row.coordinates, fencename, softfencename, row.battery],
      );
      inserted += 1;
      storedGps.set(row.truckId.toLowerCase(), row.gpsTime);
      trucks.push({
        truck_id: row.truckId,
        group: row.group,
        gpstime: row.gpsTime,
        location: row.location,
        fencename,
        softfencename,
      });
    }

    if (inserted > 0) await fillCurrentLocationGpsTimeNz();
    if (unchangedTrucks.length > 0) await stampFetchedTime(unchangedTrucks, polltime);

    const summary = `Polled ${devices.length} truck(s) across ${groupsFound.length} group(s) in ${calls} location call(s), inserted ${inserted} newer row(s), refreshed ${unchangedTrucks.length} unchanged`;
    s.lastSummary = summary;
    s.lastError = null;
    await writeLog('ok', {
      polltime,
      endpoint,
      method: 'jimi.device.location.get',
      groups: groupsFound,
      deviceCount: devices.length,
      fetched: fixes.length,
      locationCalls: calls,
      inserted,
      written: inserted,
      skipped,
      bufferMeters,
      rawKeys,
      trucks,
      httpStatus,
    });
    return { inserted, summary };
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    const debug = err instanceof TracksolidApiError ? err.debug.method : undefined;
    s.lastError = message;
    s.lastSummary = null;
    await writeLog('error', { polltime, error: message, method: debug ?? null });
    return { inserted: 0, summary: message };
  } finally {
    s.inFlight = false;
  }
}

export async function startCurrentLocationPoll(
  input?: Partial<CurrentLocationSettings>,
): Promise<{ running: boolean; settings: CurrentLocationSettings }> {
  const s = state();
  if (input) await saveCurrentLocationSettings(input);
  else s.settings = await readSettings();
  if (s.running && s.pollTimer) return { running: true, settings: s.settings };
  s.running = true;
  armTimers(s);
  void refreshDeviceListOnce().then(() => {
    if (state().deviceCache) void pollCurrentLocationsOnce();
  });
  void flushOldCurrentLocations();
  return { running: true, settings: s.settings };
}

export function stopCurrentLocationPoll(): { running: boolean; settings: CurrentLocationSettings } {
  const s = state();
  clearTimers(s);
  s.running = false;
  s.nextPollAtMs = null;
  s.nextDeviceListAtMs = null;
  return { running: false, settings: s.settings };
}

function isRejectedToken(err: unknown): boolean {
  return err instanceof TracksolidApiError && err.code === 1004;
}

/** After one forced refresh, further rejections wait before another token request. */
let lastTokenRefreshMs = 0;
const TOKEN_REFRESH_GAP_MS = 10 * 60 * 1000;

/** One TrackSolid call. A rejected token is refreshed once for the whole poll, then the call is tried again. */
async function withToken<T>(
  endpoint: string,
  token: { value: string; refreshed: boolean },
  run: (accessToken: string) => Promise<T>,
): Promise<T> {
  try {
    return await run(token.value);
  } catch (err) {
    if (!isRejectedToken(err) || token.refreshed) throw err;
    if (Date.now() - lastTokenRefreshMs < TOKEN_REFRESH_GAP_MS) throw err;
    token.refreshed = true;
    lastTokenRefreshMs = Date.now();
    await clearTokenCache(endpoint);
    const fresh = await getAccessToken(endpoint, { skipCache: true });
    token.value = fresh.token;
    await writeLog('token-refresh', {
      at: pollClock(),
      reason: 'TrackSolid rejected the token (1004). One new token was requested.',
    });
    return run(token.value);
  }
}

/** Phone location reads sit this far after each TrackSolid location call starts. */
export const DRIVER_LOCATION_LAG_MS = 3000;

export type DriverLocationSchedule = {
  running: boolean;
  intervalSeconds: number;
  serverNowMs: number;
  nextReadAtMs: number | null;
};

/** Next phone read: the TrackSolid interval, 3 seconds after each location call starts. */
export function driverLocationSchedule(now = Date.now()): DriverLocationSchedule {
  const s = state();
  const running = s.running && s.pollTimer != null;
  const intervalSeconds = Math.max(5, s.settings.pollIntervalSeconds);
  if (!running) {
    return { running: false, intervalSeconds, serverNowMs: now, nextReadAtMs: null };
  }
  const started = s.lastPollStartedAtMs;
  let next: number | null = null;
  if (started != null && now < started + DRIVER_LOCATION_LAG_MS) {
    next = started + DRIVER_LOCATION_LAG_MS;
  } else if (s.nextPollAtMs != null) {
    next = s.nextPollAtMs + DRIVER_LOCATION_LAG_MS;
  }
  if (next == null || next <= now) next = now + DRIVER_LOCATION_LAG_MS;
  return { running: true, intervalSeconds, serverNowMs: now, nextReadAtMs: next };
}

export function currentLocationPollStatus(): {
  running: boolean;
  intervalMs: number;
  settings: CurrentLocationSettings;
  lastPolltime: string | null;
  lastSummary: string | null;
  lastError: string | null;
  lastDeviceListAt: string | null;
  lastDeviceListCount: number | null;
  lastDeviceListError: string | null;
  lastFlushAt: string | null;
  lastFlushDeleted: number | null;
  nextPollAtMs: number | null;
  nextDeviceListAtMs: number | null;
  deviceCount: number | null;
  serverNowMs: number;
} {
  const s = state();
  const running = s.running && s.pollTimer != null;
  return {
    running,
    intervalMs: s.settings.pollIntervalSeconds * 1000,
    settings: s.settings,
    lastPolltime: s.lastPolltime,
    lastSummary: s.lastSummary,
    lastError: s.lastError,
    lastDeviceListAt: s.lastDeviceListAt,
    lastDeviceListCount: s.lastDeviceListCount,
    lastDeviceListError: s.lastDeviceListError,
    lastFlushAt: s.lastFlushAt,
    lastFlushDeleted: s.lastFlushDeleted,
    nextPollAtMs: running ? s.nextPollAtMs : null,
    nextDeviceListAtMs: running ? s.nextDeviceListAtMs : null,
    deviceCount: s.deviceCache?.length ?? s.lastDeviceListCount,
    serverNowMs: Date.now(),
  };
}

export async function currentLocationTokenStatus(): Promise<TracksolidTokenStatus> {
  return getTracksolidTokenStatus(tracksolidEndpoint());
}

export async function currentLocationCallBudget(): Promise<TracksolidCallBudget> {
  const endpoint = tracksolidEndpoint();
  const token = await getTracksolidTokenStatus(endpoint);
  const s = state();
  return tracksolidCallBudget({
    endpointKey: tracksolidNodeKey(endpoint),
    locationIntervalSeconds: s.settings.pollIntervalSeconds,
    deviceListIntervalSeconds: s.settings.deviceListIntervalSeconds,
    deviceCount: s.deviceCache?.length ?? s.lastDeviceListCount ?? 0,
    pollRunning: s.running && s.pollTimer != null,
    tokenExpiresAtMs: token.expiresAtMs,
  });
}

const LOCATION_ROW_SQL = `SELECT id, truck_id, imei, location, to_char(gpstime_nz, 'YYYY-MM-DD HH24:MI:SS') AS gpstime_nz, gpstime, polltime, coordinates, fencename, softfencename FROM tbl_current_locations`;

const STORED_COORDINATES = '^-?[0-9]+(\\.[0-9]+)?,-?[0-9]+(\\.[0-9]+)?$';

export type TruckFix = {
  truckId: string | null;
  gpsTime: string | null;
  gpsTimeNz: string | null;
  polltime: string | null;
  location: string | null;
  coordinates: string | null;
  fence: string | null;
  battery: string | null;
};

/** Newest stored GPS fix for a driver truck, matched by IMEI or by the truck ID on the location row. */
export async function latestFixForDriver(userid: string): Promise<{ truckId: string; fix: TruckFix | null }> {
  await ensureDriverUserSchema();
  await ensureCurrentLocationsSchema();
  await fillCurrentLocationGpsTimeNz();
  const id = userid.trim();
  const trucks = await query<{ email: string | null; firstname: string | null; imei: string | null }>(
    `SELECT NULLIF(btrim(email), '') AS email,
            NULLIF(btrim(firstname), '') AS firstname,
            NULLIF(btrim(imei), '') AS imei
     FROM tbl_users
     WHERE userid::text = $1
       AND LOWER(btrim(COALESCE(user_type, ''))) = 'driver'`,
    [id],
  );
  const truck = trucks[0];
  if (!truck) throw new Error('Truck not found');
  const imei = truck.imei?.trim() ?? '';
  const email = truck.email?.trim() ?? '';
  const first = truck.firstname?.trim() ?? '';
  const rows = await query<{
    truck_id: string | null;
    gpstime: string | null;
    gpstime_nz: string | null;
    polltime: string | null;
    location: string | null;
    coordinates: string | null;
    fencename: string | null;
    battery: string | null;
  }>(
    `SELECT truck_id, gpstime, to_char(gpstime_nz, 'YYYY-MM-DD HH24:MI:SS') AS gpstime_nz, polltime, location, coordinates, fencename,
            NULLIF(btrim(battery), '') AS battery
     FROM tbl_current_locations
     WHERE (
         ($1 <> '' AND btrim(imei) = $1)
         OR ($2 <> '' AND lower(btrim(truck_id)) = lower($2))
         OR ($3 <> '' AND lower(btrim(truck_id)) = lower($3))
       )
     ORDER BY gpstime_nz DESC NULLS LAST, id DESC
     LIMIT 1`,
    [imei, email, first],
  );
  const row = rows[0];
  const coordinates = row?.coordinates?.trim() ?? '';
  const point = /^-?[0-9]+(?:\.[0-9]+)?,-?[0-9]+(?:\.[0-9]+)?$/.test(coordinates) ? coordinates : null;
  return {
    truckId: email,
    fix: row
      ? {
          truckId: row.truck_id?.trim() || null,
          gpsTime: row.gpstime?.trim() || null,
          gpsTimeNz: row.gpstime_nz?.trim() || null,
          polltime: row.polltime?.trim() || null,
          location: row.location?.trim() || null,
          coordinates: point,
          fence: row.fencename?.trim() || null,
          battery: row.battery?.trim() || null,
        }
      : null,
  };
}

/**
 * Newest stored GPS fix for one IMEI, or for a truck when the job has no IMEI.
 * This ignores job start and end, so staff can see where the truck is before a job starts.
 * Returns the stored "lat,lng" string, unchanged.
 */
export async function latestStoredCoordinates(input: { imei?: string | null; truckId?: string | null }): Promise<string | null> {
  await ensureCurrentLocationsSchema();
  await fillCurrentLocationGpsTimeNz();
  const imei = input.imei?.trim() ?? '';
  const truckId = input.truckId?.trim() ?? '';
  if (!imei && !truckId) return null;
  const rows = await query<{ coordinates: string | null }>(
    `SELECT coordinates
     FROM tbl_current_locations
     WHERE coordinates ~ '${STORED_COORDINATES}'
       AND (
         ($1 <> '' AND btrim(imei) = $1)
         OR ($1 = '' AND $2 <> '' AND lower(btrim(truck_id)) = lower($2))
       )
     ORDER BY gpstime_nz DESC NULLS LAST, id DESC
     LIMIT 1`,
    [imei, truckId],
  );
  const coordinates = rows[0]?.coordinates?.trim() ?? '';
  return /^-?[0-9]+(?:\.[0-9]+)?,-?[0-9]+(?:\.[0-9]+)?$/.test(coordinates) ? coordinates : null;
}

/** A login treats a GPS fix as current when it is this many seconds old or newer. */
export const DRIVER_GPS_FRESH_SECONDS = 60;

export type DriverGpsFreshness = {
  /** A location row is stored for the truck login's IMEI. */
  found: boolean;
  fresh: boolean;
  ageSeconds: number | null;
  /** Raw GPS time from the device, verbatim. */
  gpstime: string | null;
  gpstimeNz: string | null;
  polltime: string | null;
  /** Device name on the location row. */
  truckId: string | null;
  location: string | null;
  coordinates: string | null;
  fence: string | null;
  softFence: string | null;
  battery: string | null;
  /** IMEI stored on the truck login. */
  imei: string | null;
  /** IMEI on the location row, when one was found for this login. */
  rowImei: string | null;
  /** TrackSolid device name for the login IMEI. */
  deviceName: string | null;
  driverName: string | null;
  email: string | null;
  truckRego: string | null;
  /** VWork worker_name for this truck, from the job when one is open. */
  vworkWorker: string | null;
  id: number | null;
  /** Plain account of whether this login IMEI fetched a reading. */
  note: string;
};

type DeviceFixRow = {
  id: number;
  truck_id: string | null;
  imei: string | null;
  location: string | null;
  coordinates: string | null;
  fencename: string | null;
  softfencename: string | null;
  battery: string | null;
  gpstime: string | null;
  gpstime_nz: string | null;
  polltime: string | null;
  age_seconds: number | null;
};

function blankDeviceStatus(): DriverGpsFreshness {
  return {
    found: false,
    fresh: false,
    ageSeconds: null,
    gpstime: null,
    gpstimeNz: null,
    polltime: null,
    truckId: null,
    location: null,
    coordinates: null,
    fence: null,
    softFence: null,
    battery: null,
    imei: null,
    rowImei: null,
    deviceName: null,
    driverName: null,
    email: null,
    truckRego: null,
    vworkWorker: null,
    id: null,
    note: 'This sign-in has no truck to check.',
  };
}

/** VWork worker on the requested job, or the newest job for this IMEI or truck. */
async function vworkTruckWorker(jobId: string, imei: string, truck: string): Promise<string | null> {
  if (!jobId && !imei && !truck) return null;
  try {
    const rows = await query<{ worker: string | null }>(
      `SELECT NULLIF(btrim(COALESCE(v.worker, f.worker)), '') AS worker
       FROM tbl_driver_jobs d
       LEFT JOIN tbl_vworkjobs v
         ON btrim(v.job_id::text) = btrim(COALESCE(NULLIF(btrim(d.vwork_job_id), ''), d.job_id))
       LEFT JOIN vwork_job_feed f
         ON btrim(f.job_id::text) = btrim(COALESCE(NULLIF(btrim(d.vwork_job_id), ''), d.job_id))
       WHERE (
         $1 <> '' AND d.id::text = $1
       ) OR (
         $1 = '' AND (
           ($2 <> '' AND btrim(COALESCE(d.imei, '')) = $2)
           OR ($3 <> '' AND lower(btrim(COALESCE(d.truck_id, ''))) = lower($3))
           OR ($3 <> '' AND lower(btrim(COALESCE(d.truck_rego, ''))) = lower($3))
         )
       )
       ORDER BY d.id DESC
       LIMIT 1`,
      [jobId, imei, truck],
    );
    return rows[0]?.worker?.trim() || null;
  } catch {
    return null;
  }
}

/**
 * Stored reading for the signed-in truck, fetched by the IMEI on that login.
 * A truck name or plate is not treated as the device. Age uses the NZ clock already stored on the row.
 */
export async function driverGpsFreshness(input: {
  email?: string | null;
  driverName?: string | null;
  truckRego?: string | null;
  /** tbl_driver_jobs.id when GPS status was opened from a job. */
  jobId?: string | null;
}): Promise<DriverGpsFreshness> {
  const status = blankDeviceStatus();
  await ensureDriverUserSchema();
  await ensureCurrentLocationsSchema();
  await fillCurrentLocationGpsTimeNz();

  const email = input.email?.trim().toLowerCase() ?? '';
  const name = input.driverName?.trim().toLowerCase() ?? '';
  const truckHint = input.truckRego?.trim() ?? '';
  if (!email && !name && !truckHint) return status;

  const users = await query<{
    imei: string | null;
    truck_rego: string | null;
    firstname: string | null;
    surname: string | null;
    email: string | null;
  }>(
    `SELECT NULLIF(btrim(imei), '') AS imei,
            NULLIF(btrim(truck_rego), '') AS truck_rego,
            NULLIF(btrim(firstname), '') AS firstname,
            NULLIF(btrim(surname), '') AS surname,
            NULLIF(btrim(email), '') AS email
     FROM tbl_users
     WHERE LOWER(btrim(COALESCE(user_type, ''))) = 'driver'
       AND (
         ($1 <> '' AND lower(btrim(email)) = $1)
         OR ($2 <> '' AND lower(btrim(COALESCE(firstname, ''))) = $2)
         OR ($3 <> '' AND lower(btrim(email)) = lower($3))
         OR ($3 <> '' AND lower(btrim(COALESCE(firstname, ''))) = lower($3))
       )
     ORDER BY CASE
                WHEN $1 <> '' AND lower(btrim(email)) = $1 THEN 0
                WHEN $3 <> '' AND lower(btrim(email)) = lower($3) THEN 1
                ELSE 2
              END,
              userid
     LIMIT 1`,
    [email, name, truckHint],
  );
  const user = users[0];
  if (!user) {
    status.note = 'This sign-in does not match a truck login.';
    return status;
  }

  const imei = user.imei?.trim() ?? '';
  const driverEmail = user.email?.trim() ?? '';
  const first = user.firstname?.trim() ?? '';
  const surname = user.surname?.trim() ?? '';
  const driverName = [first, surname].filter(Boolean).join(' ') || first || driverEmail;
  status.imei = imei || null;
  status.driverName = driverName || null;
  status.email = driverEmail || null;
  status.truckRego = user.truck_rego?.trim() || truckHint || null;

  let deviceName: string | null = null;
  if (imei) {
    try {
      await ensureTblDevicesSchema();
      const devices = await query<{ device_name: string | null }>(
        `SELECT NULLIF(btrim(device_name), '') AS device_name
         FROM tbl_devices
         WHERE btrim(imei) = $1
         ORDER BY device_name
         LIMIT 1`,
        [imei],
      );
      deviceName = devices[0]?.device_name?.trim() || null;
    } catch {
      deviceName = null;
    }
  }
  status.deviceName = deviceName;
  status.vworkWorker =
    (await vworkTruckWorker(input.jobId?.trim() ?? '', imei, status.truckRego ?? '')) || deviceName;

  const rows = imei
    ? await query<DeviceFixRow>(
        `SELECT id,
                truck_id,
                NULLIF(btrim(imei), '') AS imei,
                location,
                coordinates,
                fencename,
                softfencename,
                NULLIF(btrim(battery), '') AS battery,
                NULLIF(btrim(gpstime), '') AS gpstime,
                polltime,
                to_char(gpstime_nz, 'YYYY-MM-DD HH24:MI:SS') AS gpstime_nz,
                CASE
                  WHEN gpstime_nz IS NULL THEN NULL
                  ELSE FLOOR(EXTRACT(EPOCH FROM (timezone('Pacific/Auckland', clock_timestamp()) - gpstime_nz)))::int
                END AS age_seconds
         FROM tbl_current_locations
         WHERE btrim(imei) = $1
         ORDER BY gpstime_nz DESC NULLS LAST, id DESC
         LIMIT 1`,
        [imei],
      )
    : [];
  const row = rows[0];
  if (row) {
    const age = row.age_seconds == null || !Number.isFinite(Number(row.age_seconds)) ? null : Number(row.age_seconds);
    const battery = row.battery?.trim() || null;
    status.found = true;
    status.fresh = age != null && age <= DRIVER_GPS_FRESH_SECONDS;
    status.ageSeconds = age;
    status.gpstime = row.gpstime?.trim() || null;
    status.gpstimeNz = row.gpstime_nz?.trim() || null;
    status.polltime = row.polltime?.trim() || null;
    status.truckId = row.truck_id?.trim() || null;
    status.location = row.location?.trim() || null;
    status.coordinates = row.coordinates?.trim() || null;
    status.fence = row.fencename?.trim() || null;
    status.softFence = row.softfencename?.trim() || null;
    status.battery = battery;
    status.rowImei = row.imei?.trim() || imei;
    status.id = Number(row.id);
    const batteryBit = battery ? ` Battery ${battery}.` : ' No battery figure is stored on that reading.';
    status.note = status.fresh
      ? `IMEI ${imei} is returning a current reading.${batteryBit}`
      : age == null
        ? `IMEI ${imei} has a stored reading. Its GPS clock has no New Zealand time yet, so age is unknown.${batteryBit}`
        : `IMEI ${imei} has a stored reading. The last GPS time is older than one minute.${batteryBit}`;
    return status;
  }

  const nameKeys = [driverEmail, first, user.truck_rego?.trim() ?? '', truckHint, deviceName ?? '']
    .map((value) => value.trim().toLowerCase())
    .filter((value, index, all) => value !== '' && all.indexOf(value) === index);
  const others =
    nameKeys.length > 0
      ? await query<{ truck_id: string | null; imei: string | null }>(
          `SELECT truck_id, NULLIF(btrim(imei), '') AS imei
           FROM tbl_current_locations
           WHERE lower(btrim(truck_id)) = ANY($1::text[])
           ORDER BY id DESC
           LIMIT 1`,
          [nameKeys],
        )
      : [];
  const other = others[0];
  const otherTruck = other?.truck_id?.trim() || '';
  const otherImei = other?.imei?.trim() || '';
  if (!imei && otherTruck) {
    status.note = `This truck login has no IMEI. A location is stored for ${otherTruck}${otherImei ? `, IMEI ${otherImei}` : ', with a blank IMEI'}.`;
  } else if (!imei) {
    status.note = 'This truck login has no IMEI, so there is no device to read.';
  } else if (otherTruck && otherImei && otherImei !== imei) {
    status.note = `Login IMEI ${imei} has no stored location. ${otherTruck} has a reading under IMEI ${otherImei}.`;
  } else if (otherTruck) {
    status.note = `Login IMEI ${imei} has no stored location. ${otherTruck} has a reading with a blank IMEI.`;
  } else {
    status.note = `Login IMEI ${imei} has no stored location row.`;
  }
  return status;
}

/** Newest row overall, and the newest row for one truck when a truck id is given. */
export async function latestCurrentLocation(truckId?: string | null): Promise<{
  truck: CurrentLocationRow | null;
  latest: CurrentLocationRow | null;
}> {
  await ensureCurrentLocationsSchema();
  await fillCurrentLocationGpsTimeNz();
  const latestRows = await query<CurrentLocationRow>(`${LOCATION_ROW_SQL} ORDER BY id DESC LIMIT 1`);
  const id = truckId?.trim() ?? '';
  if (!id) return { truck: null, latest: latestRows[0] ?? null };
  const truckRows = await query<CurrentLocationRow>(
    `${LOCATION_ROW_SQL} WHERE lower(truck_id) = lower($1) ORDER BY id DESC LIMIT 1`,
    [id],
  );
  return { truck: truckRows[0] ?? null, latest: latestRows[0] ?? null };
}

export async function listCurrentLocations(limit = 100): Promise<CurrentLocationRow[]> {
  await ensureCurrentLocationsSchema();
  await fillCurrentLocationGpsTimeNz();
  const cap = Math.min(Math.max(limit, 1), 500);
  return query<CurrentLocationRow>(
    `SELECT id, truck_id, imei, location, to_char(gpstime_nz, 'YYYY-MM-DD HH24:MI:SS') AS gpstime_nz, gpstime, polltime, coordinates, fencename, softfencename
     FROM tbl_current_locations
     ORDER BY id DESC
     LIMIT $1`,
    [cap],
  );
}

/** Stored GPS rows for one truck, newest first. A row exists only when the device GPS time moved. */
export async function listTruckGpsReadings(input: { imei?: string | null; truckId?: string | null }, limit = 200): Promise<CurrentLocationRow[]> {
  await ensureCurrentLocationsSchema();
  await fillCurrentLocationGpsTimeNz();
  const imei = input.imei?.trim() ?? '';
  const truckId = input.truckId?.trim() ?? '';
  if (!imei && !truckId) return [];
  const cap = Math.min(Math.max(limit, 1), 500);
  return query<CurrentLocationRow>(
    `${LOCATION_ROW_SQL}
     WHERE (
       ($1 <> '' AND btrim(imei) = $1)
       OR ($2 <> '' AND lower(btrim(truck_id)) = lower($2))
     )
     ORDER BY id DESC
     LIMIT $3`,
    [imei, truckId, cap],
  );
}

export async function listCurrentLocationLogs(limit = 30): Promise<{ logid: number; logdatetime: string | null; logcat2: string | null; logdetails: string | null }[]> {
  const cap = Math.min(Math.max(limit, 1), 100);
  const rows = await query<{ logid: number; logdatetime: string | null; logcat2: string | null; logdetails: string | null }>(
    `SELECT logid, logdatetime::text AS logdatetime, logcat2, logdetails
     FROM tbl_logs
     WHERE logtype = $1
     ORDER BY logid DESC
     LIMIT $2`,
    [LOGTYPE, cap],
  );
  return rows;
}
