import { NextResponse } from 'next/server';
import {
  currentLocationPollStatus,
  driverGpsFreshness,
  pollCurrentLocationsOnce,
  refreshDeviceListNow,
  startCurrentLocationPoll,
  stopCurrentLocationPoll,
  type DriverGpsFreshness,
} from '@/lib/current-location-poll';
import { driverServiceStatus, ensureDriverServices } from '@/lib/ensure-background-services';
import { locationAlertStatus, startLocationServiceChecker, stopLocationServiceChecker } from '@/lib/location-service-alerts';
import { startVworkApiPoll, stopVworkApiPoll, vworkApiPollStatus } from '@/lib/vwork-api-poll';
import { startVworkGateUpdates, stopVworkGateUpdates, vworkGateUpdateStatus } from '@/lib/vwork-gate-queue';
import { driverPlaceForFences } from '@/lib/driver-fence-place';

const SERVICE_IDS = ['locations', 'vwork', 'gates', 'alerts'] as const;
type ServiceId = (typeof SERVICE_IDS)[number];

function isServiceId(value: string): value is ServiceId {
  return (SERVICE_IDS as readonly string[]).includes(value);
}

async function picture(device: DriverGpsFreshness) {
  const place = await driverPlaceForFences(device.fence, device.softFence);
  const locations = currentLocationPollStatus();
  const vwork = vworkApiPollStatus();
  const gates = vworkGateUpdateStatus();
  const alerts = locationAlertStatus();
  return {
    device,
    place,
    services: [
      {
        id: 'locations' as const,
        name: 'Track Solid locations',
        running: locations.running,
        detail: locations.lastError || locations.lastSummary || null,
        everySeconds: locations.settings.pollIntervalSeconds,
        lastAt: locations.lastPolltime,
        deviceCount: locations.deviceCount,
      },
      {
        id: 'vwork' as const,
        name: 'VWork jobs',
        running: vwork.running,
        detail: vwork.lastError || vwork.lastSummary || null,
        everySeconds: Math.round(vwork.intervalMs / 1000),
        lastAt: vwork.lastPolltime,
        deviceCount: null,
      },
      {
        id: 'gates' as const,
        name: 'Gate updates',
        running: gates.running,
        detail: gates.lastError || gates.lastSummary || null,
        everySeconds: gates.intervalSeconds,
        lastAt: gates.lastRunAt,
        deviceCount: null,
      },
      {
        id: 'alerts' as const,
        name: 'Location alerts',
        running: alerts.checkerRunning,
        detail: alerts.lastEmailError || alerts.lastResult || null,
        everySeconds: alerts.checkerIntervalSeconds,
        lastAt: alerts.lastCheckAt,
        deviceCount: null,
      },
    ],
    listed: driverServiceStatus(),
  };
}

async function deviceFor(request: Request): Promise<DriverGpsFreshness> {
  const url = new URL(request.url);
  return driverGpsFreshness({
    email: url.searchParams.get('email'),
    driverName: url.searchParams.get('name'),
    truckRego: url.searchParams.get('truck'),
    jobId: url.searchParams.get('job'),
  });
}

async function runService(id: ServiceId, start: boolean): Promise<void> {
  if (id === 'locations') {
    if (start) await startCurrentLocationPoll();
    else stopCurrentLocationPoll();
    return;
  }
  if (id === 'vwork') {
    if (start) await startVworkApiPoll();
    else stopVworkApiPoll();
    return;
  }
  if (id === 'gates') {
    if (start) await startVworkGateUpdates();
    else stopVworkGateUpdates();
    return;
  }
  if (start) await startLocationServiceChecker();
  else stopLocationServiceChecker();
}

/** GET ?email=&name=&truck= — this login's IMEI reading and the driver services. */
export async function GET(request: Request) {
  try {
    const device = await deviceFor(request);
    return NextResponse.json({ ok: true, ...(await picture(device)) });
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    return NextResponse.json({ error: message }, { status: 500 });
  }
}

/** POST: read the fleet once, refresh device names, or start and stop a service. */
export async function POST(request: Request) {
  try {
    const body = (await request.json().catch(() => ({}))) as { action?: string; service?: string };
    const action = (body.action ?? '').trim();
    let queryNote: string | null = null;
    if (action === 'read') {
      const result = await pollCurrentLocationsOnce();
      queryNote = result.summary;
    } else if (action === 'refresh-devices') {
      const result = await refreshDeviceListNow();
      queryNote = result.summary;
    } else if (action === 'start-all') {
      const result = await ensureDriverServices();
      queryNote = result.errors.length > 0 ? result.errors.join(' ') : result.started.length > 0 ? `Started ${result.started.join(', ')}` : 'Every service is already running.';
    } else if (action === 'start' || action === 'stop') {
      const service = (body.service ?? '').trim();
      if (!isServiceId(service)) {
        return NextResponse.json({ error: 'Choose a service.' }, { status: 400 });
      }
      await runService(service, action === 'start');
    } else {
      return NextResponse.json({ error: 'Action must be read, refresh-devices, start-all, start, or stop.' }, { status: 400 });
    }
    const device = await deviceFor(request);
    return NextResponse.json({ ok: true, queryNote, ...(await picture(device)) });
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    return NextResponse.json({ error: message }, { status: 500 });
  }
}
