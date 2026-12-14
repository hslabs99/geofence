import { NextResponse } from 'next/server';
import {
  currentLocationPollStatus,
  driverGpsFreshness,
  driverLocationSchedule,
  latestCurrentLocation,
  loadCurrentLocationSettings,
  type CurrentLocationRow,
} from '@/lib/current-location-poll';
import { driverHasRunningJob, driverPlaceForFences, recentWineryLeave } from '@/lib/driver-fence-place';

/** GET ?truck=&email=&name= — poll status, plus this login's reading when the truck is known. */
export async function GET(request: Request) {
  try {
    const url = new URL(request.url);
    const truck = url.searchParams.get('truck');
    const email = url.searchParams.get('email');
    const name = url.searchParams.get('name');
    const settings = await loadCurrentLocationSettings();
    const status = currentLocationPollStatus();
    const schedule = driverLocationSchedule();
    const wantDevice = Boolean(email?.trim() || name?.trim() || truck?.trim());
    const rows = await latestCurrentLocation(wantDevice ? null : truck);
    let truckRow: (CurrentLocationRow & { battery?: string | null }) | null = rows.truck;
    let imei: string | null = null;
    let battery: string | null = null;
    let deviceName: string | null = null;
    let deviceNote: string | null = null;
    if (wantDevice) {
      const device = await driverGpsFreshness({ email, driverName: name, truckRego: truck });
      imei = device.imei;
      battery = device.battery;
      deviceName = device.deviceName;
      deviceNote = device.note;
      truckRow = device.found
        ? {
            id: device.id ?? 0,
            truck_id: device.truckId,
            imei: device.rowImei ?? device.imei,
            location: device.location,
            gpstime: device.gpstime,
            gpstime_nz: device.gpstimeNz,
            polltime: device.polltime,
            coordinates: device.coordinates,
            fencename: device.fence,
            softfencename: device.softFence,
            battery: device.battery,
          }
        : null;
    }
    const place = truckRow ? await driverPlaceForFences(truckRow.fencename, truckRow.softfencename) : null;
    const jobRunning = await driverHasRunningJob({
      imei: imei ?? truckRow?.imei,
      trucks: [truckRow?.truck_id, deviceName, truck],
    });
    const wineryLeave = jobRunning || !imei ? null : await recentWineryLeave(imei);
    return NextResponse.json({
      running: schedule.running,
      intervalSeconds: schedule.intervalSeconds,
      serverNowMs: schedule.serverNowMs,
      nextReadAtMs: schedule.nextReadAtMs,
      driverAppPollSeconds: settings.driverAppPollSeconds,
      lastPolltime: status.lastPolltime,
      truckId: truckRow?.truck_id ?? truck?.trim() ?? null,
      imei,
      battery,
      deviceName,
      deviceNote,
      truck: truckRow,
      latest: rows.latest,
      place,
      jobRunning,
      wineryLeave,
    });
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    return NextResponse.json({ error: message }, { status: 500 });
  }
}
