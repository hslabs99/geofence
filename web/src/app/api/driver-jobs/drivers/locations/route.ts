import { NextResponse } from 'next/server';
import { fillMissingDriverImeis, listDriverLookups } from '@/lib/driver-imei-sync';
import { pollCurrentLocationsOnce } from '@/lib/current-location-poll';
import { syncVworkDrivers } from '@/lib/vwork-driver-sync';

/** POST: import number-hyphen truck names from VWork, fill their IMEIs, then refresh locations and battery. */
export async function POST() {
  try {
    let created: string[] = [];
    let syncError: string | null = null;
    try {
      created = (await syncVworkDrivers()).created;
    } catch (err) {
      syncError = err instanceof Error ? err.message : String(err);
    }

    let filled: { driverId: string; imei: string }[] = [];
    let imeiError: string | null = null;
    try {
      filled = (await fillMissingDriverImeis()).filled;
    } catch (err) {
      imeiError = err instanceof Error ? err.message : String(err);
    }

    const poll = await pollCurrentLocationsOnce();
    const list = await listDriverLookups();
    const reported = list.rows.filter((row) => row.battery).length;
    return NextResponse.json({ ok: true, created, syncError, filled, imeiError, ...poll, reported, ...list });
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    return NextResponse.json({ error: message }, { status: 500 });
  }
}
