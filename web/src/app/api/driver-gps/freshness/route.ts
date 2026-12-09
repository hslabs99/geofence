import { NextResponse } from 'next/server';
import { driverGpsFreshness } from '@/lib/current-location-poll';

/** GET ?email=&name=&truck= — the login IMEI, and the stored reading that IMEI fetched. */
export async function GET(request: Request) {
  try {
    const url = new URL(request.url);
    const result = await driverGpsFreshness({
      email: url.searchParams.get('email'),
      driverName: url.searchParams.get('name'),
      truckRego: url.searchParams.get('truck'),
    });
    return NextResponse.json({ ok: true, ...result });
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    return NextResponse.json({ error: message }, { status: 500 });
  }
}
