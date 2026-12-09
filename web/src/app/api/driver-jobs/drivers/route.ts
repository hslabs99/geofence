import { NextResponse } from 'next/server';
import { createDriverTruck } from '@/lib/driver-directory';
import { fillMissingDriverImeis, listDriverLookups } from '@/lib/driver-imei-sync';

/** GET: truck logins, the registrations held for each truck ID, and the TrackSolid IMEI. */
export async function GET() {
  try {
    return NextResponse.json(await listDriverLookups());
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    return NextResponse.json({ error: message }, { status: 500 });
  }
}

/** POST: add a truck, or fill IMEIs that are still blank when the body is not a create. */
export async function POST(request: Request) {
  try {
    const contentType = request.headers.get('content-type') ?? '';
    if (contentType.includes('application/json')) {
      const body = (await request.json()) as { create?: unknown };
      if (body?.create === true) {
        const list = await createDriverTruck(body as Parameters<typeof createDriverTruck>[0]);
        return NextResponse.json({ ok: true, ...list });
      }
    }
    const result = await fillMissingDriverImeis();
    const list = await listDriverLookups();
    return NextResponse.json({ ok: true, ...result, ...list });
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    const status = /required|already in use|at least 6/i.test(message) ? 400 : 500;
    return NextResponse.json({ error: message }, { status });
  }
}
