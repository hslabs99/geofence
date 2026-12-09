import { NextResponse } from 'next/server';
import { latestFixForDriver } from '@/lib/current-location-poll';

/** GET: the newest stored GPS fix for this truck. No live device call. */
export async function GET(_request: Request, { params }: { params: Promise<{ userid: string }> }) {
  try {
    const { userid } = await params;
    return NextResponse.json(await latestFixForDriver(userid));
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    const status = /not found/i.test(message) ? 404 : 500;
    return NextResponse.json({ error: message }, { status });
  }
}
