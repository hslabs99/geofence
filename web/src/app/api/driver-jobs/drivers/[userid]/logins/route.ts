import { NextResponse } from 'next/server';
import { listDriverLogins } from '@/lib/driver-logins';

/** GET: sign-in times for this truck, newest first. */
export async function GET(_request: Request, { params }: { params: Promise<{ userid: string }> }) {
  try {
    const { userid } = await params;
    return NextResponse.json(await listDriverLogins(userid));
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    const status = /not found/i.test(message) ? 404 : 500;
    return NextResponse.json({ error: message }, { status });
  }
}
