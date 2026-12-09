import { NextResponse } from 'next/server';
import { deleteDriverTruck, updateDriverTruck, type DriverWrite } from '@/lib/driver-directory';

function statusFor(message: string): number {
  if (/not found/i.test(message)) return 404;
  if (/required|at least 6|already in use/i.test(message)) return 400;
  return 500;
}

/** PATCH: edit the name, phone, and the registrations held for this truck. */
export async function PATCH(request: Request, { params }: { params: Promise<{ userid: string }> }) {
  try {
    const { userid } = await params;
    const body = (await request.json()) as DriverWrite;
    return NextResponse.json({ ok: true, ...(await updateDriverTruck(userid, body)) });
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    return NextResponse.json({ error: message }, { status: statusFor(message) });
  }
}

/** DELETE: remove this truck login. */
export async function DELETE(_request: Request, { params }: { params: Promise<{ userid: string }> }) {
  try {
    const { userid } = await params;
    return NextResponse.json({ ok: true, ...(await deleteDriverTruck(userid)) });
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    return NextResponse.json({ error: message }, { status: statusFor(message) });
  }
}
