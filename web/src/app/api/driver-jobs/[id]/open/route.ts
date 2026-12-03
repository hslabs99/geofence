import { NextResponse } from 'next/server';
import { claimDriverJob, closeDriverJob } from '@/lib/driver-job-open';

function driverKey(body: unknown): string {
  if (!body || typeof body !== 'object' || !('driverKey' in body)) return '';
  const value = (body as { driverKey?: unknown }).driverKey;
  return typeof value === 'string' ? value : '';
}

export async function POST(request: Request, { params }: { params: Promise<{ id: string }> }) {
  try {
    const { id } = await params;
    const jobId = Number(id);
    if (!Number.isInteger(jobId) || jobId <= 0) return NextResponse.json({ error: 'Job not found' }, { status: 404 });
    const result = await claimDriverJob(jobId, driverKey(await request.json()));
    if (!result.ok) {
      return NextResponse.json({ error: result.error, openJobId: result.openJobId ?? null }, { status: result.status });
    }
    return NextResponse.json({ row: result.row });
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    return NextResponse.json({ error: message }, { status: 500 });
  }
}

export async function DELETE(request: Request, { params }: { params: Promise<{ id: string }> }) {
  try {
    const { id } = await params;
    const jobId = Number(id);
    if (!Number.isInteger(jobId) || jobId <= 0) return NextResponse.json({ error: 'Job not found' }, { status: 404 });
    const result = await closeDriverJob(jobId, driverKey(await request.json()));
    if (!result.ok) return NextResponse.json({ error: result.error }, { status: result.status });
    return NextResponse.json({ row: result.row });
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    return NextResponse.json({ error: message }, { status: 500 });
  }
}
