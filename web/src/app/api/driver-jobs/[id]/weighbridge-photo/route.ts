import { NextResponse } from 'next/server';
import { query } from '@/lib/db';
import { ensureTblDriverJobsSchema } from '@/lib/ensure-tbl-driver-jobs-schema';

/** GET: the stored docket photo, without including it in the job poll. */
export async function GET(_request: Request, { params }: { params: Promise<{ id: string }> }) {
  try {
    await ensureTblDriverJobsSchema();
    const { id } = await params;
    const jobId = Number(id);
    if (!Number.isInteger(jobId) || jobId <= 0) {
      return NextResponse.json({ error: 'Job not found' }, { status: 404 });
    }
    const rows = await query<{ weighbridge_photo: string | null }>(
      `SELECT weighbridge_photo FROM tbl_driver_jobs WHERE id = $1`,
      [jobId],
    );
    const data = rows[0]?.weighbridge_photo?.replace(/\s/g, '') ?? '';
    if (!data) return NextResponse.json({ error: 'No weighbridge photo yet.' }, { status: 404 });
    const bytes = Buffer.from(data, 'base64');
    const png = bytes[0] === 0x89 && bytes[1] === 0x50;
    return new NextResponse(new Uint8Array(bytes), {
      headers: {
        'Content-Type': png ? 'image/png' : 'image/jpeg',
        'Cache-Control': 'no-store',
      },
    });
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    return NextResponse.json({ error: message }, { status: 500 });
  }
}
