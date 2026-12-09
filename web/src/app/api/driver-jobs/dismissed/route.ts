import { NextResponse } from 'next/server';
import { query } from '@/lib/db';
import { ensureDriverJobDismissedSchema, listDismissedDriverJobs } from '@/lib/driver-job-dismiss';
import { enqueueVworkFeedJobs } from '@/lib/vwork-feed-queue';

/** GET: job ids held out of the driver queue. */
export async function GET() {
  try {
    const rows = await listDismissedDriverJobs();
    return NextResponse.json({ rows });
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    return NextResponse.json({ error: message }, { status: 500 });
  }
}

/** DELETE: { jobId } lifts the block and copies the job back when the feed still has it open. */
export async function DELETE(request: Request) {
  try {
    const body = (await request.json()) as { jobId?: unknown };
    const jobId = String(body.jobId ?? '').trim();
    if (!jobId) return NextResponse.json({ error: 'Job ID is required' }, { status: 400 });

    await ensureDriverJobDismissedSchema();
    const removed = await query<{ job_id: string }>(
      `DELETE FROM tbl_driver_job_dismissed
       WHERE btrim(job_id) = $1
       RETURNING job_id`,
      [jobId],
    );
    if (removed.length < 1) return NextResponse.json({ error: 'Job not found' }, { status: 404 });

    let requeued = false;
    let copyError: string | null = null;
    try {
      await enqueueVworkFeedJobs();
      const back = await query<{ id: number }>(
        `SELECT id FROM tbl_driver_jobs WHERE btrim(job_id) = $1 LIMIT 1`,
        [jobId],
      );
      requeued = back.length > 0;
    } catch (err) {
      copyError = err instanceof Error ? err.message : String(err);
    }

    return NextResponse.json({ ok: true, jobId, requeued, copyError });
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    return NextResponse.json({ error: message }, { status: 500 });
  }
}
