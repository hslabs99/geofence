import { NextResponse } from 'next/server';
import { query } from '@/lib/db';
import { ensureCurrentLocationsSchema, fillCurrentLocationGpsTimeNz } from '@/lib/ensure-current-locations-schema';
import { ensureTblDriverJobsSchema } from '@/lib/ensure-tbl-driver-jobs-schema';
import { readNextGateProximity } from '@/lib/gate-proximity';
import { driverLocationSchedule, loadCurrentLocationSettings } from '@/lib/current-location-poll';
import { DRIVER_JOB_COLUMNS, type DriverJob } from '@/lib/driver-jobs';

/**
 * Distance and fence-transition marker for the next gate.
 * Step 2 and step 4: yellow while closing on the fence, red once inside.
 * Step 2 after a hard visit that was never tapped: speechKey asks if they are leaving, then says they have left. The step stays 2.
 * Step 3: red when the truck leaves the hard polygon after gate 2, including a manual arrival, leaves the soft band after a soft arrival, or heads toward the winery after a manual arrival that never enters.
 * Step 5: red when the truck leaves the winery soft band after a soft or hard arrival, or drives further away after a manual arrival, so the driver ends the job.
 */
export async function GET(_request: Request, { params }: { params: Promise<{ id: string }> }) {
  try {
    await ensureTblDriverJobsSchema();
    await ensureCurrentLocationsSchema();
    await fillCurrentLocationGpsTimeNz();
    await loadCurrentLocationSettings();
    const schedule = driverLocationSchedule();
    const { id } = await params;
    const jobId = Number(id);
    if (!Number.isInteger(jobId) || jobId <= 0) {
      return NextResponse.json({ error: 'Job not found' }, { status: 404 });
    }
    const jobs = await query<DriverJob>(`SELECT ${DRIVER_JOB_COLUMNS} FROM tbl_driver_jobs WHERE id = $1`, [jobId]);
    const job = jobs[0];
    if (!job) return NextResponse.json({ error: 'Job not found' }, { status: 404 });

    const reading = await readNextGateProximity(job);
    if (!reading) return NextResponse.json({ active: false, ...schedule });

    return NextResponse.json({
      active: true,
      step: reading.step,
      target: reading.target,
      fence: reading.fence,
      truck: job.truck_id,
      meters: reading.meters,
      inside: reading.inside,
      beenInside: reading.beenInside,
      proximity: reading.proximity,
      crossedAt: reading.crossedAt,
      remind: reading.remind,
      speechKey: reading.speechKey ?? null,
      limitMeters: reading.limitMeters,
      gpstimeNz: reading.gpstimeNz,
      fetchedAt: reading.fetchedAt,
      ...schedule,
      error: reading.meters == null ? reading.warning : undefined,
    });
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    return NextResponse.json({ error: message }, { status: 500 });
  }
}
