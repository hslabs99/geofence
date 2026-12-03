import { NextResponse } from 'next/server';
import { query } from '@/lib/db';
import { ensureTblDriverJobsSchema } from '@/lib/ensure-tbl-driver-jobs-schema';
import { expectedDurationLabel, openJobDiversion, stopJobDiversion } from '@/lib/driver-diversions';
import { recordDriverClick } from '@/lib/driver-job-log';
import { fillGateGpsTimes } from '@/lib/fill-gate-gps';
import {
  readJobLegs,
  readJobStart,
  readRewindOffer,
  readStartOffer,
  readStepProximity,
  START_AWAY_WARNING,
  type RewindChoice,
  type RewindChoiceId,
  type StartChoice,
  type StartChoiceId,
} from '@/lib/gate-proximity';
import { staffActorFromBody } from '@/lib/job-actor';
import { positionTimeForStorage } from '@/lib/verbatim-time';
import { endJobAnswerSummary, journeyAnswersForVwork, type EndJobAnswer } from '@/lib/vwork-end-job-fields';
import { enqueueDriverGateUpdate } from '@/lib/vwork-gate-queue';
import { requiredFieldsForDriverJob } from '@/lib/vwork-job-steps';
import {
  DRIVER_GATES,
  DRIVER_JOB_COLUMNS,
  completedGateCount,
  endJobFenceKind,
  gateFenceKind,
  isPhoneLocalStamp,
  type DriverJob,
} from '@/lib/driver-jobs';

const STEP_COLUMN = {
  1: 'step_1_click',
  2: 'step_2_click',
  3: 'step_3_click',
  4: 'step_4_click',
  5: 'step_5_click',
} as const;

function startChoiceOf(value: unknown): StartChoiceId | null {
  if (value === 'drive' || value === 'winery' || value === 'now') return value;
  return null;
}

function rewindChoiceOf(value: unknown): RewindChoiceId | null {
  if (value === 'fence' || value === 'now') return value;
  return null;
}

/** POST: record the next gate only, using the phone clock string as given. VWork is queued, not called here. */
export async function POST(request: Request, { params }: { params: Promise<{ id: string }> }) {
  try {
    await ensureTblDriverJobsSchema();
    const { id } = await params;
    const jobId = Number(id);
    if (!Number.isInteger(jobId) || jobId <= 0) {
      return NextResponse.json({ error: 'Job not found' }, { status: 404 });
    }

    const body = (await request.json()) as {
      step?: unknown;
      at?: unknown;
      confirmed?: unknown;
      endDiversion?: unknown;
      control?: unknown;
      startChoice?: unknown;
      rewindChoice?: unknown;
    };
    const actor = body.control === true ? await staffActorFromBody(body) : null;
    if (body.control === true && !actor) {
      return NextResponse.json({ error: 'Only an admin can control this job.' }, { status: 403 });
    }
    const step = Number(body.step);
    const at = typeof body.at === 'string' ? body.at.trim() : '';
    if (!DRIVER_GATES.some((gate) => gate.step === step)) {
      return NextResponse.json({ error: 'Unknown step' }, { status: 400 });
    }
    if (!isPhoneLocalStamp(at)) {
      return NextResponse.json({ error: 'Step time must be YYYY-MM-DD HH:MM:SS' }, { status: 400 });
    }

    const existing = await query<DriverJob>(
      `SELECT ${DRIVER_JOB_COLUMNS} FROM tbl_driver_jobs WHERE id = $1`,
      [jobId],
    );
    const current = existing[0];
    if (!current) return NextResponse.json({ error: 'Job not found' }, { status: 404 });

    const next = completedGateCount(current) + 1;
    if (step !== next || next > DRIVER_GATES.length) {
      return NextResponse.json({ error: 'That gate is not the next step' }, { status: 409 });
    }
    if (step === 1 && !current.step_0_click?.trim()) {
      return NextResponse.json({ error: 'Confirm job details before starting the job.' }, { status: 409 });
    }
    if (step === 1) {
      const driverName = current.confirmed_driver?.trim() || current.driver?.trim() || '';
      if (!current.truck_id?.trim()) {
        return NextResponse.json({ error: 'This job has no truck ID, so it cannot start.' }, { status: 409 });
      }
      if (!current.truck_rego?.trim() || !current.trailer_rego?.trim() || !driverName) {
        return NextResponse.json({ error: 'Confirm the driver, truck, and trailer before starting the job.' }, { status: 409 });
      }
    }

    if (step >= 2 && step <= 4) {
      const open = await openJobDiversion(jobId);
      if (open && body.endDiversion !== true) {
        const gateTitle = DRIVER_GATES.find((gate) => gate.step === step)?.title ?? 'the next step';
        const expected = expectedDurationLabel(open.expected_duration);
        const expectedBit = expected === '—' ? '' : ` Expected ${expected}.`;
        return NextResponse.json({
          needsConfirm: true,
          kind: 'diversion',
          message: `${open.type_name} is still running.${expectedBit} End it before ${gateTitle}?`,
        });
      }
      if (open && body.endDiversion === true) {
        await stopJobDiversion(jobId, at, step);
      }
    }

    if (step === 5) {
      const open = await openJobDiversion(jobId);
      if (open && body.endDiversion !== true) {
        const expected = expectedDurationLabel(open.expected_duration);
        const expectedBit = expected === '—' ? '' : ` Expected ${expected}.`;
        return NextResponse.json({
          needsConfirm: true,
          kind: 'diversion',
          message: `${open.type_name} is still running.${expectedBit} End it before End job?`,
        });
      }
    }

    const gateStep = step === 2 || step === 3 || step === 4 || step === 5 ? step : null;
    const reading = gateStep ? await readStepProximity(current, gateStep) : null;
    const start = step === 1 ? await readJobStart(current) : null;
    const startChoice = startChoiceOf(body.startChoice);
    const awayFromWinery = start != null && !start.nearWinery;
    const startOffer = awayFromWinery ? await readStartOffer(current, at, start.limitMeters) : null;
    const earlierChoices = startOffer?.choices.filter((choice) => choice.id !== 'now') ?? [];
    let pickedStart: StartChoice | null = null;
    if (awayFromWinery && earlierChoices.length > 0) {
      if (!startChoice) {
        return NextResponse.json({
          needsConfirm: true,
          kind: 'start',
          message: startOffer?.message,
          choices: startOffer?.choices.map((choice) => ({ id: choice.id, label: choice.label, note: choice.note })),
        });
      }
      pickedStart = startOffer?.choices.find((choice) => choice.id === startChoice) ?? null;
      if (!pickedStart) {
        return NextResponse.json({ error: 'That start is no longer available. Try Start job again.' }, { status: 409 });
      }
    }

    const rewindChoice = rewindChoiceOf(body.rewindChoice);
    const rewindOffer =
      gateStep && reading && !awayFromWinery
        ? await readRewindOffer(current, gateStep, at, reading.meters, reading.limitMeters)
        : null;
    let pickedRewind: RewindChoice | null = null;
    if (rewindOffer) {
      if (!rewindChoice) {
        return NextResponse.json({
          needsConfirm: true,
          kind: 'rewind',
          message: rewindOffer.message,
          choices: rewindOffer.choices.map((choice) => ({ id: choice.id, label: choice.label, note: choice.note })),
        });
      }
      pickedRewind = rewindOffer.choices.find((choice) => choice.id === rewindChoice) ?? null;
      if (!pickedRewind) {
        return NextResponse.json({ error: 'That fence time is no longer available. Try the step again.' }, { status: 409 });
      }
    } else if (!awayFromWinery || earlierChoices.length === 0) {
      const warningPreview = awayFromWinery ? START_AWAY_WARNING : (reading?.warning ?? null);
      if (body.confirmed !== true && warningPreview) {
        return NextResponse.json({ needsConfirm: true, message: warningPreview });
      }
    }
    const warning = awayFromWinery
      ? pickedStart && pickedStart.id !== 'now'
        ? `${pickedStart.label}. Tapped ${at}.`
        : START_AWAY_WARNING
      : pickedRewind
        ? `${pickedRewind.label}. Tapped ${at}.`
        : (reading?.warning ?? null);

    let fieldAnswers: EndJobAnswer[] | null = null;
    if (step === 5) {
      const lookup = await requiredFieldsForDriverJob(jobId);
      if (lookup.status === 'error') {
        return NextResponse.json({ error: lookup.message }, { status: 503 });
      }
      if (lookup.status === 'ready') {
        let photo: string | null = null;
        if (current.has_weighbridge_photo) {
          const pics = await query<{ weighbridge_photo: string | null }>(
            `SELECT weighbridge_photo FROM tbl_driver_jobs WHERE id = $1`,
            [jobId],
          );
          photo = pics[0]?.weighbridge_photo ?? null;
        }
        fieldAnswers = journeyAnswersForVwork(lookup.fields, current, photo);
      }
      if (body.endDiversion === true) {
        await stopJobDiversion(jobId, at, step);
      }
    }

    if (step === 1 && start) {
      const stageAt = pickedStart?.at ?? at;
      const fence = pickedStart?.fence ?? start.fence;
      const vineyardMeters = pickedStart?.id === 'now' || !pickedStart ? start.vineyardMeters : pickedStart.vineyardMeters;
      const rows = await query<DriverJob>(
        `UPDATE tbl_driver_jobs
         SET step_1_click = CAST($2 AS timestamp without time zone),
             step_1_manual = $3,
             step_1_fence = $4,
             start_vineyard_meters = $5
         WHERE id = $1 AND step_1_click IS NULL
         RETURNING ${DRIVER_JOB_COLUMNS}`,
        [jobId, stageAt, fence === 'manual', fence, vineyardMeters],
      );
      let row = rows[0];
      if (!row) return NextResponse.json({ error: 'That gate is not the next step' }, { status: 409 });
      if (fence === 'manual') {
        await fillGateGpsTimes(jobId);
        const fresh = await query<DriverJob>(`SELECT ${DRIVER_JOB_COLUMNS} FROM tbl_driver_jobs WHERE id = $1`, [jobId]);
        if (fresh[0]) row = fresh[0];
      }
      try {
        await recordDriverClick({
          driverJobId: jobId,
          at,
          step,
          outcome: warning ? 'caution_accept' : 'auto_accept',
          detail: warning,
          actor,
        });
      } catch {
        // The gate click is already stored. The log can be rebuilt from it.
      }
      const gateTitle = DRIVER_GATES.find((gate) => gate.step === step)?.title ?? `Step ${step}`;
      let vwork: { queued: boolean; error?: string } = { queued: true };
      try {
        await enqueueDriverGateUpdate({
          driverJobId: jobId,
          jobId: current.job_id,
          step,
          stepTitle: gateTitle,
          stageAt,
        });
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        console.error('[driver-step] gate update was not queued', message);
        vwork = { queued: false, error: message };
      }
      const legs = await readJobLegs(row);
      return NextResponse.json({ row, vwork, legs });
    }

    const column = STEP_COLUMN[step as keyof typeof STEP_COLUMN];
    const manualColumn = step === 2 ? 'step_2_manual' : step === 3 ? 'step_3_manual' : step === 4 ? 'step_4_manual' : step === 5 ? 'step_5_manual' : null;
    const fenceColumn = step === 2 ? 'step_2_fence' : step === 3 ? 'step_3_fence' : step === 4 ? 'step_4_fence' : step === 5 ? 'step_5_fence' : null;
    // A vineyard exit or a winery exit wound back to the hard fence is hard, including when the truck has also crossed the soft band.
    const choseFence = pickedRewind?.id === 'fence' && Boolean(pickedRewind.at);
    const stageAt = choseFence && pickedRewind?.at ? pickedRewind.at : at;
    const fenceKind = choseFence
      ? 'hard'
      : reading?.step === 5
        ? endJobFenceKind(reading.meters, reading.limitMeters)
        : reading
          ? gateFenceKind({
              step: reading.step,
              meters: reading.meters,
              beenInside: reading.beenInside,
              limitMeters: reading.limitMeters,
            })
          : step === 5
            ? 'manual'
            : null;
    const hardLeave = choseFence && step === 5 ? positionTimeForStorage(stageAt) : '';
    const rows = await query<DriverJob>(
      manualColumn && fenceColumn
        ? `UPDATE tbl_driver_jobs
           SET ${column} = CAST($2 AS timestamp without time zone),
               ${manualColumn} = $3,
               ${fenceColumn} = $4
               ${step === 5 ? `,
               step_5_hard_gps = CAST(NULLIF($5, '') AS timestamp without time zone),
               step_5_hard_done = $6,
               opened_by = NULL` : ''}
           WHERE id = $1 AND ${column} IS NULL
           RETURNING ${DRIVER_JOB_COLUMNS}`
        : `UPDATE tbl_driver_jobs
           SET ${column} = CAST($2 AS timestamp without time zone)
           WHERE id = $1 AND ${column} IS NULL
           RETURNING ${DRIVER_JOB_COLUMNS}`,
      step === 5
        ? [jobId, stageAt, fenceKind === 'manual', fenceKind, hardLeave, choseFence]
        : manualColumn
          ? [jobId, stageAt, fenceKind === 'manual', fenceKind]
          : [jobId, stageAt],
    );
    let row = rows[0];
    if (!row) return NextResponse.json({ error: 'That gate is not the next step' }, { status: 409 });
    if (step === 5 || ((choseFence || fenceKind === 'manual') && step >= 2 && step <= 4)) {
      await fillGateGpsTimes(jobId);
      const fresh = await query<DriverJob>(`SELECT ${DRIVER_JOB_COLUMNS} FROM tbl_driver_jobs WHERE id = $1`, [jobId]);
      if (fresh[0]) row = fresh[0];
    }
    const fieldSummary = fieldAnswers && fieldAnswers.length > 0 ? endJobAnswerSummary(fieldAnswers) : '';
    const detail = [warning, fieldSummary].filter((part) => part && part.trim()).join('. ') || null;
    try {
      await recordDriverClick({
        driverJobId: jobId,
        at,
        step,
        outcome: warning ? 'caution_accept' : 'auto_accept',
        detail,
        actor,
      });
    } catch {
      // The gate click is already stored. The log can be rebuilt from it.
    }
    const gateTitle = DRIVER_GATES.find((gate) => gate.step === step)?.title ?? `Step ${step}`;
    let vwork: { queued: boolean; error?: string } = { queued: true };
    try {
      await enqueueDriverGateUpdate({
        driverJobId: jobId,
        jobId: current.job_id,
        step,
        stepTitle: gateTitle,
        stageAt,
        fieldAnswers,
      });
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      console.error('[driver-step] gate update was not queued', message);
      vwork = { queued: false, error: message };
    }
    const legs = await readJobLegs(row);
    return NextResponse.json({ row, vwork, legs });
  } catch (err) {
    const code = (err as { code?: string }).code;
    if (code === '22007' || code === '22008') {
      return NextResponse.json({ error: 'Step time must be YYYY-MM-DD HH:MM:SS' }, { status: 400 });
    }
    const msg = err instanceof Error ? err.message : String(err);
    return NextResponse.json({ error: msg }, { status: 500 });
  }
}
