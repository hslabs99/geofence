import { execute, query } from '@/lib/db';
import { ensureTblDriverJobsSchema } from '@/lib/ensure-tbl-driver-jobs-schema';
import { ensureVworkJobFeedSchema } from '@/lib/ensure-vwork-job-feed-schema';
import { journeyCaptureKeys, type JourneyCaptureKey } from '@/lib/journey-capture';
import { listVworkRequiredFields, normalizeVworkAccount, type VworkAccountId } from '@/lib/vwork-api';

/** Step 0 already asks for these. They are not additional questions. */
const STEP0 = new Set(['truckid', 'truckrego', 'trailerrego', 'drivername']);

const ORDER: JourneyCaptureKey[] = ['fieldDocket', 'photo', 'weight', 'finalLoad', 'containsMog'];

export type AdditionalQuestion = {
  fieldKey: string;
  name: string;
  type: string;
  typeLabel: string;
  captureKey: JourneyCaptureKey | null;
  enabled: boolean;
};

export type AdditionalQuestionTemplate = {
  template: string;
  jobs: number;
  /** Distinct step-gate counts on this template's queued jobs. Empty when the jobs have no step names yet. */
  gates: number[];
  error: string | null;
  questions: AdditionalQuestion[];
};

export type AdditionalQuestionGroup = {
  account: VworkAccountId;
  label: string;
  templates: AdditionalQuestionTemplate[];
};

const ACCOUNT_LABEL: Record<VworkAccountId, string> = {
  delegat: 'Delegat',
  others: 'Others',
};

let ensured = false;

export async function ensureDriverAdditionalQuestionsSchema(): Promise<void> {
  if (ensured) return;
  await execute(`
    CREATE TABLE IF NOT EXISTS tbl_driver_additional_question_sets (
      account     text NOT NULL,
      template    text NOT NULL,
      job_count   integer NOT NULL DEFAULT 0,
      error       text,
      scanned_at  timestamp without time zone,
      PRIMARY KEY (account, template)
    )`);
  await execute(`
    CREATE TABLE IF NOT EXISTS tbl_driver_additional_questions (
      id           serial PRIMARY KEY,
      account      text NOT NULL,
      template     text NOT NULL,
      field_key    text NOT NULL,
      field_name   text NOT NULL,
      field_type   text NOT NULL,
      capture_key  text,
      enabled      boolean NOT NULL DEFAULT true,
      UNIQUE (account, template, field_key)
    )`);
  ensured = true;
}

function fieldKey(name: string): string {
  return name.toLowerCase().replace(/[^a-z0-9]/g, '');
}

function isCaptureKey(value: string | null | undefined): value is JourneyCaptureKey {
  return value === 'fieldDocket' || value === 'photo' || value === 'weight' || value === 'finalLoad' || value === 'containsMog';
}

/** Maps a required VWork field onto a question the phone can ask above step 0. */
export function captureKeyFor(name: string, type: string): JourneyCaptureKey | null {
  const key = fieldKey(name);
  if (STEP0.has(key)) return null;
  if (key === 'fielddocketnumber' || key === 'fielddocket') return 'fieldDocket';
  if (key.includes('finalload')) return 'finalLoad';
  if (key.includes('mog')) return 'containsMog';
  const photo = type === 'image' || key.includes('photo') || key.includes('image');
  if (photo && (key.includes('weigh') || key.includes('docket'))) return 'photo';
  if (key.includes('weigh') && (key.includes('weight') || type === 'number')) return 'weight';
  return null;
}

function typeLabel(type: string): string {
  if (type === 'image') return 'photo';
  if (type === 'pick_list' || type === 'checkbox') return 'choice';
  if (type === 'number' || type === 'currency') return 'number';
  if (type === 'datetime') return 'date';
  return 'text';
}

function orderKeys(values: Iterable<string | null | undefined>): JourneyCaptureKey[] {
  const found = new Set<JourneyCaptureKey>();
  for (const value of values) {
    if (isCaptureKey(value)) found.add(value);
  }
  return ORDER.filter((key) => found.has(key));
}

type QueueTemplate = {
  account: VworkAccountId;
  template: string;
  jobs: number;
  samples: string[];
};

async function queueTemplates(): Promise<QueueTemplate[]> {
  const rows = await query<{ account: string; template: string; jobs: number; samples: string[] | null }>(
    `SELECT vwork_account AS account,
            btrim(template) AS template,
            COUNT(*)::int AS jobs,
            (ARRAY_AGG(NULLIF(btrim(vwork_job_id), '') ORDER BY id DESC)
              FILTER (WHERE NULLIF(btrim(vwork_job_id), '') IS NOT NULL))[1:3] AS samples
     FROM tbl_driver_jobs
     WHERE vwork_account IN ('delegat', 'others')
       AND NULLIF(btrim(template), '') IS NOT NULL
     GROUP BY 1, 2
     ORDER BY 1, 2`,
  );
  const out: QueueTemplate[] = [];
  for (const row of rows) {
    const account = normalizeVworkAccount(row.account);
    const template = row.template?.trim() ?? '';
    if (!account || !template) continue;
    out.push({
      account,
      template,
      jobs: Number(row.jobs) || 0,
      samples: Array.isArray(row.samples) ? row.samples.filter((id) => id.trim() !== '') : [],
    });
  }
  return out;
}

/** How many step gates each queued template actually has. A four-step template keeps its last gate in slot 4. */
async function templateGateCounts(): Promise<Map<string, number[]>> {
  await ensureTblDriverJobsSchema();
  await ensureVworkJobFeedSchema();
  const rows = await query<{ account: string; template: string; gates: number }>(
    `SELECT j.vwork_account AS account,
            btrim(j.template) AS template,
            CASE
              WHEN named.steps > 0 THEN named.steps
              WHEN NULLIF(btrim(f.number_of_steps), '') ~ '^[0-9]+$'
                   AND btrim(f.number_of_steps)::int BETWEEN 1 AND 5
                THEN btrim(f.number_of_steps)::int
              ELSE 0
            END AS gates
     FROM tbl_driver_jobs j
     LEFT JOIN vwork_job_feed f ON btrim(f.job_id) = btrim(j.job_id)
     CROSS JOIN LATERAL (
       SELECT (
         (CASE WHEN NULLIF(btrim(COALESCE(NULLIF(btrim(j.vwork_step_1_name), ''), f.step_1_name)), '') IS NOT NULL THEN 1 ELSE 0 END) +
         (CASE WHEN NULLIF(btrim(COALESCE(NULLIF(btrim(j.vwork_step_2_name), ''), f.step_2_name)), '') IS NOT NULL THEN 1 ELSE 0 END) +
         (CASE WHEN NULLIF(btrim(COALESCE(NULLIF(btrim(j.vwork_step_3_name), ''), f.step_3_name)), '') IS NOT NULL THEN 1 ELSE 0 END) +
         (CASE WHEN NULLIF(btrim(COALESCE(NULLIF(btrim(j.vwork_step_4_name), ''), f.step_4_name)), '') IS NOT NULL THEN 1 ELSE 0 END) +
         (CASE WHEN NULLIF(btrim(COALESCE(NULLIF(btrim(j.vwork_step_5_name), ''), f.step_5_name)), '') IS NOT NULL THEN 1 ELSE 0 END)
       )::int AS steps
     ) named
     WHERE j.vwork_account IN ('delegat', 'others')
       AND NULLIF(btrim(j.template), '') IS NOT NULL`,
  );
  const found = new Map<string, Set<number>>();
  for (const row of rows) {
    const account = normalizeVworkAccount(row.account);
    const template = row.template?.trim() ?? '';
    const gates = Number(row.gates) || 0;
    if (!account || !template || gates < 1) continue;
    const id = `${account}\0${template}`;
    const set = found.get(id) ?? new Set<number>();
    set.add(gates);
    found.set(id, set);
  }
  return new Map([...found].map(([id, set]) => [id, [...set].sort((a, b) => a - b)]));
}

async function rememberSet(item: QueueTemplate, error: string | null): Promise<void> {
  await execute(
    `INSERT INTO tbl_driver_additional_question_sets (account, template, job_count, error, scanned_at)
     VALUES ($1, $2, $3, $4, CURRENT_TIMESTAMP)
     ON CONFLICT (account, template)
     DO UPDATE SET job_count = EXCLUDED.job_count, error = EXCLUDED.error, scanned_at = CURRENT_TIMESTAMP`,
    [item.account, item.template, item.jobs, error],
  );
}

async function syncTemplate(item: QueueTemplate): Promise<void> {
  if (item.samples.length === 0) {
    await rememberSet(item, 'This template has no VWork job id, so its questions could not be read.');
    return;
  }
  let fields = null as Awaited<ReturnType<typeof listVworkRequiredFields>> | null;
  let lastError = 'VWork did not return a job for this template.';
  for (const jobId of item.samples) {
    try {
      fields = await listVworkRequiredFields(item.account, jobId);
      lastError = '';
      break;
    } catch (err) {
      lastError = err instanceof Error ? err.message : String(err);
    }
  }
  if (!fields) {
    await rememberSet(item, lastError.slice(0, 300));
    return;
  }
  const additional = fields.filter((field) => !STEP0.has(fieldKey(field.name)));
  const seen: string[] = [];
  for (const field of additional) {
    const key = fieldKey(field.name);
    if (!key || seen.includes(key)) continue;
    seen.push(key);
    const type = (field.type || 'text').trim().toLowerCase();
    await execute(
      `INSERT INTO tbl_driver_additional_questions
         (account, template, field_key, field_name, field_type, capture_key, enabled)
       VALUES ($1, $2, $3, $4, $5, $6, true)
       ON CONFLICT (account, template, field_key)
       DO UPDATE SET field_name = EXCLUDED.field_name,
                     field_type = EXCLUDED.field_type,
                     capture_key = EXCLUDED.capture_key`,
      [item.account, item.template, key, field.name.trim(), type, captureKeyFor(field.name, type)],
    );
  }
  if (seen.length === 0) {
    await execute(`DELETE FROM tbl_driver_additional_questions WHERE account = $1 AND template = $2`, [
      item.account,
      item.template,
    ]);
  } else {
    await execute(
      `DELETE FROM tbl_driver_additional_questions
       WHERE account = $1 AND template = $2 AND NOT (field_key = ANY($3::text[]))`,
      [item.account, item.template, seen],
    );
  }
  await rememberSet(item, null);
}

type QuestionRow = {
  account: string;
  template: string;
  field_key: string;
  field_name: string;
  field_type: string;
  capture_key: string | null;
  enabled: boolean;
};

function sortQuestions(questions: AdditionalQuestion[]): AdditionalQuestion[] {
  return [...questions].sort((a, b) => {
    const ai = a.captureKey ? ORDER.indexOf(a.captureKey) : 99;
    const bi = b.captureKey ? ORDER.indexOf(b.captureKey) : 99;
    if (ai !== bi) return ai - bi;
    return a.name.localeCompare(b.name);
  });
}

async function listForQueue(templates: QueueTemplate[]): Promise<AdditionalQuestionGroup[]> {
  const rows = await query<QuestionRow>(
    `SELECT account, template, field_key, field_name, field_type, capture_key, enabled
     FROM tbl_driver_additional_questions`,
  );
  const sets = await query<{ account: string; template: string; error: string | null }>(
    `SELECT account, template, error FROM tbl_driver_additional_question_sets`,
  );
  const errorOf = new Map(sets.map((row) => [`${row.account}\0${row.template}`, row.error]));
  const gatesOf = await templateGateCounts();
  const byTemplate = new Map<string, AdditionalQuestion[]>();
  for (const row of rows) {
    const id = `${row.account}\0${row.template}`;
    const list = byTemplate.get(id) ?? [];
    list.push({
      fieldKey: row.field_key,
      name: row.field_name,
      type: row.field_type,
      typeLabel: typeLabel(row.field_type),
      captureKey: isCaptureKey(row.capture_key) ? row.capture_key : null,
      enabled: row.enabled === true,
    });
    byTemplate.set(id, list);
  }
  const groups: AdditionalQuestionGroup[] = [];
  for (const account of ['delegat', 'others'] as const) {
    const own = templates.filter((item) => item.account === account);
    if (own.length === 0) continue;
    groups.push({
      account,
      label: ACCOUNT_LABEL[account],
      templates: own.map((item) => ({
        template: item.template,
        jobs: item.jobs,
        gates: gatesOf.get(`${item.account}\0${item.template}`) ?? [],
        error: errorOf.get(`${item.account}\0${item.template}`) ?? null,
        questions: sortQuestions(byTemplate.get(`${item.account}\0${item.template}`) ?? []),
      })),
    });
  }
  return groups;
}

/** Reads the templates in the job queue and the required fields on those VWork jobs. */
export async function syncAdditionalQuestions(): Promise<AdditionalQuestionGroup[]> {
  await ensureDriverAdditionalQuestionsSchema();
  const templates = await queueTemplates();
  for (const item of templates) {
    await syncTemplate(item);
  }
  return listForQueue(templates);
}

export async function setAdditionalQuestionEnabled(input: {
  account: string;
  template: string;
  fieldKey: string;
  enabled: boolean;
}): Promise<AdditionalQuestion | null> {
  await ensureDriverAdditionalQuestionsSchema();
  const account = normalizeVworkAccount(input.account);
  const template = input.template.trim();
  const key = fieldKey(input.fieldKey);
  if (!account || !template || template.length > 200 || !key) return null;
  const rows = await query<QuestionRow>(
    `UPDATE tbl_driver_additional_questions
     SET enabled = $4
     WHERE account = $1 AND template = $2 AND field_key = $3 AND capture_key IS NOT NULL
     RETURNING account, template, field_key, field_name, field_type, capture_key, enabled`,
    [account, template, key, input.enabled],
  );
  const row = rows[0];
  if (!row || !isCaptureKey(row.capture_key)) return null;
  return {
    fieldKey: row.field_key,
    name: row.field_name,
    type: row.field_type,
    typeLabel: typeLabel(row.field_type),
    captureKey: row.capture_key,
    enabled: row.enabled === true,
  };
}

type CaptureIndex = {
  sets: Map<string, { error: string | null }>;
  cleanByAccount: Map<string, string[]>;
  keys: Map<string, JourneyCaptureKey[]>;
};

export async function loadCaptureIndex(): Promise<CaptureIndex> {
  await ensureDriverAdditionalQuestionsSchema();
  const [sets, questions] = await Promise.all([
    query<{ account: string; template: string; error: string | null }>(
      `SELECT account, template, error FROM tbl_driver_additional_question_sets`,
    ),
    query<{ account: string; template: string; capture_key: string | null }>(
      `SELECT account, template, capture_key
       FROM tbl_driver_additional_questions
       WHERE enabled = true AND capture_key IS NOT NULL`,
    ),
  ]);
  const index: CaptureIndex = { sets: new Map(), cleanByAccount: new Map(), keys: new Map() };
  for (const row of sets) {
    const id = `${row.account}\0${row.template}`;
    index.sets.set(id, { error: row.error });
    if (!row.error) {
      const list = index.cleanByAccount.get(row.account) ?? [];
      list.push(row.template);
      index.cleanByAccount.set(row.account, list);
      index.keys.set(id, []);
    }
  }
  const gathered = new Map<string, string[]>();
  for (const row of questions) {
    const id = `${row.account}\0${row.template}`;
    if (!index.keys.has(id) || !row.capture_key) continue;
    const list = gathered.get(id) ?? [];
    list.push(row.capture_key);
    gathered.set(id, list);
  }
  for (const [id, values] of gathered) index.keys.set(id, orderKeys(values));
  return index;
}

function unionKeys(index: CaptureIndex, account: string, templates: string[]): JourneyCaptureKey[] {
  const values: string[] = [];
  for (const template of templates) {
    values.push(...(index.keys.get(`${account}\0${template}`) ?? []));
  }
  return orderKeys(values);
}

/**
 * Questions turned on for this job's client and template.
 * A template that has been read and has nothing enabled shows nothing.
 * A job with no template, or a template not read yet, uses what that client has turned on.
 * Before any template has been read, the previous account list is used.
 */
export function resolveCaptureKeys(
  index: CaptureIndex,
  account: string | null | undefined,
  template: string | null | undefined,
): JourneyCaptureKey[] {
  const accountId = normalizeVworkAccount(account);
  if (!accountId) return [];
  const name = template?.trim() ?? '';
  const exact = name ? index.sets.get(`${accountId}\0${name}`) : undefined;
  if (exact && !exact.error) return index.keys.get(`${accountId}\0${name}`) ?? [];
  const clean = index.cleanByAccount.get(accountId) ?? [];
  if (clean.length > 0 && (!name || !exact)) return unionKeys(index, accountId, clean);
  return journeyCaptureKeys(accountId);
}

export async function captureKeysForJob(
  account: string | null | undefined,
  template: string | null | undefined,
): Promise<JourneyCaptureKey[]> {
  const index = await loadCaptureIndex();
  return resolveCaptureKeys(index, account, template);
}
