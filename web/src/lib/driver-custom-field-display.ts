import { execute, query } from '@/lib/db';
import { parseCustomFieldObject } from '@/lib/custom-field-lines';
import { normalizeVworkAccount, type VworkAccountId } from '@/lib/vwork-api';

export type CustomFieldChoice = {
  name: string;
  enabled: boolean;
  sample: string | null;
};

export type CustomFieldTemplate = {
  account: VworkAccountId;
  /** The VWork account this template was read from. That is where the name is checked. */
  apiLabel: string;
  template: string;
  jobs: number;
  fields: CustomFieldChoice[];
};

const ACCOUNT_LABEL: Record<VworkAccountId, string> = {
  delegat: 'Delegat',
  others: 'Others',
};

let ensured = false;

export async function ensureDriverCustomFieldDisplaySchema(): Promise<void> {
  if (ensured) return;
  await execute(`
    CREATE TABLE IF NOT EXISTS tbl_driver_custom_field_display (
      account     text NOT NULL,
      template    text NOT NULL,
      field_name  text NOT NULL,
      enabled     boolean NOT NULL DEFAULT false,
      PRIMARY KEY (account, template, field_name)
    )`);
  ensured = true;
}

type SeenField = {
  account: VworkAccountId;
  template: string;
  name: string;
  sample: string | null;
  jobs: number;
};

async function fieldsOnJobs(): Promise<SeenField[]> {
  const rows = await query<{ account: string | null; template: string | null; job_id: string | null; custom_fields: string | null }>(
    `SELECT account, template, job_id, custom_fields
     FROM vwork_job_feed
     WHERE job_id NOT LIKE 'TEST%'
       AND NULLIF(btrim(template), '') IS NOT NULL
     UNION ALL
     SELECT vwork_account, template, job_id, custom_fields
     FROM tbl_driver_jobs
     WHERE job_id NOT LIKE 'TEST%'
       AND vwork_account IN ('delegat', 'others')
       AND NULLIF(btrim(template), '') IS NOT NULL`,
  );
  const jobs = new Map<string, Set<string>>();
  const fields = new Map<string, SeenField>();
  for (const row of rows) {
    const account = normalizeVworkAccount(row.account);
    const template = row.template?.trim() || '';
    if (!account || !template) continue;
    const jobKey = `${account}\0${template}`;
    const ids = jobs.get(jobKey) ?? new Set<string>();
    if (row.job_id?.trim()) ids.add(row.job_id.trim());
    jobs.set(jobKey, ids);
    const values = parseCustomFieldObject(row.custom_fields);
    for (const [name, value] of Object.entries(values)) {
      const key = `${jobKey}\0${name}`;
      const previous = fields.get(key);
      if (!previous) {
        fields.set(key, { account, template, name, sample: value, jobs: 0 });
      } else if (!previous.sample) {
        previous.sample = value;
      }
    }
  }
  for (const field of fields.values()) {
    field.jobs = jobs.get(`${field.account}\0${field.template}`)?.size ?? 0;
  }
  for (const [jobKey, ids] of jobs) {
    const [account, template] = jobKey.split('\0');
    if (fields.has(`${jobKey}\0`)) continue;
    const hasField = [...fields.keys()].some((key) => key.startsWith(`${jobKey}\0`));
    if (hasField) continue;
    fields.set(`${jobKey}\0`, {
      account: account as VworkAccountId,
      template,
      name: '',
      sample: null,
      jobs: ids.size,
    });
  }
  return [...fields.values()];
}

/** Remembers every custom-field name on the feed and the driver queue. A new name starts hidden. */
export async function syncCustomFieldDisplay(): Promise<CustomFieldTemplate[]> {
  await ensureDriverCustomFieldDisplaySchema();
  const seen = await fieldsOnJobs();
  for (const field of seen) {
    if (!field.name) continue;
    await execute(
      `INSERT INTO tbl_driver_custom_field_display (account, template, field_name, enabled)
       VALUES ($1, $2, $3, false)
       ON CONFLICT (account, template, field_name) DO NOTHING`,
      [field.account, field.template, field.name],
    );
  }
  const saved = await query<{ account: string; template: string; field_name: string; enabled: boolean }>(
    `SELECT account, template, field_name, enabled FROM tbl_driver_custom_field_display`,
  );
  const enabled = new Map(saved.map((row) => [`${row.account}\0${row.template}\0${row.field_name}`, row.enabled === true]));
  const byTemplate = new Map<string, CustomFieldTemplate>();
  for (const field of seen) {
    const id = `${field.account}\0${field.template}`;
    const template = byTemplate.get(id) ?? {
      account: field.account,
      apiLabel: ACCOUNT_LABEL[field.account],
      template: field.template,
      jobs: field.jobs,
      fields: [],
    };
    template.jobs = field.jobs;
    if (field.name) {
      template.fields.push({
        name: field.name,
        enabled: enabled.get(`${id}\0${field.name}`) === true,
        sample: field.sample,
      });
    }
    byTemplate.set(id, template);
  }
  return [...byTemplate.values()]
    .map((template) => ({
      ...template,
      fields: [...template.fields].sort((a, b) => a.name.localeCompare(b.name)),
    }))
    .sort((a, b) => a.template.localeCompare(b.template, undefined, { sensitivity: 'base' }) || a.apiLabel.localeCompare(b.apiLabel));
}

export async function setCustomFieldDisplayed(input: {
  account: string;
  template: string;
  fieldName: string;
  enabled: boolean;
}): Promise<CustomFieldChoice | null> {
  await ensureDriverCustomFieldDisplaySchema();
  const account = normalizeVworkAccount(input.account);
  const template = input.template.trim();
  const name = input.fieldName.trim();
  if (!account || template.length > 200 || !name || name.length > 200) return null;
  const rows = await query<{ field_name: string; enabled: boolean }>(
    `UPDATE tbl_driver_custom_field_display
     SET enabled = $4
     WHERE account = $1 AND template = $2 AND field_name = $3
     RETURNING field_name, enabled`,
    [account, template, name, input.enabled],
  );
  const row = rows[0];
  if (!row) return null;
  return { name: row.field_name, enabled: row.enabled === true, sample: null };
}

/** Names switched on, keyed by account and template. */
export async function enabledCustomFieldIndex(): Promise<Map<string, string[]>> {
  await ensureDriverCustomFieldDisplaySchema();
  const rows = await query<{ account: string; template: string; field_name: string }>(
    `SELECT account, template, field_name
     FROM tbl_driver_custom_field_display
     WHERE enabled = true
     ORDER BY field_name`,
  );
  const index = new Map<string, string[]>();
  for (const row of rows) {
    const id = `${row.account}\0${row.template ?? ''}`;
    const list = index.get(id) ?? [];
    list.push(row.field_name);
    index.set(id, list);
  }
  return index;
}

export function customFieldNamesFor(
  index: Map<string, string[]>,
  account: string | null | undefined,
  template: string | null | undefined,
): string[] {
  const accountId = normalizeVworkAccount(account);
  if (!accountId) return [];
  return index.get(`${accountId}\0${template?.trim() ?? ''}`) ?? [];
}
