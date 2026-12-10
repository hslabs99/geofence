import { listActiveVworkJobs, readyVworkAccounts, type VworkActiveJob } from '@/lib/vwork-api';

/** Custom field names the import copies into the vineyard column. */
const VINEYARD_KEYS = new Set(['vineyard', 'vineyardname', 'vinename']);
/** Custom field names the import copies into the winery column. */
const WINERY_KEYS = new Set(['deliverywinery', 'winery']);

/** Gate number, the name we show, and the VWork step names that count as that gate. */
const EXPECTED_GATES: { gate: number; label: string; names: string[] }[] = [
  { gate: 1, label: 'Start job', names: ['start job'] },
  { gate: 2, label: 'Arrive vineyard', names: ['arrive vineyard'] },
  { gate: 3, label: 'Depart vineyard', names: ['depart vineyard'] },
  { gate: 4, label: 'Arrive winery', names: ['arrive winery'] },
  { gate: 5, label: 'End job', names: ['end job', 'job completed', 'complete job', 'job complete'] },
];

export type TemplateField = {
  name: string;
  type: string;
  role: 'vineyard name' | 'delivery winery' | '';
};

export type TemplateDiagnostic = {
  template: string;
  accounts: string[];
  jobCount: number;
  exampleJobIds: string[];
  steps: string[];
  fields: TemplateField[];
  issues: string[];
};

export type VworkTemplateDiagnostics = {
  templates: TemplateDiagnostic[];
  jobCount: number;
  truncated: boolean;
  accounts: { label: string; jobs: number; error?: string }[];
};

function compactField(name: string): string {
  return name.toLowerCase().replace(/[^a-z0-9]/g, '');
}

function normStep(name: string): string {
  return name.trim().toLowerCase().replace(/\s+/g, ' ');
}

function fieldRole(name: string): TemplateField['role'] {
  const key = compactField(name);
  if (VINEYARD_KEYS.has(key)) return 'vineyard name';
  if (WINERY_KEYS.has(key)) return 'delivery winery';
  return '';
}

function stepIssue(steps: string[]): string | null {
  const present = new Set(steps.map(normStep));
  const missing = EXPECTED_GATES.filter((gate) => !gate.names.some((name) => present.has(name)));
  if (missing.length === 0 && steps.length === EXPECTED_GATES.length) return null;
  const listed = steps.length > 0 ? steps.map((name, index) => `${index + 1}. ${name}`).join(', ') : 'none';
  const missingText = missing.map((gate) => `Gate ${gate.gate} ${gate.label}`).join(', ');
  if (missing.length > 0) return `${steps.length} step${steps.length === 1 ? '' : 's'}: ${listed}. Missing ${missingText}.`;
  return `${steps.length} steps: ${listed}. Expected 5 gates.`;
}

function diagnoseGroup(template: string, jobs: VworkActiveJob[], accounts: Map<string, string>): TemplateDiagnostic {
  const steps = jobs[0]?.steps ?? [];
  const fieldByName = new Map<string, TemplateField>();
  for (const job of jobs) {
    for (const field of job.fields) {
      if (!fieldByName.has(field.name)) fieldByName.set(field.name, { name: field.name, type: field.type, role: fieldRole(field.name) });
    }
  }
  const fields = [...fieldByName.values()];
  const issues: string[] = [];
  const stepsText = stepIssue(steps);
  if (stepsText) issues.push(stepsText);
  if (!fields.some((field) => field.role === 'vineyard name')) {
    issues.push('No vineyard name field. Expected a custom field named Vineyard, Vineyard Name, or Vine Name.');
  }
  if (!fields.some((field) => field.role === 'delivery winery')) {
    issues.push('No delivery winery field. Expected a custom field named Delivery Winery or Winery.');
  }
  return {
    template,
    accounts: [...new Set(jobs.map((job) => accounts.get(job.jobId) ?? ''))].filter((label) => label !== ''),
    jobCount: jobs.length,
    exampleJobIds: jobs.slice(0, 3).map((job) => job.jobId),
    steps,
    fields,
    issues,
  };
}

function groupKey(job: VworkActiveJob): string {
  return `${job.template}\n${job.steps.join('\n')}`;
}

/** Reads active jobs from every ready VWork account and groups them by template, steps, and custom fields. */
export async function analyzeVworkTemplates(): Promise<VworkTemplateDiagnostics> {
  const accounts = readyVworkAccounts();
  if (accounts.length === 0) throw new Error('No VWork API key is ready');
  const accountByJob = new Map<string, string>();
  const jobs: VworkActiveJob[] = [];
  let truncated = false;
  const accountResults: VworkTemplateDiagnostics['accounts'] = [];
  await Promise.all(
    accounts.map(async (account) => {
      try {
        const listed = await listActiveVworkJobs(account.apiKey);
        for (const job of listed.jobs) accountByJob.set(job.jobId, account.label);
        jobs.push(...listed.jobs);
        if (listed.truncated) truncated = true;
        accountResults.push({ label: account.label, jobs: listed.jobs.length });
      } catch (err) {
        accountResults.push({ label: account.label, jobs: 0, error: err instanceof Error ? err.message : String(err) });
      }
    }),
  );
  if (accountResults.every((account) => account.error)) {
    throw new Error(accountResults.map((account) => `${account.label}: ${account.error}`).join(' '));
  }
  const groups = new Map<string, VworkActiveJob[]>();
  for (const job of jobs) {
    const key = groupKey(job);
    const list = groups.get(key);
    if (list) list.push(job);
    else groups.set(key, [job]);
  }
  const templates = [...groups.entries()]
    .map(([, group]) => diagnoseGroup(group[0].template, group, accountByJob))
    .sort((a, b) => {
      if ((a.issues.length > 0) !== (b.issues.length > 0)) return a.issues.length > 0 ? -1 : 1;
      return a.template.localeCompare(b.template);
    });
  return { templates, jobCount: jobs.length, truncated, accounts: accountResults };
}
