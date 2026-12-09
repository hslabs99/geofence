/** One custom-field value chosen for the driver app. The JSON is stored as text. */

export type CustomFieldLine = {
  name: string;
  value: string;
  href: string | null;
};

export function parseCustomFieldObject(raw: string | null | undefined): Record<string, string> {
  if (!raw || raw.trim() === '') return {};
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    return {};
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return {};
  const out: Record<string, string> = {};
  for (const [name, value] of Object.entries(parsed)) {
    const label = name.trim();
    if (!label || typeof value !== 'string') continue;
    const text = value.trim();
    if (text) out[label] = text;
  }
  return out;
}

/** Lines for the names switched on, in that order. A web address is marked so the job screen can open it. */
export function customFieldLines(raw: string | null | undefined, names: string[]): CustomFieldLine[] {
  const values = parseCustomFieldObject(raw);
  const lines: CustomFieldLine[] = [];
  for (const name of names) {
    const value = values[name];
    if (!value) continue;
    const href = /^https?:\/\/\S+$/i.test(value) ? value : null;
    lines.push({ name, value, href });
  }
  return lines;
}
