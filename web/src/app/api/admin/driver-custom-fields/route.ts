import { NextResponse } from 'next/server';
import { setCustomFieldDisplayed, syncCustomFieldDisplay } from '@/lib/driver-custom-field-display';

/** GET: custom fields already stored on harvested jobs, and whether each one is shown. */
export async function GET() {
  try {
    const templates = await syncCustomFieldDisplay();
    return NextResponse.json({ templates });
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    return NextResponse.json({ error: message }, { status: 500 });
  }
}

/** PATCH: show or hide one custom field on that template's driver jobs. */
export async function PATCH(request: Request) {
  try {
    const body = (await request.json()) as {
      account?: unknown;
      template?: unknown;
      fieldName?: unknown;
      enabled?: unknown;
    };
    if (typeof body.account !== 'string' || typeof body.template !== 'string' || typeof body.fieldName !== 'string') {
      return NextResponse.json({ error: 'That field could not be updated.' }, { status: 400 });
    }
    if (typeof body.enabled !== 'boolean') {
      return NextResponse.json({ error: 'Choose on or off.' }, { status: 400 });
    }
    const field = await setCustomFieldDisplayed({
      account: body.account,
      template: body.template,
      fieldName: body.fieldName,
      enabled: body.enabled,
    });
    if (!field) return NextResponse.json({ error: 'That field is not on this template.' }, { status: 404 });
    return NextResponse.json({ field });
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    return NextResponse.json({ error: message }, { status: 500 });
  }
}
