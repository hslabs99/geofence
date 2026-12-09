import { NextResponse } from 'next/server';
import { setAdditionalQuestionEnabled, syncAdditionalQuestions } from '@/lib/driver-additional-questions';

/** GET: read the job-queue templates from Delegat and Others, then return the questions and their switches. */
export async function GET() {
  try {
    const groups = await syncAdditionalQuestions();
    return NextResponse.json({ groups });
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    return NextResponse.json({ error: message }, { status: 500 });
  }
}

/** PATCH: turn one question on or off for the header above step 0. */
export async function PATCH(request: Request) {
  try {
    const body = (await request.json()) as {
      account?: unknown;
      template?: unknown;
      fieldKey?: unknown;
      enabled?: unknown;
    };
    if (typeof body.account !== 'string' || typeof body.template !== 'string' || typeof body.fieldKey !== 'string') {
      return NextResponse.json({ error: 'That question could not be updated.' }, { status: 400 });
    }
    if (typeof body.enabled !== 'boolean') {
      return NextResponse.json({ error: 'Choose on or off.' }, { status: 400 });
    }
    const question = await setAdditionalQuestionEnabled({
      account: body.account,
      template: body.template,
      fieldKey: body.fieldKey,
      enabled: body.enabled,
    });
    if (!question) return NextResponse.json({ error: 'That question is not on this template.' }, { status: 404 });
    return NextResponse.json({ question });
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    return NextResponse.json({ error: message }, { status: 500 });
  }
}
