import { NextResponse } from 'next/server';
import { deleteVworkFenceMap, listOpenVworkFenceIssues, resolveVworkFenceIssue, updateVworkFenceMap } from '@/lib/vwork-fence-resolve';

/** GET: open VWork fence names the job controller still has to map. */
export async function GET() {
  try {
    return NextResponse.json(await listOpenVworkFenceIssues());
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    return NextResponse.json({ error: message }, { status: 500 });
  }
}

/** POST: { id, fenceName } saves the fence for this VWork name and fills waiting jobs. */
export async function POST(request: Request) {
  try {
    const body = (await request.json()) as { id?: number; fenceName?: string; template?: string };
    const id = Number(body.id);
    if (!Number.isInteger(id) || id <= 0) {
      return NextResponse.json({ error: 'Issue not found' }, { status: 400 });
    }
    await resolveVworkFenceIssue(id, body.fenceName ?? '', typeof body.template === 'string' ? body.template : '');
    return NextResponse.json({ ok: true, ...(await listOpenVworkFenceIssues()) });
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    const status = message.includes('existing geo fence') || message.includes('no longer open') || message.includes('TrackSolid IMEI') || message.includes('not found') ? 400 : 500;
    return NextResponse.json({ error: message }, { status });
  }
}

/** PATCH: { kind, vworkName, template, nextTemplate, fenceName } changes a saved mapping. */
export async function PATCH(request: Request) {
  try {
    const body = (await request.json()) as {
      kind?: string;
      vworkName?: string;
      template?: string;
      nextTemplate?: string;
      fenceName?: string;
    };
    await updateVworkFenceMap({
      kind: body.kind ?? '',
      vworkName: body.vworkName ?? '',
      template: typeof body.template === 'string' ? body.template : '',
      nextTemplate: typeof body.nextTemplate === 'string' ? body.nextTemplate : '',
      fenceName: body.fenceName ?? '',
    });
    return NextResponse.json({ ok: true, ...(await listOpenVworkFenceIssues()) });
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    const status = message.includes('existing geo fence') || message.includes('not found') ? 400 : 500;
    return NextResponse.json({ error: message }, { status });
  }
}

/** DELETE: { kind, vworkName, template } removes a saved mapping. */
export async function DELETE(request: Request) {
  try {
    const body = (await request.json()) as { kind?: string; vworkName?: string; template?: string };
    await deleteVworkFenceMap({
      kind: body.kind ?? '',
      vworkName: body.vworkName ?? '',
      template: typeof body.template === 'string' ? body.template : '',
    });
    return NextResponse.json({ ok: true, ...(await listOpenVworkFenceIssues()) });
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    const status = message.includes('not found') ? 400 : 500;
    return NextResponse.json({ error: message }, { status });
  }
}
