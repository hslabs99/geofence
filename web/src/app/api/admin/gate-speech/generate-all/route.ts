import { NextResponse } from 'next/server';
import { generateAllGateSpeech } from '@/lib/gate-speech';

export async function POST(request: Request) {
  try {
    const body = (await request.json()) as { clips?: unknown };
    const clips = Array.isArray(body.clips) ? body.clips : [];
    const result = await generateAllGateSpeech(
      clips.filter((item): item is { key?: unknown; text?: unknown; chimeCount?: unknown } => !!item && typeof item === 'object'),
    );
    return NextResponse.json(result);
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    const status = /enter the words|tone prompt|under \d+ characters|not set|put the chime|chime file is missing/i.test(message) ? 400 : 500;
    return NextResponse.json({ error: message }, { status });
  }
}
