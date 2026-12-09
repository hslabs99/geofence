import { NextResponse } from 'next/server';
import { query, execute } from '@/lib/db';
import { dateToLiteral } from '@/lib/utils';
import bcrypt from 'bcryptjs';
import { ensureDriverUserSchema } from '@/lib/ensure-driver-user';
import { normalizeUserType, userTypeForStorage } from '@/lib/user-types';

function jsonSafe<T>(obj: T): T {
  if (obj === null || obj === undefined) return obj;
  if (typeof obj === 'bigint') return String(obj) as T;
  if (typeof obj === 'object' && obj instanceof Date) return dateToLiteral(obj) as T;
  if (Array.isArray(obj)) return obj.map(jsonSafe) as T;
  if (typeof obj === 'object') {
    const out: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(obj)) {
      out[k] = jsonSafe(v);
    }
    return out as T;
  }
  return obj;
}

/** Read user_type from row; pg may return different key casing (user_type, User_Type, userType, etc.). */
function getRawUserType(row: Record<string, unknown>): string | null | undefined {
  const keys = ['user_type', 'User_Type', 'userType', 'UserType', 'usertype'];
  for (const k of keys) {
    const v = row[k];
    if (v != null && typeof v === 'string') return v;
  }
  return undefined;
}

function mapUserRow(row: Record<string, unknown>): Record<string, unknown> & { userType: string } {
  const safe = jsonSafe(row) as Record<string, unknown>;
  const raw = getRawUserType(safe);
  const userType = normalizeUserType(raw);
  delete safe.login_password;
  return { ...safe, userType };
}

export async function GET(
  _request: Request,
  { params }: { params: Promise<{ id: string }> }
) {
  try {
    const { id } = await params;
    const userid = id;
    const rows = await query<Record<string, unknown>>('SELECT * FROM tbl_users WHERE userid = $1', [userid]);
    const user = rows[0];
    if (!user) return NextResponse.json({ error: 'User not found' }, { status: 404 });
    return NextResponse.json({ user: mapUserRow(user) });
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    return NextResponse.json({ error: message }, { status: 500 });
  }
}

export async function PUT(
  request: Request,
  { params }: { params: Promise<{ id: string }> }
) {
  try {
    const { id } = await params;
    const userid = id;
    const body = await request.json();
    const { email, password, firstname, surname, phone, userType, customer, truckRego } = body as {
      email?: string;
      password?: string;
      firstname?: string | null;
      surname?: string | null;
      phone?: string | null;
      userType?: string | null;
      customer?: string | null;
      truckRego?: string | null;
    };
    await ensureDriverUserSchema();
    const data: Record<string, unknown> = {};
    if (email !== undefined) data.email = String(email).trim().toLowerCase();
    if (firstname !== undefined) data.firstname = firstname?.trim() || null;
    if (surname !== undefined) data.surname = surname?.trim() || null;
    if (phone !== undefined) data.phone = phone?.trim() || null;
    if (userType !== undefined) {
      data.user_type = userTypeForStorage(userType);
      data.customer = data.user_type === 'Client' ? (customer?.trim() ?? null) : null;
      data.truck_rego = data.user_type === 'Driver' ? (truckRego?.trim() || null) : null;
    }
    if ((customer !== undefined || truckRego !== undefined) && data.user_type === undefined) {
      const existing = await query<{ user_type: string }>('SELECT user_type FROM tbl_users WHERE userid = $1', [userid]);
      const existingType = normalizeUserType(existing[0]?.user_type);
      if (customer !== undefined && existingType === 'Client') data.customer = customer?.trim() || null;
      if (truckRego !== undefined && existingType === 'Driver') data.truck_rego = truckRego?.trim() || null;
    }
    if (password !== undefined && password !== '' && typeof password === 'string' && password.length >= 6) {
      data.password = await bcrypt.hash(password, 10);
      data.login_password = password;
    }
    if (Object.keys(data).length === 0) {
      return NextResponse.json({ error: 'Nothing to update' }, { status: 400 });
    }
    const setClause = Object.keys(data).map((k, i) => `"${k}" = $${i + 1}`).join(', ');
    const values = Object.values(data);
    values.push(userid);
    await execute(
      `UPDATE tbl_users SET ${setClause} WHERE userid = $${values.length}`,
      values
    );
    const rows = await query<Record<string, unknown>>('SELECT * FROM tbl_users WHERE userid = $1', [userid]);
    const user = rows[0];
    if (!user) return NextResponse.json({ error: 'User not found after update' }, { status: 404 });
    return NextResponse.json({ user: mapUserRow(user) });
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    const code = (err as { code?: string }).code;
    if (code === '23505') {
      return NextResponse.json({ error: 'Email already exists' }, { status: 400 });
    }
    return NextResponse.json({ error: message }, { status: 500 });
  }
}

export async function DELETE(
  _request: Request,
  { params }: { params: Promise<{ id: string }> }
) {
  try {
    const { id } = await params;
    const userid = id;
    const n = await execute('DELETE FROM tbl_users WHERE userid = $1', [userid]);
    if (n === 0) return NextResponse.json({ error: 'User not found' }, { status: 404 });
    return NextResponse.json({ ok: true });
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    return NextResponse.json({ error: message }, { status: 500 });
  }
}
