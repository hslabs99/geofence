import { NextResponse } from 'next/server';
import { query } from '@/lib/db';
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

export async function GET() {
  try {
    await ensureDriverUserSchema();
    const users = await query(
      'SELECT * FROM tbl_users ORDER BY userid ASC'
    );
    const mapped = (users as Record<string, unknown>[]).map(mapUserRow);
    return NextResponse.json({ users: mapped });
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    return NextResponse.json({ error: message }, { status: 500 });
  }
}

export async function POST(request: Request) {
  try {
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
    if (!email || typeof email !== 'string' || !email.trim()) {
      return NextResponse.json({ error: 'email required' }, { status: 400 });
    }
    if (!password || typeof password !== 'string' || password.length < 6) {
      return NextResponse.json({ error: 'password required, min 6 chars' }, { status: 400 });
    }
    await ensureDriverUserSchema();
    const uType = userTypeForStorage(userType);
    const cust = uType === 'Client' ? (customer?.trim() || null) : null;
    const rego = uType === 'Driver' ? (truckRego?.trim() || null) : null;
    const hashed = await bcrypt.hash(password, 10);
    const rows = await query(
      `INSERT INTO tbl_users (email, password, login_password, firstname, surname, phone, user_type, customer, truck_rego)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
       RETURNING *`,
      [email.trim().toLowerCase(), hashed, password, firstname?.trim() || null, surname?.trim() || null, phone?.trim() || null, uType, cust, rego]
    );
    const user = rows[0];
    if (!user) return NextResponse.json({ error: 'Insert failed' }, { status: 500 });
    return NextResponse.json({ user: mapUserRow(user as Record<string, unknown>) });
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    const code = (err as { code?: string }).code;
    if (code === '23505') {
      return NextResponse.json({ error: 'Email already exists' }, { status: 400 });
    }
    return NextResponse.json({ error: message }, { status: 500 });
  }
}
