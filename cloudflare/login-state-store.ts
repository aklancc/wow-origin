import {
  PHONE_LOGIN_TTL_MS,
  QR_LOGIN_TTL_MS,
  type LoginStateStore,
  type LoginStateStores
} from '../src/loginState';
import type { SqlStorage } from './account-store';

type PendingState = { createdAt: number };

type StoredLoginStateRow = {
  token: string;
  value: string;
};

class DurableObjectLoginStateStore<T extends PendingState> implements LoginStateStore<T> {
  constructor(
    private readonly sql: SqlStorage,
    private readonly kind: 'qr' | 'phone'
  ) {}

  async get(key: string): Promise<T | undefined> {
    const row = this.sql.exec(
      'SELECT value FROM pending_login_states WHERE kind = ? AND token = ?',
      this.kind,
      key
    ).toArray?.()[0] as { value?: unknown } | undefined;
    if (!row || typeof row.value !== 'string') return undefined;
    return JSON.parse(row.value) as T;
  }

  async set(key: string, value: T): Promise<void> {
    this.sql.exec(
      `INSERT INTO pending_login_states (kind, token, value, created_at)
       VALUES (?, ?, ?, ?)
       ON CONFLICT(kind, token) DO UPDATE SET
         value = excluded.value,
         created_at = excluded.created_at`,
      this.kind,
      key,
      JSON.stringify(value),
      value.createdAt
    );
  }

  async delete(key: string): Promise<void> {
    this.sql.exec(
      'DELETE FROM pending_login_states WHERE kind = ? AND token = ?',
      this.kind,
      key
    );
  }

  async entries(): Promise<Array<[string, T]>> {
    const rows = this.sql.exec(
      'SELECT token, value FROM pending_login_states WHERE kind = ?',
      this.kind
    ).toArray?.() as StoredLoginStateRow[] | undefined;
    return (rows ?? []).flatMap((row) => {
      if (typeof row.token !== 'string' || typeof row.value !== 'string') return [];
      return [[row.token, JSON.parse(row.value) as T]];
    });
  }

  async cleanup(maxAgeMs: number, now: number = Date.now()): Promise<void> {
    this.sql.exec(
      'DELETE FROM pending_login_states WHERE kind = ? AND created_at < ?',
      this.kind,
      now - maxAgeMs
    );
  }
}

/** QR and phone login handshakes persisted in the Durable Object's SQLite storage. */
export function createDurableObjectLoginStateStores(sql: SqlStorage): LoginStateStores {
  sql.exec(`
    CREATE TABLE IF NOT EXISTS pending_login_states (
      kind TEXT NOT NULL,
      token TEXT NOT NULL,
      value TEXT NOT NULL,
      created_at INTEGER NOT NULL,
      PRIMARY KEY (kind, token)
    )
  `);
  sql.exec(
    'CREATE INDEX IF NOT EXISTS idx_pending_login_states_created_at ON pending_login_states (kind, created_at)'
  );

  const qr = new DurableObjectLoginStateStore<import('../src/loginState').PendingLogin>(sql, 'qr');
  const phone = new DurableObjectLoginStateStore<import('../src/loginState').PendingPhone>(sql, 'phone');

  return {
    qr,
    phone,
    async cleanup() {
      await qr.cleanup(QR_LOGIN_TTL_MS);
      await phone.cleanup(PHONE_LOGIN_TTL_MS);
    }
  };
}
