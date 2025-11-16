// sync_contract_events_to_mysql.js
// Node 16+
// Listens for ContractEmitted events from a target contract and synchronizes DomainRegistered, ZoneUpdated, OwnershipTransferred into MySQL.
// Config is loaded from .env via dotenv

require('dotenv').config();
const { ApiPromise, WsProvider } = require('@polkadot/api');
const mysql = require('mysql2/promise');

const WS = process.env.WS_ENDPOINT;
const TARGET_CONTRACT = (process.env.CONTRACT_ADDRESS || '').toLowerCase();

if (!WS || !TARGET_CONTRACT) {
  console.error('Missing WS_ENDPOINT or CONTRACT_ADDRESS in .env');
  process.exit(1);
}

const DB_CONFIG = {
  host: process.env.MYSQL_HOST || '127.0.0.1',
  user: process.env.MYSQL_USER || 'root',
  password: process.env.MYSQL_PASS || '',
  database: process.env.MYSQL_DB || 'test',
  waitForConnections: true,
  connectionLimit: 5,
  queueLimit: 0,
};

function hexToU8a(hex) {
  if (!hex) return new Uint8Array();
  const h = hex.startsWith('0x') ? hex.slice(2) : hex;
  if (h.length % 2) return new Uint8Array();
  const u8 = new Uint8Array(h.length / 2);
  for (let i = 0; i < u8.length; i++) u8[i] = parseInt(h.substr(i * 2, 2), 16);
  return u8;
}

function u8aToStringTrim(u8a) {
  if (!u8a || u8a.length === 0) return '';
  let start = 0;
  if (u8a[0] !== 0 && u8a[0] < 0x20) start = 1;
  let end = u8a.length;
  while (end > start && u8a[end - 1] === 0) end--;
  const slice = u8a.slice(start, end);
  try { return Buffer.from(slice).toString('utf8'); } catch (e) { return ''; }
}

function extractPrintableFromHex(hex) {
  const h = hex && hex.startsWith('0x') ? hex.slice(2) : (hex || '');
  if (!h) return [];
  const buf = Buffer.from(h, 'hex');
  const out = [];
  let cur = [];
  for (let i = 0; i < buf.length; i++) {
    const b = buf[i];
    const printable = (b >= 0x20 && b <= 0x7e);
    if (printable) cur.push(b);
    else {
      if (cur.length >= 2) out.push(Buffer.from(cur).toString('utf8'));
      cur = [];
    }
  }
  if (cur.length >= 2) out.push(Buffer.from(cur).toString('utf8'));
  return Array.from(new Set(out));
}

function isIPv4(s) {
  return /^[0-9]{1,3}(\.[0-9]{1,3}){3}$/.test(s);
}

function normAddr(addr) {
  try {
    const s = addr.toString();
    return s.startsWith('0x') ? s.toLowerCase() : ('0x' + s.toLowerCase());
  } catch (e) {
    return String(addr).toLowerCase();
  }
}

async function ensureDomain(conn, domainName) {
  const insertSql = `INSERT IGNORE INTO domains (name, type) VALUES (?, 'NATIVE')`;
  const selectSql = `SELECT id FROM domains WHERE name = ? LIMIT 1`;
  await conn.execute(insertSql, [domainName]);
  const [rows] = await conn.execute(selectSql, [domainName]);
  if (Array.isArray(rows) && rows.length > 0) return rows[0].id;
  throw new Error('Failed to ensure domain row for ' + domainName);
}

async function upsertRecord(conn, domain_id, name, rtype, content, ttl = 3600) {
  const sql = `
    INSERT INTO records (domain_id, name, type, content, ttl)
    VALUES (?, ?, ?, ?, ?)
    ON DUPLICATE KEY UPDATE content = VALUES(content), ttl = VALUES(ttl)
  `;
  await conn.execute(sql, [domain_id, name, rtype, content, ttl]);
}

async function setDomainOwnerIfPossible(conn, domainName, ownerHex) {
  try {
    const updateSql = `UPDATE domains SET owner = ? WHERE name = ?`;
    const [res] = await conn.execute(updateSql, [ownerHex, domainName]);
    if (res.affectedRows === 0) {
      await ensureDomain(conn, domainName);
      await conn.execute(updateSql, [ownerHex, domainName]);
    }
  } catch (e) {
    if (e && e.code === 'ER_BAD_FIELD_ERROR') {
      await conn.execute(`
        CREATE TABLE IF NOT EXISTS domains_owners (
          domain_name VARCHAR(255) PRIMARY KEY,
          owner_address VARCHAR(66),
          updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
        ) ENGINE=InnoDB;
      `);
      await conn.execute(`
        INSERT INTO domains_owners (domain_name, owner_address)
        VALUES (?, ?)
        ON DUPLICATE KEY UPDATE owner_address = VALUES(owner_address)
      `, [domainName, ownerHex]);
    } else {
      console.warn('Error updating owner:', e.message);
    }
  }
}

function decodeTopicsUtf8(topics) {
  const out = [];
  for (let i = 1; i < topics.length; i++) {
    const t = topics[i];
    if (!t) { out.push(''); continue; }
    const u8 = hexToU8a(t);
    out.push(u8aToStringTrim(u8));
  }
  return out;
}

function normalizeDomainName(raw) {
  return raw;
}

async function main() {
  const provider = new WsProvider(WS);
  const api = await ApiPromise.create({ provider });

  console.log('Connected to', WS);
  console.log('Listening for emits from', TARGET_CONTRACT);

  const pool = await mysql.createPool(DB_CONFIG);

  api.query.system.events(async (events) => {
    for (const record of events) {
      try {
        const { event } = record;
        const section = event.section;
        const method = event.method;
        if (!(section === 'contracts' || section === 'revive')) continue;
        if (method !== 'ContractEmitted') continue;

        const raw = event.data;
        if (!raw || raw.length === 0) continue;
        const emitter = normAddr(raw[0]);
        if (emitter !== TARGET_CONTRACT) continue;

        // Extract topics/data
        let topics = [];
        let dataHex = null;
        try {
          const human = event.toHuman();
          if (human && human.data) {
            dataHex = human.data.data || null;
            topics = (human.data.topics || []).map(t => (typeof t === 'string' ? t : String(t)));
          }
        } catch (e) {}

        if (!dataHex) {
          if (raw.length === 3) {
            try {
              const a1 = raw[1].toJSON ? raw[1].toJSON() : null;
              const a2 = raw[2].toJSON ? raw[2].toJSON() : null;
              if (Array.isArray(a1)) {
                topics = a1;
                dataHex = raw[2].toHex ? raw[2].toHex() : raw[2].toString();
              } else if (Array.isArray(a2)) {
                topics = a2;
                dataHex = raw[1].toHex ? raw[1].toHex() : raw[1].toString();
              } else {
                dataHex = raw[1].toHex ? raw[1].toHex() : raw[1].toString();
                topics = Array.isArray(a2) ? a2 : [];
              }
            } catch (e) {
              dataHex = raw[1] && raw[1].toHex ? raw[1].toHex() : raw[1] && raw[1].toString ? raw[1].toString() : '0x';
              try { topics = raw[2] && raw[2].toJSON ? raw[2].toJSON() : []; } catch (_) { topics = []; }
            }
          } else if (raw.length === 2) {
            dataHex = raw[1] && raw[1].toHex ? raw[1].toHex() : (raw[1] && raw[1].toString ? raw[1].toString() : '0x');
          } else {
            const last = raw[raw.length - 1];
            dataHex = last && last.toHex ? last.toHex() : (last && last.toString ? last.toString() : '0x');
            if (raw.length > 1) {
              try { topics = raw[1] && raw[1].toJSON ? raw[1].toJSON() : []; } catch (e) { topics = []; }
            }
          }
        }

        topics = (topics || []).map(t => (typeof t === 'string' ? t : (t && t.toHex ? t.toHex() : String(t))));
        dataHex = dataHex || '0x';

        const topicFields = decodeTopicsUtf8(topics);
        const printable = extractPrintableFromHex(dataHex);

        // Identify event using heuristics (adapt if you provide metadata)
        let identified = null;

        if (topicFields.length >= 3) {
          identified = {
            type: 'ZoneUpdated',
            domain: normalizeDomainName(topicFields[0]),
            name: topicFields[1],
            value: topicFields[2] || (printable[1] || printable[0] || ''),
          };
        } else if (topicFields.length === 2) {
          const maybeOwner = topics[2] || printable.find(p => p.startsWith('0x') && p.length >= 42) || '';
          if (maybeOwner && /^0x[0-9a-fA-F]{40}$/.test(maybeOwner)) {
            identified = {
              type: 'OwnershipTransferred',
              domain: normalizeDomainName(topicFields[0]),
              new_owner: maybeOwner,
            };
          } else {
            identified = {
              type: 'DomainRegistered',
              domain: normalizeDomainName(topicFields[0]),
            };
          }
        } else if (printable.length === 2) {
          const [p0, p1] = printable;
          if (p1.includes(',')) {
            const [nameCandidate, valueCandidate] = p1.split(',', 2);
            identified = {
              type: 'ZoneUpdated',
              domain: normalizeDomainName(p0),
              name: nameCandidate || '',
              value: valueCandidate || '',
            };
          } else {
            identified = { type: 'DomainRegistered', domain: normalizeDomainName(p0) };
          }
        } else if (printable.length === 1) {
          identified = { type: 'DomainRegistered', domain: normalizeDomainName(printable[0]) };
        } else {
          console.log('Unrecognized emit payload. topics:', topics, 'data:', dataHex);
          continue;
        }

        // Apply DB changes
        const conn = await pool.getConnection();
        try {
          if (identified.type === 'DomainRegistered') {
            const domain_id = await ensureDomain(conn, identified.domain);
            console.log(`DomainRegistered -> ensured domain ${identified.domain} id=${domain_id}`);
          } else if (identified.type === 'ZoneUpdated') {
            const domain_id = await ensureDomain(conn, identified.domain);
            const name = identified.name || identified.domain;
            const value = identified.value || '';
            const rtype = isIPv4(value) ? 'A' : 'TXT';
            await upsertRecord(conn, domain_id, name, rtype, value, 3600);
            console.log(`ZoneUpdated -> domain=${identified.domain} name=${name} type=${rtype} content=${value}`);
          } else if (identified.type === 'OwnershipTransferred') {
            await ensureDomain(conn, identified.domain);
            await setDomainOwnerIfPossible(conn, identified.domain, identified.new_owner);
            console.log(`OwnershipTransferred -> domain=${identified.domain} new_owner=${identified.new_owner}`);
          }
        } catch (e) {
          console.error('DB operation failed:', e.message, 'payload:', identified);
        } finally {
          conn.release();
        }
      } catch (outerErr) {
        console.error('Error processing event:', outerErr.message);
      }
    }
  });

  process.on('SIGINT', async () => {
    console.log('Shutting down...');
    try { await pool.end(); } catch (e) {}
    process.exit(0);
  });
}

main().catch((err) => {
  console.error('Fatal:', err);
  process.exit(1);
});
