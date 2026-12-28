import crypto from 'crypto';
import express, { Request, Response } from 'express';
import fs from 'fs';
import http from 'http';
import path from 'path';
import { Server as SocketIOServer } from 'socket.io';
import { fileURLToPath } from 'url';
import { createServer as createViteServer } from 'vite';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const PORT = Number(process.env.PORT) || 3000;
const isProd = process.env.NODE_ENV === 'production';

const WORD_LIST = [
  'acorn', 'apple', 'apricot', 'autumn', 'banana', 'basket', 'beach', 'bell',
  'bench', 'berry', 'bird', 'blanket', 'blue', 'boat', 'book', 'breeze',
  'bridge', 'bright', 'brook', 'brush', 'bubble', 'bucket', 'button', 'calm',
  'camp', 'candle', 'canvas', 'castle', 'cedar', 'chair', 'chalk', 'cherry',
  'cloud', 'clover', 'coaster', 'coffee', 'collar', 'cookie', 'coral', 'cottage',
  'cozy', 'crayon', 'cup', 'daisy', 'desk', 'door', 'duck', 'early',
  'earth', 'elm', 'fern', 'field', 'flower', 'flute', 'forest', 'friday',
  'friendly', 'fun', 'garden', 'gate', 'gentle', 'giraffe', 'glad', 'grape',
  'grass', 'gravity', 'green', 'grove', 'guitar', 'happy', 'harbor', 'hat',
  'hill', 'honey', 'island', 'jacket', 'jam', 'jelly', 'july', 'june',
  'keep', 'kettle', 'kind', 'kite', 'kitten', 'koala', 'lake', 'lamp',
  'lantern', 'leaf', 'lemon', 'lime', 'maple', 'meadow', 'melon', 'mitten',
  'monday', 'morning', 'moss', 'mountain', 'mug', 'music', 'napkin', 'nest',
  'notebook', 'oak', 'ocean', 'olive', 'orange', 'orchid', 'otter', 'owl',
  'paint', 'panda', 'paper', 'park', 'path', 'peach', 'pear', 'pebble',
  'pencil', 'piano', 'picnic', 'pillow', 'pine', 'plate', 'play', 'plum',
  'pond', 'porch', 'puppy', 'purple', 'puzzle', 'rabbit', 'rain', 'ribbon',
  'river', 'robin', 'sail', 'scarf', 'seashell', 'simple', 'sky', 'smile',
  'snail', 'soap', 'sparrow', 'spoon', 'spring', 'squirrel', 'star', 'steady',
  'summer', 'sun', 'sunday', 'sunny', 'table', 'tea', 'teapot', 'thursday',
  'trail', 'tree', 'tuesday', 'tulip', 'turtle', 'valley', 'violet', 'walk',
  'warm', 'wave', 'window', 'winter', 'willow', 'yellow',
];

interface FreeAvatarItem {
  id: number;
  name: string;
}

const FREE_AVATAR_ITEMS: FreeAvatarItem[] = [
  { id: 48474313, name: 'Red Roblox Cap' },
  { id: 4819740796, name: 'Robox' },
  { id: 63690008, name: 'Pal Hair' },
  { id: 376524487, name: 'Blonde Spiked Hair' },
  { id: 376548738, name: 'Brown Charmer Hair' },
  { id: 62234425, name: 'Brown Hair' },
  { id: 451220849, name: 'Lavender Updo' },
  { id: 144076358, name: 'Blue and Black Motorcycle Shirt' },
  { id: 382538059, name: 'Green Jersey' },
  { id: 398633584, name: 'Denim Jacket with White Hoodie' },
  { id: 398634295, name: 'Pastel Starburst Top with Gray Jacket' },
  { id: 398635081, name: 'Blue Plaid Shirt' },
  { id: 4047884939, name: 'My Favorite Pizza Shirt' },
  { id: 382537569, name: 'Black Jeans' },
  { id: 144076760, name: 'Dark Green Jeans' },
  { id: 382537950, name: 'Jean Shorts with White Shoes' },
  { id: 398633812, name: 'Black Jeans with White Shoes' },
  { id: 398635338, name: 'Ripped Skater Pants' },
  { id: 382538503, name: 'Black Jeans with Sneakers' },
  { id: 398634487, name: 'Beautiful You Jeans' },
];

const USERNAME_REGEX = /^[a-zA-Z0-9_]{3,20}$/;
const PHRASE_TTL_MS = 10 * 60 * 1000;
const SESSION_TTL_MS = 30 * 24 * 60 * 60 * 1000;
const SESSION_MAX_AGE_SECONDS = Math.floor(SESSION_TTL_MS / 1000);
const SESSION_COOKIE_NAME = 'bl_session';
const RATE_WINDOW_MS = 60 * 1000;
const RATE_MAX_REQUESTS = 30;
const ALLOWED_AVATAR_HOST_REGEX = /^https:\/\/(tr|[tc][0-7])\.rbxcdn\.com\//;
const ALLOWED_ITEM_IMAGE_REGEX = /^https:\/\/static\.amvgg\.com\/items\/[a-zA-Z0-9%_.~()-]+\.webp$/i;
const AMVGG_SYNC_TTL_MS = 6 * 60 * 60 * 1000;
const AMVGG_VALUES_UNIT = 'ridePotionStraight';
const DEFAULT_RIDE_POTION_MULTIPLIER = 143;
const GIVEAWAY_DURATION_MS = 2 * 60 * 1000;

const OWNER_USER_IDS = new Set<number>([1217156548]); // pinkisnotsus_lol
const DATA_DIR = path.resolve(__dirname, '.data');
const USERS_FILE = path.join(DATA_DIR, 'users.json');
const SESSIONS_FILE = path.join(DATA_DIR, 'sessions.json');
const CHAT_FILE = path.join(DATA_DIR, 'chat.json');
const VALUES_FILE = path.join(DATA_DIR, 'values.json');
const MATCHES_FILE = path.join(DATA_DIR, 'matches.json');
const GIVEAWAYS_FILE = path.join(DATA_DIR, 'giveaways.json');
const AUDIT_FILE = path.join(DATA_DIR, 'audit.json');
const CHAT_HISTORY_LIMIT = 50;
const AUDIT_HISTORY_LIMIT = 500;
const CHAT_COOLDOWN_MS = 700;

interface AmvggPetValue {
  catalogId: string;
  name: string;
  value: number;
  imageUrl: string;
}

interface InventoryItem {
  id: string;
  catalogId?: string;
  name: string;
  value: number;
  imageUrl: string;
}

interface StoredMatch {
  id: number;
  starterId: number;
  starterUsername: string;
  starterAvatarUrl: string;
  starterSide: 0 | 1;
  starterItems: InventoryItem[];
  starterValue: number;
  minJoinValue: number;
  maxJoinValue: number;
  status: 'open' | 'completed';
  playerId?: number;
  playerUsername?: string;
  playerAvatarUrl?: string;
  playerItems?: InventoryItem[];
  playerValue?: number;
  winnerSide?: 0 | 1;
  winnerId?: number;
  createdAt: number;
  completedAt?: number;
}

interface StoredGiveaway {
  id: number;
  starterId: number;
  starterUsername: string;
  starterAvatarUrl: string;
  item: InventoryItem;
  participants: Array<{ userId: number; username: string }>;
  status: 'open' | 'ended';
  winnerId?: number;
  winnerUsername?: string;
  createdAt: number;
  endsAt: number;
}

interface ChatMessage {
  id: string;
  userid: number;
  displayname: string;
  rank: number;
  thumbnail: string;
  message: string;
  timestamp: number;
}

interface PublicPlaceTarget {
  universeId: number;
  rootPlaceId: number;
  name: string;
  configureUrl: string;
  placeConfigureUrl: string;
}

interface PendingVerification {
  mode: 'bio' | 'avatar';
  userId: number;
  username: string;
  displayName: string;
  phrase?: string;
  targetPlace?: PublicPlaceTarget | null;
  itemId?: number;
  itemName?: string;
  expiresAt: number;
}

interface StoredUser {
  userId: number;
  username: string;
  displayName: string;
  avatarUrl: string;
  role?: 'owner' | 'user';
  banned?: boolean;
  banReason?: string;
  bannedAt?: number;
  mutedUntil?: number;
  muteReason?: string;
  profit: number;
  inventory: InventoryItem[];
  history: Array<{
    timestamp: string;
    text: string;
  }>;
  createdAt: number;
  updatedAt: number;
}

interface StoredSession {
  userId: number;
  createdAt: number;
  expiresAt: number;
}

type AuditCategory = 'match' | 'giveaway' | 'admin' | 'auth' | 'security' | 'chat';

interface AuditLogEntry {
  id: string;
  timestamp: number;
  category: AuditCategory;
  actorId: number;
  actorUsername: string;
  action: string;
  details: string;
}

const pendingVerifications = new Map<string, PendingVerification>();
const lastPhraseByUser = new Map<string, string>();
const lastItemByUser = new Map<string, number>();
const usersStore = new Map<number, StoredUser>();
const sessionsStore = new Map<string, StoredSession>();
const chatHistory: ChatMessage[] = [];
const auditLogs: AuditLogEntry[] = [];
const petValuesList: AmvggPetValue[] = [];
const petValuesByCatalogId = new Map<string, AmvggPetValue>();
const petValuesByNameLower = new Map<string, AmvggPetValue>();
let lastValuesSyncedAt = 0;
const matchesStore = new Map<number, StoredMatch>();
let nextMatchId = 1;
const giveawaysStore = new Map<number, StoredGiveaway>();
let nextGiveawayId = 1;
const rateLimits = new Map<string, { count: number; resetAt: number }>();
const lockQueues = new Map<string, Promise<void>>();

function isOwnerUser(userId: number): boolean {
  return OWNER_USER_IDS.has(userId);
}

async function withLocks<T>(keys: string[], fn: () => Promise<T> | T): Promise<T> {
  const sorted = Array.from(new Set(keys)).sort();
  if (sorted.length === 0) {
    return await fn();
  }
  const acquireOne = async (key: string): Promise<() => void> => {
    const prev = lockQueues.get(key) || Promise.resolve();
    let release!: () => void;
    const next = new Promise<void>((resolve) => {
      release = resolve;
    });
    const chained = prev.then(() => next);
    lockQueues.set(key, chained);
    await prev;
    return () => {
      release();
      if (lockQueues.get(key) === chained) {
        lockQueues.delete(key);
      }
    };
  };

  const releases: Array<() => void> = [];
  try {
    for (const key of sorted) {
      releases.push(await acquireOne(key));
    }
    return await fn();
  } finally {
    for (let i = releases.length - 1; i >= 0; i--) {
      releases[i]();
    }
  }
}

function dedupeInventoryItems(items: InventoryItem[]): InventoryItem[] {
  const seen = new Set<string>();
  const clean: InventoryItem[] = [];
  for (const item of items) {
    if (!item || typeof item.id !== 'string' || !item.id || seen.has(item.id)) continue;
    seen.add(item.id);
    clean.push(item);
  }
  return clean;
}

function hashSessionToken(token: string): string {
  return crypto.createHash('sha256').update(token).digest('hex');
}

function ensureDataDir() {
  if (!fs.existsSync(DATA_DIR)) {
    fs.mkdirSync(DATA_DIR, { recursive: true, mode: 0o700 });
  }
}

function writeJsonAtomic(filePath: string, data: unknown) {
  ensureDataDir();
  const tmpPath = `${filePath}.${process.pid}.${Date.now()}.tmp`;
  fs.writeFileSync(tmpPath, JSON.stringify(data), { encoding: 'utf-8', mode: 0o600 });
  fs.renameSync(tmpPath, filePath);
}

function persistUsers() {
  try {
    writeJsonAtomic(USERS_FILE, Object.fromEntries(usersStore.entries()));
  } catch (err) {
    console.error('Failed to persist users store:', err);
  }
}

function persistSessions() {
  try {
    writeJsonAtomic(SESSIONS_FILE, Object.fromEntries(sessionsStore.entries()));
  } catch (err) {
    console.error('Failed to persist sessions store:', err);
  }
}

function loadPersistentStores() {
  try {
    if (fs.existsSync(USERS_FILE)) {
      const raw = JSON.parse(fs.readFileSync(USERS_FILE, 'utf-8')) as Record<string, StoredUser>;
      for (const [, user] of Object.entries(raw)) {
        if (user && typeof user.userId === 'number' && typeof user.username === 'string') {
          user.inventory = dedupeInventoryItems(Array.isArray(user.inventory) ? user.inventory : []);
          user.history = Array.isArray(user.history) ? user.history : [];
          user.role = isOwnerUser(user.userId) ? 'owner' : 'user';
          user.banned = Boolean(user.banned) && !isOwnerUser(user.userId);
          user.mutedUntil = !isOwnerUser(user.userId) && typeof user.mutedUntil === 'number' ? user.mutedUntil : 0;
          usersStore.set(user.userId, user);
        }
      }
    }
  } catch (err) {
    console.error('Failed to load users store:', err);
  }

  try {
    if (fs.existsSync(SESSIONS_FILE)) {
      const now = Date.now();
      const raw = JSON.parse(fs.readFileSync(SESSIONS_FILE, 'utf-8')) as Record<string, StoredSession>;
      let pruned = false;
      for (const [tokenHash, session] of Object.entries(raw)) {
        const linkedUser = session ? usersStore.get(session.userId) : undefined;
        if (
          session &&
          typeof session.userId === 'number' &&
          typeof session.expiresAt === 'number' &&
          session.expiresAt > now &&
          linkedUser &&
          !linkedUser.banned
        ) {
          sessionsStore.set(tokenHash, session);
        } else {
          pruned = true;
        }
      }
      if (pruned) {
        persistSessions();
      }
    }
  } catch (err) {
    console.error('Failed to load sessions store:', err);
  }
  try {
    if (fs.existsSync(CHAT_FILE)) {
      const raw = JSON.parse(fs.readFileSync(CHAT_FILE, 'utf-8')) as ChatMessage[];
      if (Array.isArray(raw)) {
        const recent = raw
          .filter(
            (m) =>
              m &&
              typeof m.id === 'string' &&
              typeof m.displayname === 'string' &&
              typeof m.message === 'string'
          )
          .slice(-CHAT_HISTORY_LIMIT)
          .map((m) => ({
            ...m,
            rank: isOwnerUser(m.userid) ? 2 : m.rank || 0,
          }));
        chatHistory.push(...recent);
      }
    }
  } catch (err) {
    console.error('Failed to load chat history:', err);
  }
  try {
    if (fs.existsSync(VALUES_FILE)) {
      const raw = JSON.parse(fs.readFileSync(VALUES_FILE, 'utf-8')) as {
        unit?: string;
        syncedAt?: number;
        items?: AmvggPetValue[];
      };
      if (raw?.unit === AMVGG_VALUES_UNIT) {
        if (typeof raw?.syncedAt === 'number') {
          lastValuesSyncedAt = raw.syncedAt;
        }
        if (Array.isArray(raw?.items)) {
          setPetValuesCache(raw.items);
        }
      }
    }
  } catch (err) {
    console.error('Failed to load values cache:', err);
  }
  try {
    if (fs.existsSync(MATCHES_FILE)) {
      const raw = JSON.parse(fs.readFileSync(MATCHES_FILE, 'utf-8')) as StoredMatch[];
      if (Array.isArray(raw)) {
        for (const m of raw) {
          if (m && typeof m.id === 'number' && typeof m.starterId === 'number') {
            matchesStore.set(m.id, m);
            if (m.id >= nextMatchId) {
              nextMatchId = m.id + 1;
            }
          }
        }
      }
    }
  } catch (err) {
    console.error('Failed to load matches store:', err);
  }
  try {
    if (fs.existsSync(GIVEAWAYS_FILE)) {
      const raw = JSON.parse(fs.readFileSync(GIVEAWAYS_FILE, 'utf-8')) as StoredGiveaway[];
      if (Array.isArray(raw)) {
        for (const g of raw) {
          if (g && typeof g.id === 'number' && typeof g.starterId === 'number') {
            giveawaysStore.set(g.id, g);
            if (g.id >= nextGiveawayId) {
              nextGiveawayId = g.id + 1;
            }
          }
        }
      }
    }
  } catch (err) {
    console.error('Failed to load giveaways store:', err);
  }
  try {
    if (fs.existsSync(AUDIT_FILE)) {
      const raw = JSON.parse(fs.readFileSync(AUDIT_FILE, 'utf-8')) as AuditLogEntry[];
      if (Array.isArray(raw)) {
        auditLogs.push(
          ...raw
            .filter((e) => e && typeof e.id === 'string' && typeof e.action === 'string')
            .slice(0, AUDIT_HISTORY_LIMIT)
        );
      }
    }
  } catch (err) {
    console.error('Failed to load audit log:', err);
  }
}

function roundValue(n: number): number {
  const num = Number(n);
  if (!Number.isFinite(num)) return 0;
  return num >= 0 ? Math.floor(num) : Math.ceil(num);
}

function setPetValuesCache(items: AmvggPetValue[]) {
  petValuesList.length = 0;
  petValuesByCatalogId.clear();
  petValuesByNameLower.clear();
  for (const item of items) {
    if (
      item &&
      typeof item.catalogId === 'string' &&
      typeof item.name === 'string' &&
      typeof item.value === 'number' &&
      Number.isFinite(item.value) &&
      item.value >= 1 &&
      ALLOWED_ITEM_IMAGE_REGEX.test(item.imageUrl)
    ) {
      const normalized: AmvggPetValue = {
        ...item,
        value: Math.floor(item.value),
      };
      petValuesList.push(normalized);
      petValuesByCatalogId.set(normalized.catalogId, normalized);
      petValuesByNameLower.set(normalized.name.toLowerCase(), normalized);
    }
  }
}

function buildAmvggImageUrl(petName: string): string {
  const clean = petName.replace(/[^a-zA-Z0-9 _\-().,&]/g, '').trim();
  return `https://static.amvgg.com/items/${encodeURIComponent(clean)}.webp`;
}

function persistValues() {
  try {
    writeJsonAtomic(VALUES_FILE, {
      unit: AMVGG_VALUES_UNIT,
      syncedAt: lastValuesSyncedAt,
      items: petValuesList,
    });
  } catch (err) {
    console.error('Failed to persist values cache:', err);
  }
}

function persistMatches() {
  try {
    writeJsonAtomic(MATCHES_FILE, Array.from(matchesStore.values()));
  } catch (err) {
    console.error('Failed to persist matches store:', err);
  }
}

function persistGiveaways() {
  try {
    writeJsonAtomic(GIVEAWAYS_FILE, Array.from(giveawaysStore.values()));
  } catch (err) {
    console.error('Failed to persist giveaways store:', err);
  }
}

function persistChatHistory() {
  try {
    writeJsonAtomic(CHAT_FILE, chatHistory.slice(-CHAT_HISTORY_LIMIT));
  } catch (err) {
    console.error('Failed to persist chat history:', err);
  }
}

function persistAuditLogs() {
  try {
    writeJsonAtomic(AUDIT_FILE, auditLogs.slice(0, AUDIT_HISTORY_LIMIT));
  } catch (err) {
    console.error('Failed to persist audit logs:', err);
  }
}

function recordAudit(
  category: AuditCategory,
  actorId: number,
  actorUsername: string,
  action: string,
  details: string
) {
  auditLogs.unshift({
    id: crypto.randomUUID(),
    timestamp: Date.now(),
    category,
    actorId,
    actorUsername,
    action,
    details: String(details || '').slice(0, 300),
  });
  if (auditLogs.length > AUDIT_HISTORY_LIMIT) {
    auditLogs.length = AUDIT_HISTORY_LIMIT;
  }
  persistAuditLogs();
}

async function fetchAmvggRidePotMultiplier(html: string): Promise<number> {
  try {
    const pageChunkMatch = html.match(/src="(\/_next\/static\/chunks\/app\/values\/pets\/page-[^"]+\.js)"/);
    if (pageChunkMatch && pageChunkMatch[1]) {
      const chunkRes = await fetch(`https://amvgg.com${pageChunkMatch[1]}`, {
        method: 'GET',
        headers: { 'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)' },
        signal: AbortSignal.timeout(8000),
      });
      if (chunkRes.ok) {
        const js = await chunkRes.text();
        const factorMatch = js.match(/"ridePotion"\s*===\s*[a-zA-Z_$][\w$]*\s*\?\s*(\d+(?:\.\d+)?)/);
        if (factorMatch && factorMatch[1]) {
          const parsed = Number(factorMatch[1]);
          if (Number.isFinite(parsed) && parsed > 0) {
            return parsed;
          }
        }
      }
    }
  } catch {
    // Fall back to verified AMVGG ride potion multiplier
  }
  return DEFAULT_RIDE_POTION_MULTIPLIER;
}

function toStraightRidePotValue(rawBaseless: number, ridePotMultiplier: number): number {
  if (!Number.isFinite(rawBaseless) || rawBaseless <= 0) return 0;
  const amvggRidePot = Math.round(20 * (ridePotMultiplier * rawBaseless)) / 20;
  return Math.floor(amvggRidePot);
}

async function syncAmvggValues(force = false): Promise<AmvggPetValue[]> {
  if (!force && petValuesList.length > 0 && Date.now() - lastValuesSyncedAt < AMVGG_SYNC_TTL_MS) {
    return petValuesList;
  }

  try {
    const res = await fetch('https://amvgg.com/values/pets', {
      method: 'GET',
      headers: {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)',
        Accept: 'text/html',
      },
      signal: AbortSignal.timeout(15000),
    });
    if (!res.ok) {
      throw new Error(`AMVGG HTTP ${res.status}`);
    }
    const html = await res.text();
    const ridePotMultiplier = await fetchAmvggRidePotMultiplier(html);

    const pushRegex = /self\.__next_f\.push\(\[1,"((?:[^"\\]|\\.)*)"\]\)<\/script>/g;
    let decodedBiggest = '';
    let m: RegExpExecArray | null;
    while ((m = pushRegex.exec(html)) !== null) {
      if (m[1].length > decodedBiggest.length) {
        decodedBiggest = m[1];
      }
    }
    if (!decodedBiggest) {
      throw new Error('Could not find AMVGG payload');
    }
    const decoded = JSON.parse(`"${decodedBiggest}"`) as string;
    const keyMarker = '"pets":';
    const keyIdx = decoded.indexOf(keyMarker);
    if (keyIdx === -1) {
      throw new Error('Could not locate pets array in AMVGG payload');
    }
    const arrStart = decoded.indexOf('[', keyIdx + keyMarker.length);
    let depth = 0;
    let arrEnd = arrStart;
    for (let i = arrStart; i < decoded.length; i++) {
      const ch = decoded[i];
      if (ch === '[') depth += 1;
      else if (ch === ']') {
        depth -= 1;
        if (depth === 0) {
          arrEnd = i + 1;
          break;
        }
      }
    }
    const rawPets = JSON.parse(decoded.slice(arrStart, arrEnd)) as Array<{
      id?: string;
      name?: string;
      regularValue?: string | number;
      neonValue?: string | number;
      megaValue?: string | number;
    }>;

    const synced: AmvggPetValue[] = [];
    for (const pet of rawPets) {
      if (!pet || typeof pet.id !== 'string' || typeof pet.name !== 'string') continue;
      const baseName = pet.name.trim();
      if (!baseName) continue;
      const imageUrl = buildAmvggImageUrl(baseName);
      if (!ALLOWED_ITEM_IMAGE_REGEX.test(imageUrl)) continue;

      const regVal = toStraightRidePotValue(Number(pet.regularValue), ridePotMultiplier);
      if (regVal >= 1) {
        synced.push({
          catalogId: `${pet.id}:fr`,
          name: baseName,
          value: regVal,
          imageUrl,
        });
      }

      const neonVal = toStraightRidePotValue(Number(pet.neonValue), ridePotMultiplier);
      if (neonVal >= 1) {
        synced.push({
          catalogId: `${pet.id}:nfr`,
          name: `Neon ${baseName}`,
          value: neonVal,
          imageUrl,
        });
      }

      const megaVal = toStraightRidePotValue(Number(pet.megaValue), ridePotMultiplier);
      if (megaVal >= 1) {
        synced.push({
          catalogId: `${pet.id}:mfr`,
          name: `Mega ${baseName}`,
          value: megaVal,
          imageUrl,
        });
      }
    }

    if (synced.length > 0) {
      lastValuesSyncedAt = Date.now();
      setPetValuesCache(synced);
      persistValues();
    }
  } catch (err) {
    console.error('Failed to sync AMVGG values:', err);
  }
  return petValuesList;
}

function syncUserInventoryValues() {
  if (petValuesList.length === 0) return;
  let updatedUsers = false;
  for (const user of usersStore.values()) {
    let userChanged = false;
    user.inventory = user.inventory.map((item) => {
      const catalogMatch =
        (item.catalogId ? petValuesByCatalogId.get(item.catalogId) : undefined) ||
        petValuesByNameLower.get(item.name.toLowerCase());
      if (catalogMatch && (item.value !== catalogMatch.value || item.imageUrl !== catalogMatch.imageUrl)) {
        userChanged = true;
        return {
          ...item,
          catalogId: catalogMatch.catalogId,
          name: catalogMatch.name,
          value: catalogMatch.value,
          imageUrl: catalogMatch.imageUrl,
        };
      }
      const straight = Math.floor(Number(item.value) || 0);
      if (straight !== item.value) {
        userChanged = true;
        return { ...item, value: straight };
      }
      return item;
    });
    if (userChanged) {
      user.updatedAt = Date.now();
      usersStore.set(user.userId, user);
      updatedUsers = true;
    }
  }
  if (updatedUsers) {
    persistUsers();
  }

  let updatedMatches = false;
  for (const match of matchesStore.values()) {
    if (match.status !== 'open') continue;
    let changed = false;
    match.starterItems = match.starterItems.map((item) => {
      const catalogMatch =
        (item.catalogId ? petValuesByCatalogId.get(item.catalogId) : undefined) ||
        petValuesByNameLower.get(item.name.toLowerCase());
      if (catalogMatch && (item.value !== catalogMatch.value || item.imageUrl !== catalogMatch.imageUrl)) {
        changed = true;
        return {
          ...item,
          catalogId: catalogMatch.catalogId,
          name: catalogMatch.name,
          value: catalogMatch.value,
          imageUrl: catalogMatch.imageUrl,
        };
      }
      return item;
    });
    const newStarterValue = roundValue(match.starterItems.reduce((sum, i) => sum + i.value, 0));
    const newMin = Math.max(1, Math.floor(newStarterValue * 0.95));
    const newMax = Math.max(newStarterValue, Math.floor(newStarterValue * 1.05));
    if (
      changed ||
      match.starterValue !== newStarterValue ||
      match.minJoinValue !== newMin ||
      match.maxJoinValue !== newMax
    ) {
      match.starterValue = newStarterValue;
      match.minJoinValue = newMin;
      match.maxJoinValue = newMax;
      matchesStore.set(match.id, match);
      updatedMatches = true;
    }
  }
  if (updatedMatches) {
    persistMatches();
  }

  let updatedGiveaways = false;
  for (const g of giveawaysStore.values()) {
    if (g.status !== 'open') continue;
    const catalogMatch =
      (g.item.catalogId ? petValuesByCatalogId.get(g.item.catalogId) : undefined) ||
      petValuesByNameLower.get(g.item.name.toLowerCase());
    if (catalogMatch && (g.item.value !== catalogMatch.value || g.item.imageUrl !== catalogMatch.imageUrl)) {
      g.item = {
        ...g.item,
        catalogId: catalogMatch.catalogId,
        name: catalogMatch.name,
        value: catalogMatch.value,
        imageUrl: catalogMatch.imageUrl,
      };
      giveawaysStore.set(g.id, g);
      updatedGiveaways = true;
    }
  }
  if (updatedGiveaways) {
    persistGiveaways();
  }
}

function seedRequestedUserPet() {
  if (petValuesList.length === 0) return;
  for (const user of usersStore.values()) {
    if (user.username.toLowerCase() !== 'pinkisnotsus_lol') continue;
    const hasOpenMatch = Array.from(matchesStore.values()).some(
      (m) => m.status === 'open' && m.starterId === user.userId
    );
    const hasOpenGiveaway = Array.from(giveawaysStore.values()).some(
      (g) => g.status === 'open' && g.starterId === user.userId
    );
    if (user.inventory.length === 0 && !hasOpenMatch && !hasOpenGiveaway && user.history.length === 0) {
      const pet =
        petValuesByNameLower.get('bat dragon') ||
        petValuesByNameLower.get('frost dragon') ||
        petValuesList[0];
      if (pet) {
        user.inventory.push({
          id: crypto.randomUUID(),
          catalogId: pet.catalogId,
          name: pet.name,
          value: pet.value,
          imageUrl: pet.imageUrl,
        });
        user.updatedAt = Date.now();
        usersStore.set(user.userId, user);
        persistUsers();
      }
    }
  }
}

loadPersistentStores();

const COMMON_TLDS =
  'com|net|org|gg|io|co|me|xyz|tv|ly|tk|ml|ga|cf|gq|info|biz|app|dev|site|online|store|shop|club|cc|ru|uk|de|fr|ca|au|us|in|br|jp|kr|to|vc|ws|su|ai|sh|be';

const LINK_PATTERNS: RegExp[] = [
  /https?:\/\/[^\s<>"{}|\\^`[\]]+/gi,
  /\bwww\.[^\s<>"{}|\\^`[\]]+/gi,
  /\b(?:discord|dsc|bit|tinyurl|youtu|youtube|twitch|tiktok|instagram|telegram|grabify|iplogger|roblox)\s*\.\s*(?:gg|com|io|me|ly|be|tv|net|org)(?:\s*\/\s*[^\s]*)?/gi,
  new RegExp(
    `\\b[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\\.[a-z0-9-]+)*\\.(?:${COMMON_TLDS})(?:\\/[^\\s]*)?\\b`,
    'gi'
  ),
];

const UNBOUNDED_PROFANITY_PARTS = [
  'fuck', 'fucj', 'fvck', 'phuck', 'shit', 'shyt', 'bitch', 'biatch', 'cunt',
  'whore', 'slut', 'nigg', 'faggot', 'faggit', 'retard', 'penis', 'vagina',
  'dildo', 'porn', 'hentai', 'blowjob', 'handjob', 'jackoff', 'jerkoff',
  'masturbat', 'orgasm', 'cumming', 'motherfucker', 'bullshit', 'dipshit',
  'dumbass', 'jackass', 'asshole', 'bastard', 'wanker', 'bollocks',
  'cocksucker', 'pedophile', 'pedo', 'rapist', 'nsfw', 'onlyfans', 'cumshot',
];

const BOUNDED_PROFANITY_WORDS = [
  'ass', 'asses', 'azz', 'fag', 'fags', 'fuk', 'fuq', 'fck', 'fvk', 'phuk',
  'cock', 'cocks', 'cok', 'dick', 'dicks', 'dik', 'dck', 'pussy', 'pussies',
  'puss', 'slut', 'sluts', 'slt', 'cum', 'cums', 'jizz', 'tit', 'tits',
  'titty', 'titties', 'boob', 'boobs', 'hoe', 'hoes', 'thot', 'thots', 'skank',
  'twat', 'prick', 'pricks', 'sex', 'sexy', 'sx', 'seggs', 'horny', 'nude',
  'nudes', 'naked', 'rape', 'raped', 'raping', 'kys', 'kms', 'stfu', 'gtfo',
  'wtf', 'af', 'lmfao', 'lmao', 'bitchy', 'btch', 'cnt', 'shitty', 'sht',
  'fucking', 'fucked', 'fucker', 'fuckers', 'nig', 'niga', 'nga', 'ngr',
  'milf', 'bdsm', 'anal', 'clit', 'semen', 'sperm', 'loli', 'shota',
];

const LEET_MAP: Record<string, string> = {
  '@': 'a',
  '4': 'a',
  '8': 'b',
  '3': 'e',
  '1': 'i',
  '!': 'i',
  '|': 'i',
  '0': 'o',
  '$': 's',
  '5': 's',
  '7': 't',
  '+': 't',
  '2': 'z',
};

function normalizeLeetToken(token: string): string {
  let out = '';
  for (const ch of token.toLowerCase()) {
    if (LEET_MAP[ch]) {
      out += LEET_MAP[ch];
    } else if (/[a-z]/.test(ch)) {
      out += ch;
    }
  }
  return out;
}

function collapseRepeats(s: string): string {
  return s.replace(/(.)\1{2,}/g, '$1$1').replace(/(.)\1+/g, '$1');
}

function isProfaneToken(rawToken: string): boolean {
  const norm = normalizeLeetToken(rawToken);
  if (!norm) return false;
  const collapsed = collapseRepeats(norm);

  for (const stem of UNBOUNDED_PROFANITY_PARTS) {
    if (norm.includes(stem) || collapsed.includes(stem)) {
      return true;
    }
  }
  for (const word of BOUNDED_PROFANITY_WORDS) {
    if (norm === word || collapsed === word) {
      return true;
    }
  }
  return false;
}

function filterChatMessage(raw: string): string {
  let text = raw.replace(/[\u200B-\u200D\uFEFF]/g, '');

  // 1. Tag links / domains / Discord invites
  for (const regex of LINK_PATTERNS) {
    text = text.replace(regex, (match) => '#'.repeat(match.length));
  }

  // 2. Tag spaced/obfuscated profanity (e.g., "f u c k", "s h i t", "b i t c h")
  const spacedPatterns = [
    /\bf[\s._*-]*u[\s._*-]*c[\s._*-]*k\b/gi,
    /\bs[\s._*-]*h[\s._*-]*i[\s._*-]*t\b/gi,
    /\bb[\s._*-]*i[\s._*-]*t[\s._*-]*c[\s._*-]*h\b/gi,
    /\bc[\s._*-]*u[\s._*-]*n[\s._*-]*t\b/gi,
    /\bn[\s._*-]*i[\s._*-]*g[\s._*-]*g[\s._*-]*(?:a|e[\s._*-]*r)\b/gi,
    /\bf[\s._*-]*a[\s._*-]*g[\s._*-]*(?:g[\s._*-]*o[\s._*-]*t)?\b/gi,
    /\bk[\s._*-]*y[\s._*-]*s\b/gi,
    /\bkill\s+your\s*self\b/gi,
  ];
  for (const pattern of spacedPatterns) {
    text = text.replace(pattern, (match) => '#'.repeat(match.length));
  }

  // 3. Tag token-level profanity & leetspeak variants (preserving surrounding spaces/punctuation)
  text = text.replace(/\S+/g, (token) => {
    const cleanLeadTrail = token.replace(/^[^a-zA-Z0-9@$!|*]+|[^a-zA-Z0-9@$!|*]+$/g, '');
    if (cleanLeadTrail && isProfaneToken(cleanLeadTrail)) {
      return token.replace(cleanLeadTrail, '#'.repeat(cleanLeadTrail.length));
    }
    const subParts = token.split(/([._*\-/\\]+)/);
    if (subParts.length > 1) {
      let changed = false;
      const rebuilt = subParts.map((part) => {
        if (part && !/^[._*\-/\\]+$/.test(part) && isProfaneToken(part)) {
          changed = true;
          return '#'.repeat(part.length);
        }
        return part;
      });
      if (changed) return rebuilt.join('');
    }
    return token;
  });

  return text;
}

function pickFreeAvatarItem(wornIds: Set<number>, previousItemId?: number): FreeAvatarItem {
  const notWornNotPrev = FREE_AVATAR_ITEMS.filter((item) => !wornIds.has(item.id) && item.id !== previousItemId);
  if (notWornNotPrev.length > 0) {
    return notWornNotPrev[crypto.randomInt(notWornNotPrev.length)];
  }
  const notWorn = FREE_AVATAR_ITEMS.filter((item) => !wornIds.has(item.id));
  if (notWorn.length > 0) {
    return notWorn[crypto.randomInt(notWorn.length)];
  }
  const notPrev = FREE_AVATAR_ITEMS.filter((item) => item.id !== previousItemId);
  if (notPrev.length > 0) {
    return notPrev[crypto.randomInt(notPrev.length)];
  }
  return FREE_AVATAR_ITEMS[crypto.randomInt(FREE_AVATAR_ITEMS.length)];
}

function getCatalogUrl(itemId: number): string {
  const safeId = Math.floor(Math.abs(itemId));
  return `https://www.roblox.com/catalog/${safeId}`;
}

function generateVerificationPhrase(previousPhrase?: string): string {
  for (let attempt = 0; attempt < 5; attempt++) {
    const chosen: string[] = [];
    const used = new Set<string>();
    while (chosen.length < 6) {
      const word = WORD_LIST[crypto.randomInt(WORD_LIST.length)];
      if (!used.has(word)) {
        used.add(word);
        chosen.push(word);
      }
    }
    const phrase = chosen.join(' ');
    if (phrase !== previousPhrase) {
      return phrase;
    }
  }
  return WORD_LIST.slice(0, 6).join(' ');
}

function getClientIp(req: Request): string {
  const forwarded = req.headers['x-forwarded-for'];
  if (typeof forwarded === 'string' && forwarded.length > 0) {
    return forwarded.split(',')[0].trim();
  }
  return req.socket.remoteAddress || 'unknown';
}

function checkRateLimit(key: string): boolean {
  const now = Date.now();
  const entry = rateLimits.get(key);
  if (!entry || now > entry.resetAt) {
    rateLimits.set(key, { count: 1, resetAt: now + RATE_WINDOW_MS });
    return true;
  }
  if (entry.count >= RATE_MAX_REQUESTS) {
    return false;
  }
  entry.count += 1;
  return true;
}

function cleanupExpired() {
  const now = Date.now();
  for (const [k, v] of pendingVerifications.entries()) {
    if (now > v.expiresAt) pendingVerifications.delete(k);
  }
  let removedSessions = false;
  for (const [k, v] of sessionsStore.entries()) {
    if (now > v.expiresAt) {
      sessionsStore.delete(k);
      removedSessions = true;
    }
  }
  if (removedSessions) {
    persistSessions();
  }
  for (const [k, v] of rateLimits.entries()) {
    if (now > v.resetAt) rateLimits.delete(k);
  }
}

setInterval(cleanupExpired, 60 * 1000).unref();

function parseCookieHeader(raw: string | undefined): Record<string, string> {
  const cookies: Record<string, string> = {};
  if (!raw || typeof raw !== 'string') return cookies;
  for (const part of raw.split(';')) {
    const idx = part.indexOf('=');
    if (idx === -1) continue;
    const key = part.slice(0, idx).trim();
    const val = part.slice(idx + 1).trim();
    if (key) {
      try {
        cookies[key] = decodeURIComponent(val);
      } catch {
        cookies[key] = val;
      }
    }
  }
  return cookies;
}

function parseCookies(req: Request): Record<string, string> {
  return parseCookieHeader(req.headers.cookie);
}

function resolveUserFromCookieHeader(cookieHeader: string | undefined): StoredUser | null {
  const cookies = parseCookieHeader(cookieHeader);
  const token = cookies[SESSION_COOKIE_NAME];
  if (!token || !/^[a-f0-9]{64}$/.test(token)) return null;
  const tokenHash = hashSessionToken(token);
  const session = sessionsStore.get(tokenHash);
  if (!session || Date.now() > session.expiresAt) return null;
  return usersStore.get(session.userId) || null;
}

function isHttpsRequest(req: Request): boolean {
  const forwarded = req.headers['x-forwarded-proto'];
  if (typeof forwarded === 'string' && forwarded.split(',')[0].trim() === 'https') {
    return true;
  }
  return Boolean(req.secure);
}

function setSessionCookie(req: Request, res: Response, token: string) {
  const attrs = [
    `${SESSION_COOKIE_NAME}=${encodeURIComponent(token)}`,
    'Path=/',
    `Max-Age=${SESSION_MAX_AGE_SECONDS}`,
    'HttpOnly',
    isHttpsRequest(req) ? 'SameSite=None; Secure; Partitioned' : 'SameSite=Lax',
  ];
  res.setHeader('Set-Cookie', attrs.join('; '));
}

function clearSessionCookie(req: Request, res: Response) {
  const attrs = [
    `${SESSION_COOKIE_NAME}=`,
    'Path=/',
    'Max-Age=0',
    'HttpOnly',
    isHttpsRequest(req) ? 'SameSite=None; Secure; Partitioned' : 'SameSite=Lax',
  ];
  res.setHeader('Set-Cookie', attrs.join('; '));
}

function extractSessionToken(req: Request): string | null {
  const cookies = parseCookies(req);
  const cookieToken = cookies[SESSION_COOKIE_NAME];
  if (cookieToken && /^[a-f0-9]{64}$/.test(cookieToken)) {
    return cookieToken;
  }
  const header = req.headers.authorization;
  if (!header || typeof header !== 'string') return null;
  if (!header.startsWith('Bearer ')) return null;
  const token = header.slice(7).trim();
  return /^[a-f0-9]{64}$/.test(token) ? token : null;
}

function sanitizeUser(user: StoredUser) {
  const owner = isOwnerUser(user.userId);
  return {
    userId: user.userId,
    username: user.username,
    displayName: user.displayName,
    avatarUrl: user.avatarUrl,
    isOwner: owner,
    role: owner ? 'owner' : 'user',
    banned: !owner && Boolean(user.banned),
    banReason: !owner ? user.banReason || '' : '',
    mutedUntil: !owner && typeof user.mutedUntil === 'number' ? user.mutedUntil : 0,
    muteReason: !owner ? user.muteReason || '' : '',
    profit: user.profit,
    inventory: user.inventory,
    history: user.history,
  };
}

async function lookupRobloxUser(username: string): Promise<{ id: number; name: string; displayName: string } | null> {
  const res = await fetch('https://users.roblox.com/v1/usernames/users', {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      Accept: 'application/json',
      'Cache-Control': 'no-cache',
    },
    body: JSON.stringify({
      usernames: [username],
      excludeBannedUsers: true,
    }),
    signal: AbortSignal.timeout(8000),
  });

  if (!res.ok) {
    throw new Error(`Roblox username lookup failed (${res.status})`);
  }

  const data = (await res.json()) as {
    data?: Array<{ id?: number; name?: string; displayName?: string }>;
  };

  const match = data.data?.[0];
  if (!match || typeof match.id !== 'number' || typeof match.name !== 'string') {
    return null;
  }

  return {
    id: match.id,
    name: match.name,
    displayName: typeof match.displayName === 'string' && match.displayName.length > 0 ? match.displayName : match.name,
  };
}

interface BioFetchResult {
  bio: string;
  available: boolean;
  reason?: string;
}

async function fetchRobloxBio(userId: number): Promise<BioFetchResult> {
  const numericId = Math.floor(Math.abs(userId));
  if (!Number.isSafeInteger(numericId) || numericId <= 0) {
    throw new Error('Invalid Roblox user ID');
  }

  // 1. Official Roblox Open Cloud v2 Users API (supports reading profile descriptions with an API key)
  const openCloudKey = (process.env.ROBLOX_OPEN_CLOUD_KEY || '').trim();
  if (openCloudKey.length > 0) {
    const cloudRes = await fetch(`https://apis.roblox.com/cloud/v2/users/${numericId}`, {
      method: 'GET',
      headers: {
        Accept: 'application/json',
        'x-api-key': openCloudKey,
        'Cache-Control': 'no-cache',
      },
      signal: AbortSignal.timeout(8000),
    });

    if (cloudRes.ok) {
      const cloudData = (await cloudRes.json()) as Record<string, unknown>;
      if (typeof cloudData.description === 'string') {
        return { bio: cloudData.description, available: true };
      }
      if (typeof cloudData.about === 'string') {
        return { bio: cloudData.about, available: true };
      }
      return {
        bio: '',
        available: false,
        reason: 'Roblox did not return a description for this profile. Make sure your bio is saved and set to public.',
      };
    }
  }

  // 2. Authenticated Roblox session cookie fallback (ROBLOX_COOKIE = .ROBLOSECURITY value)
  const robloxCookie = (process.env.ROBLOX_COOKIE || '').trim();
  if (robloxCookie.length > 0) {
    try {
      const profileRes = await fetch('https://apis.roblox.com/profile-platform-api/v1/profiles/get', {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Accept: 'application/json',
          Cookie: `.ROBLOSECURITY=${robloxCookie}`,
          'Cache-Control': 'no-cache',
        },
        body: JSON.stringify({
          profileId: String(numericId),
          profileType: 'User',
          components: [{ component: 'About' }],
        }),
        signal: AbortSignal.timeout(8000),
      });
      if (profileRes.ok) {
        const profileData = (await profileRes.json()) as {
          components?: {
            About?: {
              description?: string;
            };
          };
        };
        const desc = profileData.components?.About?.description;
        if (typeof desc === 'string') {
          return { bio: desc, available: true };
        }
      }
    } catch {
      // Fall through to Users v1 with cookie
    }

    try {
      const cookieUsersRes = await fetch(`https://users.roblox.com/v1/users/${numericId}`, {
        method: 'GET',
        headers: {
          Accept: 'application/json',
          Cookie: `.ROBLOSECURITY=${robloxCookie}`,
          'Cache-Control': 'no-cache',
        },
        signal: AbortSignal.timeout(8000),
      });
      if (cookieUsersRes.ok) {
        const cookieData = (await cookieUsersRes.json()) as Record<string, unknown>;
        if (typeof cookieData.description === 'string') {
          return { bio: cookieData.description, available: true };
        }
      }
    } catch {
      // Fall through to unauthenticated check
    }
  }

  // 3. Unauthenticated Profile Platform About / legacy public Users v1 endpoint
  try {
    const publicProfileRes = await fetch('https://apis.roblox.com/profile-platform-api/v1/profiles/get', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Accept: 'application/json',
        'Cache-Control': 'no-cache',
      },
      body: JSON.stringify({
        profileId: String(numericId),
        profileType: 'User',
        components: [{ component: 'About' }],
      }),
      signal: AbortSignal.timeout(8000),
    });
    if (publicProfileRes.ok) {
      const publicProfileData = (await publicProfileRes.json()) as {
        components?: {
          About?: {
            description?: string;
          };
        };
      };
      const desc = publicProfileData.components?.About?.description;
      if (typeof desc === 'string') {
        return { bio: desc, available: true };
      }
    }
  } catch {
    // Fall through
  }

  const res = await fetch(`https://users.roblox.com/v1/users/${numericId}`, {
    method: 'GET',
    headers: {
      Accept: 'application/json',
      'Cache-Control': 'no-cache',
      Pragma: 'no-cache',
    },
    signal: AbortSignal.timeout(8000),
  });

  if (!res.ok) {
    throw new Error(`Roblox profile lookup failed (${res.status})`);
  }

  const data = (await res.json()) as Record<string, unknown>;
  if (Object.prototype.hasOwnProperty.call(data, 'description') && typeof data.description === 'string') {
    return { bio: data.description, available: true };
  }

  return {
    bio: '',
    available: false,
    reason:
      openCloudKey.length > 0
        ? 'Could not read your Roblox bio using the configured Open Cloud key. Check that the key has Users v2 read permission.'
        : robloxCookie.length > 0
          ? 'Could not read your Roblox bio using the configured ROBLOX_COOKIE. Check that the cookie is valid and your bio is visible.'
          : 'Roblox hides profile descriptions from unauthenticated requests.',
  };
}

function hasBioSecretConfigured(): boolean {
  return (
    (process.env.ROBLOX_OPEN_CLOUD_KEY || '').trim().length > 0 ||
    (process.env.ROBLOX_COOKIE || '').trim().length > 0
  );
}

interface PublicExperienceEntry {
  universeId: number;
  rootPlaceId: number;
  name: string;
  description: string;
}

async function fetchUserPublicExperiences(userId: number): Promise<PublicExperienceEntry[]> {
  const numericId = Math.floor(Math.abs(userId));
  if (!Number.isSafeInteger(numericId) || numericId <= 0) {
    return [];
  }

  try {
    const res = await fetch(
      `https://games.roblox.com/v2/users/${numericId}/games?accessFilter=2&limit=50&sortOrder=Asc`,
      {
        method: 'GET',
        headers: {
          Accept: 'application/json',
          'Cache-Control': 'no-cache',
          Pragma: 'no-cache',
        },
        signal: AbortSignal.timeout(8000),
      }
    );
    if (!res.ok) return [];
    const data = (await res.json()) as {
      data?: Array<{
        id?: number;
        name?: string;
        description?: string | null;
        rootPlace?: { id?: number };
      }>;
    };
    const out: PublicExperienceEntry[] = [];
    for (const g of data.data || []) {
      if (typeof g.id === 'number' && Number.isSafeInteger(g.id)) {
        const rootPlaceId = typeof g.rootPlace?.id === 'number' && Number.isSafeInteger(g.rootPlace.id) ? g.rootPlace.id : 0;
        out.push({
          universeId: g.id,
          rootPlaceId,
          name: typeof g.name === 'string' ? g.name : 'Starter Place',
          description: typeof g.description === 'string' ? g.description : '',
        });
      }
    }
    return out;
  } catch {
    return [];
  }
}

function buildTargetPlace(experiences: PublicExperienceEntry[]): PublicPlaceTarget | null {
  if (experiences.length === 0) return null;
  const preferred = experiences[0];
  return {
    universeId: preferred.universeId,
    rootPlaceId: preferred.rootPlaceId,
    name: preferred.name,
    configureUrl: `https://create.roblox.com/dashboard/creations/experiences/${preferred.universeId}/configure`,
    placeConfigureUrl:
      preferred.rootPlaceId > 0
        ? `https://create.roblox.com/dashboard/creations/experiences/${preferred.universeId}/places/${preferred.rootPlaceId}/configure`
        : `https://create.roblox.com/dashboard/creations/experiences/${preferred.universeId}/configure`,
  };
}

async function fetchUserPhraseSources(userId: number): Promise<{
  texts: string[];
  targetPlace: PublicPlaceTarget | null;
  hasPublicPlace: boolean;
}> {
  const texts: string[] = [];

  if (hasBioSecretConfigured()) {
    try {
      const bioResult = await fetchRobloxBio(userId);
      if (bioResult.available && bioResult.bio) {
        texts.push(bioResult.bio);
      }
    } catch {
      // Ignore bio errors and still verify public experiences
    }
  }

  const experiences = await fetchUserPublicExperiences(userId);
  const targetPlace = buildTargetPlace(experiences);

  for (const exp of experiences) {
    if (exp.description) texts.push(exp.description);
    if (exp.name) texts.push(exp.name);
  }

  if (experiences.length > 0) {
    const universeIds = experiences.slice(0, 20).map((e) => e.universeId);
    try {
      const gamesRes = await fetch(`https://games.roblox.com/v1/games?universeIds=${universeIds.join(',')}`, {
        method: 'GET',
        headers: {
          Accept: 'application/json',
          'Cache-Control': 'no-cache',
          Pragma: 'no-cache',
        },
        signal: AbortSignal.timeout(8000),
      });
      if (gamesRes.ok) {
        const gamesData = (await gamesRes.json()) as {
          data?: Array<{ name?: string; description?: string | null }>;
        };
        for (const g of gamesData.data || []) {
          if (typeof g.description === 'string' && g.description) texts.push(g.description);
          if (typeof g.name === 'string' && g.name) texts.push(g.name);
        }
      }
    } catch {
      // Fallback already captured above
    }

    const rootPlaceIds = experiences
      .map((e) => e.rootPlaceId)
      .filter((id) => id > 0)
      .slice(0, 3);
    await Promise.all(
      rootPlaceIds.map(async (placeId) => {
        try {
          const assetRes = await fetch(`https://economy.roblox.com/v2/assets/${placeId}/details`, {
            method: 'GET',
            headers: {
              Accept: 'application/json',
              'Cache-Control': 'no-cache',
              Pragma: 'no-cache',
            },
            signal: AbortSignal.timeout(8000),
          });
          if (assetRes.ok) {
            const assetData = (await assetRes.json()) as { Name?: string; Description?: string | null };
            if (typeof assetData.Description === 'string' && assetData.Description) {
              texts.push(assetData.Description);
            }
            if (typeof assetData.Name === 'string' && assetData.Name) {
              texts.push(assetData.Name);
            }
          }
        } catch {
          // Ignore individual asset detail errors
        }
      })
    );
  }

  return {
    texts,
    targetPlace,
    hasPublicPlace: experiences.length > 0,
  };
}

async function fetchCurrentlyWearingAssetIds(userId: number): Promise<Set<number>> {
  const numericId = Math.floor(Math.abs(userId));
  if (!Number.isSafeInteger(numericId) || numericId <= 0) {
    throw new Error('Invalid Roblox user ID');
  }

  // 1. Primary: Profile Platform API (unauthenticated, reliably returns CurrentlyWearing)
  try {
    const res = await fetch('https://apis.roblox.com/profile-platform-api/v1/profiles/get', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Accept: 'application/json',
        'Cache-Control': 'no-cache',
        Pragma: 'no-cache',
      },
      body: JSON.stringify({
        profileId: String(numericId),
        profileType: 'User',
        components: [{ component: 'CurrentlyWearing' }],
      }),
      signal: AbortSignal.timeout(8000),
    });

    if (res.ok) {
      const data = (await res.json()) as {
        components?: {
          CurrentlyWearing?: {
            assets?: Array<{ assetId?: number }>;
          };
        };
      };
      const assets = data.components?.CurrentlyWearing?.assets;
      if (Array.isArray(assets)) {
        const ids = new Set<number>();
        for (const entry of assets) {
          if (typeof entry.assetId === 'number' && Number.isSafeInteger(entry.assetId)) {
            ids.add(entry.assetId);
          }
        }
        return ids;
      }
    }
  } catch {
    // Fall through to legacy endpoint
  }

  // 2. Fallback: Avatar currently-wearing endpoint
  const fallbackRes = await fetch(`https://avatar.roblox.com/v1/users/${numericId}/currently-wearing`, {
    method: 'GET',
    headers: {
      Accept: 'application/json',
      'Cache-Control': 'no-cache',
      Pragma: 'no-cache',
    },
    signal: AbortSignal.timeout(8000),
  });

  if (!fallbackRes.ok) {
    throw new Error(`Roblox currently-wearing lookup failed (${fallbackRes.status})`);
  }

  const fallbackData = (await fallbackRes.json()) as { assetIds?: unknown[] };
  const ids = new Set<number>();
  if (Array.isArray(fallbackData.assetIds)) {
    for (const id of fallbackData.assetIds) {
      if (typeof id === 'number' && Number.isSafeInteger(id)) {
        ids.add(id);
      }
    }
  }
  return ids;
}

async function fetchRobloxAvatarUrl(userId: number): Promise<string> {
  const numericId = Math.floor(Math.abs(userId));
  if (!Number.isSafeInteger(numericId) || numericId <= 0) {
    return '';
  }

  for (let attempt = 0; attempt < 2; attempt++) {
    try {
      const res = await fetch(
        `https://thumbnails.roblox.com/v1/users/avatar-headshot?userIds=${numericId}&size=150x150&format=Png&isCircular=false`,
        {
          method: 'GET',
          headers: { Accept: 'application/json' },
          signal: AbortSignal.timeout(8000),
        }
      );

      if (res.ok) {
        const data = (await res.json()) as {
          data?: Array<{ imageUrl?: string; state?: string }>;
        };
        const url = data.data?.[0]?.imageUrl;
        if (typeof url === 'string' && ALLOWED_AVATAR_HOST_REGEX.test(url)) {
          return url;
        }
      }
    } catch {
      // retry once below
    }
    if (attempt === 0) {
      await new Promise((r) => setTimeout(r, 300));
    }
  }
  return '';
}

async function ensureUserAvatar(user: StoredUser): Promise<string> {
  if (ALLOWED_AVATAR_HOST_REGEX.test(user.avatarUrl)) {
    return user.avatarUrl;
  }
  const fetched = await fetchRobloxAvatarUrl(user.userId);
  if (fetched) {
    user.avatarUrl = fetched;
    user.updatedAt = Date.now();
    usersStore.set(user.userId, user);
    persistUsers();

    let updatedChat = false;
    for (const msg of chatHistory) {
      if (msg.userid === user.userId && !ALLOWED_AVATAR_HOST_REGEX.test(msg.thumbnail)) {
        msg.thumbnail = fetched;
        updatedChat = true;
      }
    }
    if (updatedChat) {
      persistChatHistory();
    }
  }
  return user.avatarUrl;
}

async function startServer() {
  const app = express();
  app.set('trust proxy', 1);
  app.use(express.json({ limit: '16kb' }));
  app.use(express.urlencoded({ extended: false, limit: '16kb' }));

  app.use((_req, res, next) => {
    res.setHeader('X-Content-Type-Options', 'nosniff');
    res.setHeader('Referrer-Policy', 'strict-origin-when-cross-origin');
    next();
  });

  // CSRF same-origin enforcement on state-changing API requests carrying Origin/Referer
  app.use('/api', (req: Request, res: Response, next) => {
    if (req.method === 'GET' || req.method === 'HEAD' || req.method === 'OPTIONS') {
      next();
      return;
    }
    const originHeader = req.headers.origin;
    if (typeof originHeader === 'string' && originHeader.length > 0) {
      try {
        const originHost = new URL(originHeader).host.toLowerCase();
        const rawHost = String(req.headers['x-forwarded-host'] || req.headers.host || '')
          .split(',')[0]
          .trim()
          .toLowerCase();
        if (rawHost && originHost !== rawHost) {
          recordAudit('security', 0, 'System', 'Blocked cross-origin request', `${req.method} ${req.path} from ${originHost}`);
          res.status(403).json({ error: 'Invalid request origin.' });
          return;
        }
      } catch {
        res.status(403).json({ error: 'Invalid request origin.' });
        return;
      }
    }
    next();
  });

  let disconnectBannedUser: (userId: number, reason: string) => void = () => {};

  function revokeSessionsForUser(userId: number) {
    let removed = false;
    for (const [tokenHash, session] of sessionsStore.entries()) {
      if (session.userId === userId) {
        sessionsStore.delete(tokenHash);
        removed = true;
      }
    }
    if (removed) {
      persistSessions();
    }
  }

  app.post('/api/auth/login', async (req: Request, res: Response) => {
    const clientIp = getClientIp(req);
    if (!checkRateLimit(`login:${clientIp}`)) {
      res.status(429).json({ status: 'error', error: 'Too many requests. Please wait a moment and try again.' });
      return;
    }

    const rawUsername = req.body?.username;
    if (typeof rawUsername !== 'string') {
      res.status(400).json({ status: 'error', error: 'Please enter a valid Roblox username.' });
      return;
    }

    const username = rawUsername.trim();
    if (!USERNAME_REGEX.test(username)) {
      res.status(400).json({ status: 'error', error: 'Invalid Roblox username (3-20 letters, numbers, or underscores).' });
      return;
    }

    const key = username.toLowerCase();
    const forceFresh = req.body?.fresh === true;
    const useBioMode = true;

    try {
      const existing = pendingVerifications.get(key);
      const now = Date.now();

      // Step 1: First attempt in a modal (fresh=true) or no valid pending challenge -> issue a brand-new challenge
      if (forceFresh || !existing || now > existing.expiresAt) {
        const user = await lookupRobloxUser(username);
        if (!user) {
          res.status(404).json({ status: 'error', error: 'Roblox user not found.' });
          return;
        }

        if (useBioMode) {
          const prevPhrase = existing?.phrase || lastPhraseByUser.get(key);
          const phrase = generateVerificationPhrase(prevPhrase);
          lastPhraseByUser.set(key, phrase);
          const experiences = await fetchUserPublicExperiences(user.id);
          const targetPlace = buildTargetPlace(experiences);
          const bioSupported = hasBioSecretConfigured();

          pendingVerifications.set(key, {
            mode: 'bio',
            userId: user.id,
            username: user.name,
            displayName: user.displayName,
            phrase,
            targetPlace,
            expiresAt: now + PHRASE_TTL_MS,
          });

          res.status(200).json({
            status: 'verify',
            mode: 'bio',
            username: user.name,
            userId: user.id,
            phrase,
            bioSupported,
            hasPublicPlace: experiences.length > 0,
            targetPlace,
          });
          return;
        }

        // Keyless live verification: ask user to wear a free classic Roblox item they are not currently wearing
        const wornIds = await fetchCurrentlyWearingAssetIds(user.id);
        const prevItemId = existing?.itemId ?? lastItemByUser.get(key);
        const item = pickFreeAvatarItem(wornIds, prevItemId);
        lastItemByUser.set(key, item.id);
        pendingVerifications.set(key, {
          mode: 'avatar',
          userId: user.id,
          username: user.name,
          displayName: user.displayName,
          itemId: item.id,
          itemName: item.name,
          expiresAt: now + PHRASE_TTL_MS,
        });

        res.status(200).json({
          status: 'verify',
          mode: 'avatar',
          username: user.name,
          userId: user.id,
          item: {
            id: item.id,
            name: item.name,
            url: getCatalogUrl(item.id),
          },
        });
        return;
      }

      // Step 2: Verify ownership against Roblox live API
      if (existing.mode === 'bio' && existing.phrase) {
        const bioSupported = hasBioSecretConfigured();
        const sources = await fetchUserPhraseSources(existing.userId);
        const normalizedPhrase = existing.phrase.toLowerCase();
        const matched = sources.texts.some((txt) =>
          txt.toLowerCase().replace(/\s+/g, ' ').trim().includes(normalizedPhrase)
        );

        if (!matched) {
          res.status(200).json({
            status: 'verify',
            mode: 'bio',
            username: existing.username,
            userId: existing.userId,
            phrase: existing.phrase,
            bioSupported,
            hasPublicPlace: sources.hasPublicPlace,
            targetPlace: sources.targetPlace || existing.targetPlace || null,
            notFound: true,
          });
          return;
        }
      } else if (existing.mode === 'avatar' && typeof existing.itemId === 'number' && existing.itemName) {
        const wornIds = await fetchCurrentlyWearingAssetIds(existing.userId);
        if (!wornIds.has(existing.itemId)) {
          res.status(200).json({
            status: 'verify',
            mode: 'avatar',
            username: existing.username,
            userId: existing.userId,
            item: {
              id: existing.itemId,
              name: existing.itemName,
              url: getCatalogUrl(existing.itemId),
            },
            notFound: true,
          });
          return;
        }
      } else {
        pendingVerifications.delete(key);
        res.status(400).json({ status: 'error', error: 'Verification expired. Please try again.' });
        return;
      }

      // Verified! Clear pending challenge, fetch avatar, upsert persistent user & session.
      pendingVerifications.delete(key);
      const existingBefore = usersStore.get(existing.userId);
      if (existingBefore && existingBefore.banned && !isOwnerUser(existingBefore.userId)) {
        recordAudit(
          'security',
          existingBefore.userId,
          existingBefore.username,
          'Blocked banned login',
          existingBefore.banReason || 'Account banned'
        );
        res.status(403).json({
          status: 'error',
          error: existingBefore.banReason
            ? `Your account is banned: ${existingBefore.banReason}`
            : 'Your account has been banned.',
        });
        return;
      }

      const avatarUrl = await fetchRobloxAvatarUrl(existing.userId);
      const userRecord = await withLocks([`user:${existing.userId}`], () => {
        const current = usersStore.get(existing.userId);
        const owner = isOwnerUser(existing.userId);
        const updated: StoredUser = current
          ? {
              ...current,
              username: existing.username,
              displayName: existing.displayName,
              avatarUrl: avatarUrl || current.avatarUrl,
              role: owner ? 'owner' : 'user',
              updatedAt: now,
            }
          : {
              userId: existing.userId,
              username: existing.username,
              displayName: existing.displayName,
              avatarUrl,
              role: owner ? 'owner' : 'user',
              banned: false,
              banReason: '',
              mutedUntil: 0,
              muteReason: '',
              profit: 0,
              inventory: [],
              history: [],
              createdAt: now,
              updatedAt: now,
            };
        usersStore.set(updated.userId, updated);
        persistUsers();
        return updated;
      });

      const token = crypto.randomBytes(32).toString('hex');
      const tokenHash = hashSessionToken(token);
      sessionsStore.set(tokenHash, {
        userId: userRecord.userId,
        createdAt: now,
        expiresAt: now + SESSION_TTL_MS,
      });
      persistSessions();
      setSessionCookie(req, res, token);
      recordAudit('auth', userRecord.userId, userRecord.username, 'Logged in', `Verified via Roblox phrase`);

      res.status(200).json({
        status: 'verified',
        user: sanitizeUser(userRecord),
      });
    } catch {
      res.status(502).json({
        status: 'error',
        error: 'Could not reach Roblox right now. Please try again in a moment.',
      });
    }
  });

  app.post('/api/auth/cancel', (req: Request, res: Response) => {
    const rawUsername = req.body?.username;
    if (typeof rawUsername === 'string') {
      const key = rawUsername.trim().toLowerCase();
      if (key) {
        pendingVerifications.delete(key);
      }
    }
    res.status(200).json({ status: 'cancelled' });
  });

  app.get('/api/auth/me', async (req: Request, res: Response) => {
    const token = extractSessionToken(req);
    if (!token) {
      res.status(401).json({ error: 'Not authenticated.' });
      return;
    }

    const tokenHash = hashSessionToken(token);
    const session = sessionsStore.get(tokenHash);
    if (!session || Date.now() > session.expiresAt) {
      if (session) {
        sessionsStore.delete(tokenHash);
        persistSessions();
      }
      clearSessionCookie(req, res);
      res.status(401).json({ error: 'Session expired.' });
      return;
    }

    const userRecord = usersStore.get(session.userId);
    if (!userRecord || (userRecord.banned && !isOwnerUser(userRecord.userId))) {
      sessionsStore.delete(tokenHash);
      persistSessions();
      clearSessionCookie(req, res);
      res.status(userRecord?.banned ? 403 : 401).json({
        error: userRecord?.banned
          ? userRecord.banReason
            ? `Banned: ${userRecord.banReason}`
            : 'Your account has been banned.'
          : 'Session expired.',
      });
      return;
    }

    await ensureUserAvatar(userRecord);
    res.status(200).json({ user: sanitizeUser(userRecord) });
  });

  app.post('/api/auth/logout', (req: Request, res: Response) => {
    const token = extractSessionToken(req);
    if (token) {
      const tokenHash = hashSessionToken(token);
      const session = sessionsStore.get(tokenHash);
      if (session) {
        const u = usersStore.get(session.userId);
        if (u) {
          recordAudit('auth', u.userId, u.username, 'Logged out', 'User signed out');
        }
      }
      if (sessionsStore.delete(tokenHash)) {
        persistSessions();
      }
    }
    clearSessionCookie(req, res);
    res.status(200).json({ status: 'success' });
  });

  function getAuthenticatedUserFromRequest(req: Request): StoredUser | null {
    const token = extractSessionToken(req);
    if (!token) return null;
    const tokenHash = hashSessionToken(token);
    const session = sessionsStore.get(tokenHash);
    if (!session || Date.now() > session.expiresAt) return null;
    const user = usersStore.get(session.userId) || null;
    if (!user) return null;
    if (user.banned && !isOwnerUser(user.userId)) return null;
    return user;
  }

  function requireOwner(req: Request, res: Response): StoredUser | null {
    const user = getAuthenticatedUserFromRequest(req);
    if (!user) {
      res.status(401).json({ error: 'Authentication required.' });
      return null;
    }
    if (!isOwnerUser(user.userId)) {
      recordAudit('security', user.userId, user.username, 'Blocked admin access', `${req.method} ${req.path}`);
      res.status(403).json({ error: 'Owner permissions required.' });
      return null;
    }
    return user;
  }

  let emitMatchSocket: (event: string, payload: unknown) => void = () => {};

  function resolveCatalogItem(item: InventoryItem): InventoryItem {
    const match =
      (item.catalogId ? petValuesByCatalogId.get(item.catalogId) : undefined) ||
      petValuesByNameLower.get(item.name.toLowerCase());
    if (match) {
      return {
        id: item.id,
        catalogId: match.catalogId,
        name: match.name,
        value: match.value,
        imageUrl: match.imageUrl,
      };
    }
    return item;
  }

  function sanitizeMatchForClient(m: StoredMatch) {
    return {
      id: m.id,
      starterId: m.starterId,
      starterUsername: m.starterUsername,
      starterAvatarUrl: m.starterAvatarUrl,
      starterSide: m.starterSide,
      starterItems: m.starterItems,
      starterValue: m.starterValue,
      minJoinValue: m.minJoinValue,
      maxJoinValue: m.maxJoinValue,
      status: m.status,
      playerId: m.playerId,
      playerUsername: m.playerUsername,
      playerAvatarUrl: m.playerAvatarUrl,
      playerItems: m.playerItems,
      playerValue: m.playerValue,
      winnerSide: m.winnerSide,
      winnerId: m.winnerId,
      createdAt: m.createdAt,
    };
  }

  app.get('/api/matches', (_req: Request, res: Response) => {
    const openMatches = Array.from(matchesStore.values())
      .filter((m) => m.status === 'open')
      .sort((a, b) => b.createdAt - a.createdAt)
      .map(sanitizeMatchForClient);
    res.status(200).json({ matches: openMatches });
  });

  app.post('/api/matches/create', async (req: Request, res: Response) => {
    const user = getAuthenticatedUserFromRequest(req);
    if (!user) {
      res.status(401).json({ error: 'You must be logged in to create a match.' });
      return;
    }
    if (!checkRateLimit(`match:${user.userId}`)) {
      res.status(429).json({ error: 'Too many requests. Please slow down.' });
      return;
    }

    const side = Number(req.body?.side);
    if (side !== 0 && side !== 1) {
      res.status(400).json({ error: 'Invalid coinflip side selected.' });
      return;
    }

    const rawItemIds = req.body?.itemIds;
    if (!Array.isArray(rawItemIds) || rawItemIds.length === 0 || rawItemIds.length > 8) {
      res.status(400).json({ error: 'Select between 1 and 8 items.' });
      return;
    }

    const requestedIds = new Set<string>();
    for (const id of rawItemIds) {
      if (typeof id !== 'string' || !id.trim()) {
        res.status(400).json({ error: 'Invalid item selection.' });
        return;
      }
      requestedIds.add(id.trim());
    }
    if (requestedIds.size !== rawItemIds.length) {
      res.status(400).json({ error: 'Duplicate item in selection.' });
      return;
    }

    const avatarUrl = await ensureUserAvatar(user);

    const outcome = await withLocks([`user:${user.userId}`], () => {
      const freshUser = usersStore.get(user.userId);
      if (!freshUser || (freshUser.banned && !isOwnerUser(freshUser.userId))) {
        return { error: 'Account unavailable.', status: 403 as const };
      }

      const selectedItems: InventoryItem[] = [];
      const remainingItems: InventoryItem[] = [];
      for (const invItem of dedupeInventoryItems(freshUser.inventory)) {
        if (requestedIds.has(invItem.id)) {
          selectedItems.push(resolveCatalogItem(invItem));
        } else {
          remainingItems.push(invItem);
        }
      }

      if (selectedItems.length !== requestedIds.size) {
        recordAudit(
          'security',
          freshUser.userId,
          freshUser.username,
          'Blocked duplicate/missing item match create',
          `Requested ${requestedIds.size} items, matched ${selectedItems.length}`
        );
        return { error: 'One or more selected items are no longer in your inventory.', status: 400 as const };
      }

      const starterValue = roundValue(selectedItems.reduce((sum, item) => sum + item.value, 0));
      if (starterValue < 1) {
        return { error: 'Match value must be at least 1.', status: 400 as const };
      }

      const minJoinValue = Math.max(1, Math.floor(starterValue * 0.95));
      const maxJoinValue = Math.max(starterValue, Math.floor(starterValue * 1.05));
      const now = Date.now();
      const match: StoredMatch = {
        id: nextMatchId++,
        starterId: freshUser.userId,
        starterUsername: freshUser.username,
        starterAvatarUrl: ALLOWED_AVATAR_HOST_REGEX.test(avatarUrl) ? avatarUrl : '',
        starterSide: side as 0 | 1,
        starterItems: selectedItems,
        starterValue,
        minJoinValue,
        maxJoinValue,
        status: 'open',
        createdAt: now,
      };

      freshUser.inventory = remainingItems;
      freshUser.updatedAt = now;
      usersStore.set(freshUser.userId, freshUser);
      matchesStore.set(match.id, match);
      persistUsers();
      persistMatches();
      recordAudit(
        'match',
        freshUser.userId,
        freshUser.username,
        `Created match #${match.id}`,
        `${selectedItems.map((i) => i.name).join(', ')} (${starterValue} Value, ${side === 1 ? 'Heads' : 'Tails'})`
      );
      return { match, user: freshUser };
    });

    if ('error' in outcome) {
      res.status(outcome.status ?? 400).json({ error: outcome.error });
      return;
    }

    const safeMatch = sanitizeMatchForClient(outcome.match);
    emitMatchSocket('new game', safeMatch);

    res.status(200).json({
      status: 'ok',
      match: safeMatch,
      user: sanitizeUser(outcome.user),
    });
  });

  app.post('/api/matches/cancel', async (req: Request, res: Response) => {
    const user = getAuthenticatedUserFromRequest(req);
    if (!user) {
      res.status(401).json({ error: 'You must be logged in.' });
      return;
    }

    const gameId = Number(req.body?.gameId);
    if (!Number.isInteger(gameId) || gameId <= 0) {
      res.status(404).json({ error: 'Match not found.' });
      return;
    }

    const outcome = await withLocks([`user:${user.userId}`, `match:${gameId}`], () => {
      const match = matchesStore.get(gameId);
      if (!match || match.status !== 'open') {
        return { error: 'Match not found.', status: 404 as const };
      }
      if (match.starterId !== user.userId) {
        return { error: 'You can only cancel your own matches.', status: 403 as const };
      }
      const freshUser = usersStore.get(user.userId);
      if (!freshUser) {
        return { error: 'User not found.', status: 404 as const };
      }

      matchesStore.delete(match.id);
      freshUser.inventory = dedupeInventoryItems([...freshUser.inventory, ...match.starterItems]);
      freshUser.updatedAt = Date.now();
      usersStore.set(freshUser.userId, freshUser);
      persistUsers();
      persistMatches();
      recordAudit(
        'match',
        freshUser.userId,
        freshUser.username,
        `Cancelled match #${match.id}`,
        `Refunded ${match.starterItems.map((i) => i.name).join(', ')} (${match.starterValue} Value)`
      );
      return { matchId: match.id, user: freshUser };
    });

    if ('error' in outcome) {
      res.status(outcome.status ?? 400).json({ error: outcome.error });
      return;
    }

    emitMatchSocket('delete game', outcome.matchId);

    res.status(200).json({
      status: 'ok',
      user: sanitizeUser(outcome.user),
    });
  });

  app.post('/api/matches/join', async (req: Request, res: Response) => {
    const user = getAuthenticatedUserFromRequest(req);
    if (!user) {
      res.status(401).json({ error: 'You must be logged in to join a match.' });
      return;
    }
    if (!checkRateLimit(`match:${user.userId}`)) {
      res.status(429).json({ error: 'Too many requests. Please slow down.' });
      return;
    }

    const gameId = Number(req.body?.gameId);
    const previewMatch = Number.isInteger(gameId) && gameId > 0 ? matchesStore.get(gameId) : undefined;
    if (!previewMatch || previewMatch.status !== 'open') {
      res.status(404).json({ error: 'This match is no longer available.' });
      return;
    }
    if (previewMatch.starterId === user.userId) {
      res.status(400).json({ error: 'You cannot join your own match.' });
      return;
    }

    const rawItemIds = req.body?.itemIds;
    if (!Array.isArray(rawItemIds) || rawItemIds.length === 0 || rawItemIds.length > 8) {
      res.status(400).json({ error: 'Select between 1 and 8 items.' });
      return;
    }

    const requestedIds = new Set<string>();
    for (const id of rawItemIds) {
      if (typeof id !== 'string' || !id.trim()) {
        res.status(400).json({ error: 'Invalid item selection.' });
        return;
      }
      requestedIds.add(id.trim());
    }
    if (requestedIds.size !== rawItemIds.length) {
      res.status(400).json({ error: 'Duplicate item in selection.' });
      return;
    }

    const playerAvatar = await ensureUserAvatar(user);

    const outcome = await withLocks(
      [`user:${user.userId}`, `user:${previewMatch.starterId}`, `match:${gameId}`],
      () => {
        const match = matchesStore.get(gameId);
        if (!match || match.status !== 'open') {
          return { error: 'This match is no longer available.', status: 404 as const };
        }
        const joiner = usersStore.get(user.userId);
        const starter = usersStore.get(match.starterId);
        if (!joiner || !starter || (joiner.banned && !isOwnerUser(joiner.userId))) {
          return { error: 'Match participant unavailable.', status: 403 as const };
        }
        if (match.starterId === joiner.userId) {
          return { error: 'You cannot join your own match.', status: 400 as const };
        }

        const selectedItems: InventoryItem[] = [];
        const remainingItems: InventoryItem[] = [];
        for (const invItem of dedupeInventoryItems(joiner.inventory)) {
          if (requestedIds.has(invItem.id)) {
            selectedItems.push(resolveCatalogItem(invItem));
          } else {
            remainingItems.push(invItem);
          }
        }

        if (selectedItems.length !== requestedIds.size) {
          recordAudit(
            'security',
            joiner.userId,
            joiner.username,
            `Blocked duplicate/missing join on #${match.id}`,
            `Requested ${requestedIds.size} items, matched ${selectedItems.length}`
          );
          return { error: 'One or more selected items are no longer in your inventory.', status: 400 as const };
        }

        const playerValue = roundValue(selectedItems.reduce((sum, item) => sum + item.value, 0));
        if (playerValue < match.minJoinValue || playerValue > match.maxJoinValue) {
          return {
            error: `Selected value (${playerValue}) must be between ${match.minJoinValue} and ${match.maxJoinValue}.`,
            status: 400 as const,
          };
        }

        const now = Date.now();
        const serverSeed = crypto.randomBytes(32).toString('hex');
        const clientSeed = crypto.randomBytes(16).toString('hex');
        const outcomeHash = crypto
          .createHash('sha256')
          .update(`${serverSeed}:${clientSeed}:${match.id}`)
          .digest();
        const winnerSide = (outcomeHash.readUInt32BE(0) & 1) as 0 | 1;
        const starterWon = winnerSide === match.starterSide;
        const winnerUser = starterWon ? starter : joiner;
        const loserUser = starterWon ? joiner : starter;
        const wonValue = starterWon ? playerValue : match.starterValue;
        const lostValue = starterWon ? match.starterValue : playerValue;

        joiner.inventory = remainingItems;
        const allPotItems = [...match.starterItems, ...selectedItems];
        winnerUser.inventory = dedupeInventoryItems([...winnerUser.inventory, ...allPotItems]);
        winnerUser.profit = roundValue(winnerUser.profit + wonValue);
        loserUser.profit = roundValue(loserUser.profit - lostValue);

        const timeLabel = new Date(now).toISOString().slice(0, 16).replace('T', ' ');
        winnerUser.history.unshift({
          timestamp: timeLabel,
          text: `Won coinflip (+${wonValue} Value vs ${loserUser.username})`,
        });
        loserUser.history.unshift({
          timestamp: timeLabel,
          text: `Lost coinflip (-${lostValue} Value vs ${winnerUser.username})`,
        });
        winnerUser.history = winnerUser.history.slice(0, 50);
        loserUser.history = loserUser.history.slice(0, 50);
        winnerUser.updatedAt = now;
        loserUser.updatedAt = now;

        match.status = 'completed';
        match.playerId = joiner.userId;
        match.playerUsername = joiner.username;
        match.playerAvatarUrl = ALLOWED_AVATAR_HOST_REGEX.test(playerAvatar) ? playerAvatar : '';
        match.playerItems = selectedItems;
        match.playerValue = playerValue;
        match.winnerSide = winnerSide;
        match.winnerId = winnerUser.userId;
        match.completedAt = now;

        usersStore.set(starter.userId, starter);
        usersStore.set(joiner.userId, joiner);
        matchesStore.set(match.id, match);
        persistUsers();
        persistMatches();
        recordAudit(
          'match',
          joiner.userId,
          joiner.username,
          `Joined match #${match.id}`,
          `${winnerUser.username} beat ${loserUser.username} (pot ${match.starterValue + playerValue} Value, ${winnerSide === 1 ? 'Heads' : 'Tails'})`
        );
        return { match, user: joiner };
      }
    );

    if ('error' in outcome) {
      res.status(outcome.status ?? 400).json({ error: outcome.error });
      return;
    }

    emitMatchSocket('game played', {
      game_id: outcome.match.id,
      starter_id: outcome.match.starterId,
      player_id: outcome.match.playerId,
      starter_side: outcome.match.starterSide,
      winner_side: outcome.match.winnerSide,
      starter_username: outcome.match.starterUsername,
      player_username: outcome.match.playerUsername,
    });
    emitMatchSocket('delete game', outcome.match.id);

    res.status(200).json({
      status: 'ok',
      match: sanitizeMatchForClient(outcome.match),
      user: sanitizeUser(outcome.user),
    });
  });

  function pickBotItemsForRange(targetValue: number, minVal: number, maxVal: number): InventoryItem[] {
    if (petValuesList.length === 0) return [];
    const sorted = [...petValuesList].sort((a, b) => b.value - a.value);
    const chosen: InventoryItem[] = [];
    let currentSum = 0;

    // 1. Exact single pet match if available
    const exactCandidates = sorted.filter((p) => p.value >= minVal && p.value <= maxVal);
    if (exactCandidates.length > 0) {
      const pick = exactCandidates[crypto.randomInt(exactCandidates.length)];
      return [
        {
          id: crypto.randomUUID(),
          catalogId: pick.catalogId,
          name: pick.name,
          value: pick.value,
          imageUrl: pick.imageUrl,
        },
      ];
    }

    // 2. Greedy multi-pet fill (up to 8 pets) aiming inside [minVal, maxVal]
    for (let step = 0; step < 8 && currentSum < minVal; step++) {
      const remainingMax = maxVal - currentSum;
      const fitting = sorted.filter((p) => p.value <= remainingMax);
      if (fitting.length === 0) break;
      const pool = fitting.slice(0, Math.min(4, fitting.length));
      const pick = pool[crypto.randomInt(pool.length)];
      chosen.push({
        id: crypto.randomUUID(),
        catalogId: pick.catalogId,
        name: pick.name,
        value: pick.value,
        imageUrl: pick.imageUrl,
      });
      currentSum += pick.value;
    }

    if (chosen.length > 0 && currentSum >= minVal && currentSum <= maxVal) {
      return chosen;
    }

    // 3. Fallback: pick nearest single AMVGG pet and match target value cleanly
    const nearest = sorted.reduce((best, p) =>
      Math.abs(p.value - targetValue) < Math.abs(best.value - targetValue) ? p : best
    );
    return [
      {
        id: crypto.randomUUID(),
        catalogId: nearest.catalogId,
        name: nearest.name,
        value: targetValue,
        imageUrl: nearest.imageUrl,
      },
    ];
  }

  app.post('/api/matches/call-bot', async (req: Request, res: Response) => {
    const user = getAuthenticatedUserFromRequest(req);
    if (!user) {
      res.status(401).json({ error: 'You must be logged in.' });
      return;
    }
    if (!checkRateLimit(`match:${user.userId}`)) {
      res.status(429).json({ error: 'Too many requests. Please slow down.' });
      return;
    }

    const gameId = Number(req.body?.gameId);
    if (!Number.isInteger(gameId) || gameId <= 0) {
      res.status(404).json({ error: 'This match is no longer available.' });
      return;
    }

    const outcome = await withLocks([`user:${user.userId}`, `match:${gameId}`], () => {
      const match = matchesStore.get(gameId);
      if (!match || match.status !== 'open') {
        return { error: 'This match is no longer available.', status: 404 as const };
      }
      if (match.starterId !== user.userId) {
        return { error: 'You can only call a bot on your own match.', status: 403 as const };
      }
      const freshUser = usersStore.get(user.userId);
      if (!freshUser) {
        return { error: 'User not found.', status: 404 as const };
      }

      const botItems = pickBotItemsForRange(match.starterValue, match.minJoinValue, match.maxJoinValue);
      if (botItems.length === 0) {
        return { error: 'Values are still syncing. Please try again in a moment.', status: 503 as const };
      }

      const botNames = ['BloxBot', 'LuckBot', 'FlipBot', 'TestBot'];
      const botUsername = botNames[crypto.randomInt(botNames.length)];
      const botValue = roundValue(botItems.reduce((sum, i) => sum + i.value, 0));
      const now = Date.now();
      const serverSeed = crypto.randomBytes(32).toString('hex');
      const clientSeed = crypto.randomBytes(16).toString('hex');
      const outcomeHash = crypto
        .createHash('sha256')
        .update(`${serverSeed}:${clientSeed}:${match.id}`)
        .digest();
      const winnerSide = (outcomeHash.readUInt32BE(0) & 1) as 0 | 1;
      const starterWon = winnerSide === match.starterSide;
      const timeLabel = new Date(now).toISOString().slice(0, 16).replace('T', ' ');

      if (starterWon) {
        freshUser.inventory = dedupeInventoryItems([...freshUser.inventory, ...match.starterItems, ...botItems]);
        freshUser.profit = roundValue(freshUser.profit + botValue);
        freshUser.history.unshift({
          timestamp: timeLabel,
          text: `Won coinflip (+${botValue} Value vs ${botUsername})`,
        });
      } else {
        freshUser.profit = roundValue(freshUser.profit - match.starterValue);
        freshUser.history.unshift({
          timestamp: timeLabel,
          text: `Lost coinflip (-${match.starterValue} Value vs ${botUsername})`,
        });
      }
      freshUser.history = freshUser.history.slice(0, 50);
      freshUser.updatedAt = now;

      match.status = 'completed';
      match.playerId = -1;
      match.playerUsername = botUsername;
      match.playerAvatarUrl = '';
      match.playerItems = botItems;
      match.playerValue = botValue;
      match.winnerSide = winnerSide;
      match.winnerId = starterWon ? freshUser.userId : -1;
      match.completedAt = now;

      usersStore.set(freshUser.userId, freshUser);
      matchesStore.set(match.id, match);
      persistUsers();
      persistMatches();
      recordAudit(
        'match',
        freshUser.userId,
        freshUser.username,
        `Called bot on #${match.id}`,
        `${starterWon ? 'Won' : 'Lost'} vs ${botUsername} (${match.starterValue} Value, ${winnerSide === 1 ? 'Heads' : 'Tails'})`
      );
      return { match, user: freshUser, botUsername };
    });

    if ('error' in outcome) {
      res.status(outcome.status ?? 400).json({ error: outcome.error });
      return;
    }

    emitMatchSocket('game played', {
      game_id: outcome.match.id,
      starter_id: outcome.match.starterId,
      player_id: -1,
      starter_side: outcome.match.starterSide,
      winner_side: outcome.match.winnerSide,
      starter_username: outcome.match.starterUsername,
      player_username: outcome.botUsername,
    });
    emitMatchSocket('delete game', outcome.match.id);

    res.status(200).json({
      status: 'ok',
      match: sanitizeMatchForClient(outcome.match),
      user: sanitizeUser(outcome.user),
    });
  });

  function sanitizeGiveawayForClient(g: StoredGiveaway) {
    return {
      id: g.id,
      starterId: g.starterId,
      starterUsername: g.starterUsername,
      starterAvatarUrl: g.starterAvatarUrl,
      item: g.item,
      participantIds: g.participants.map((p) => p.userId),
      participantsCount: g.participants.length,
      status: g.status,
      winnerId: g.winnerId,
      winnerUsername: g.winnerUsername,
      createdAt: g.createdAt,
      endsAt: g.endsAt,
    };
  }

  async function finalizeGiveaway(giveawayId: number) {
    const preview = giveawaysStore.get(giveawayId);
    if (!preview || preview.status !== 'open') return;
    const lockKeys = [`giveaway:${giveawayId}`, `user:${preview.starterId}`];
    for (const p of preview.participants) {
      lockKeys.push(`user:${p.userId}`);
    }

    const result = await withLocks(lockKeys, () => {
      const giveaway = giveawaysStore.get(giveawayId);
      if (!giveaway || giveaway.status !== 'open') return null;
      giveaway.status = 'ended';
      const now = Date.now();
      const timeLabel = new Date(now).toISOString().slice(0, 16).replace('T', ' ');

      if (giveaway.participants.length === 0) {
        const starter = usersStore.get(giveaway.starterId);
        if (starter) {
          starter.inventory = dedupeInventoryItems([...starter.inventory, giveaway.item]);
          starter.history.unshift({
            timestamp: timeLabel,
            text: `Giveaway refunded (${giveaway.item.name})`,
          });
          starter.history = starter.history.slice(0, 50);
          starter.updatedAt = now;
          usersStore.set(starter.userId, starter);
          persistUsers();
        }
        giveawaysStore.set(giveaway.id, giveaway);
        persistGiveaways();
        recordAudit(
          'giveaway',
          giveaway.starterId,
          giveaway.starterUsername,
          `Giveaway #${giveaway.id} refunded`,
          `${giveaway.item.name} (${giveaway.item.value} Value) returned - 0 entries`
        );
        return { refunded: true as const, giveaway };
      }

      const winnerEntry = giveaway.participants[crypto.randomInt(giveaway.participants.length)];
      const winnerUser = usersStore.get(winnerEntry.userId);
      if (winnerUser) {
        winnerUser.inventory = dedupeInventoryItems([...winnerUser.inventory, giveaway.item]);
        winnerUser.history.unshift({
          timestamp: timeLabel,
          text: `Won giveaway (${giveaway.item.name}, ${giveaway.item.value} Value)`,
        });
        winnerUser.history = winnerUser.history.slice(0, 50);
        winnerUser.updatedAt = now;
        usersStore.set(winnerUser.userId, winnerUser);
        persistUsers();
      }

      giveaway.winnerId = winnerEntry.userId;
      giveaway.winnerUsername = winnerEntry.username;
      giveawaysStore.set(giveaway.id, giveaway);
      persistGiveaways();
      recordAudit(
        'giveaway',
        winnerEntry.userId,
        winnerEntry.username,
        `Won giveaway #${giveaway.id}`,
        `${giveaway.item.name} (${giveaway.item.value} Value) from ${giveaway.starterUsername}`
      );
      return { refunded: false as const, giveaway, winnerEntry };
    });

    if (!result) return;
    if (result.refunded) {
      emitMatchSocket('giveaway ended', {
        giveawayId: result.giveaway.id,
        winnerUsername: 'No one joined',
        refunded: true,
      });
      emitMatchSocket('item refund', {
        userId: result.giveaway.starterId,
        itemName: result.giveaway.item.name,
      });
      return;
    }

    emitMatchSocket('giveaway ended', {
      giveawayId: result.giveaway.id,
      winnerId: result.winnerEntry.userId,
      winnerUsername: result.winnerEntry.username,
      refunded: false,
    });
    emitMatchSocket('giveaway win', {
      userId: result.winnerEntry.userId,
      itemName: result.giveaway.item.name,
    });
  }

  function scheduleGiveawayTimer(giveaway: StoredGiveaway) {
    if (giveaway.status !== 'open') return;
    const delay = Math.max(0, giveaway.endsAt - Date.now());
    setTimeout(() => {
      void finalizeGiveaway(giveaway.id);
    }, delay).unref();
  }

  app.get('/api/giveaways', (_req: Request, res: Response) => {
    const openGiveaways = Array.from(giveawaysStore.values())
      .filter((g) => g.status === 'open')
      .sort((a, b) => b.createdAt - a.createdAt)
      .map(sanitizeGiveawayForClient);
    res.status(200).json({ giveaways: openGiveaways });
  });

  app.post('/api/giveaways/create', async (req: Request, res: Response) => {
    const user = getAuthenticatedUserFromRequest(req);
    if (!user) {
      res.status(401).json({ error: 'You must be logged in to create a giveaway.' });
      return;
    }
    if (!checkRateLimit(`giveaway:${user.userId}`)) {
      res.status(429).json({ error: 'Too many requests. Please slow down.' });
      return;
    }

    const itemId = typeof req.body?.itemId === 'string' ? req.body.itemId.trim() : '';
    if (!itemId) {
      res.status(400).json({ error: 'Invalid item selected.' });
      return;
    }

    const avatarUrl = await ensureUserAvatar(user);

    const outcome = await withLocks([`user:${user.userId}`], () => {
      const freshUser = usersStore.get(user.userId);
      if (!freshUser || (freshUser.banned && !isOwnerUser(freshUser.userId))) {
        return { error: 'Account unavailable.', status: 403 as const };
      }

      const idx = freshUser.inventory.findIndex((i) => i.id === itemId);
      if (idx === -1) {
        recordAudit('security', freshUser.userId, freshUser.username, 'Blocked duplicate giveaway item', itemId);
        return { error: 'Item is no longer in your inventory.', status: 404 as const };
      }

      const [rawItem] = freshUser.inventory.splice(idx, 1);
      freshUser.inventory = dedupeInventoryItems(freshUser.inventory);
      const resolvedItem = resolveCatalogItem(rawItem);
      const now = Date.now();
      const timeLabel = new Date(now).toISOString().slice(0, 16).replace('T', ' ');

      freshUser.history.unshift({
        timestamp: timeLabel,
        text: `Started giveaway (${resolvedItem.name}, ${resolvedItem.value} Value)`,
      });
      freshUser.history = freshUser.history.slice(0, 50);
      freshUser.updatedAt = now;
      usersStore.set(freshUser.userId, freshUser);
      persistUsers();

      const giveaway: StoredGiveaway = {
        id: nextGiveawayId++,
        starterId: freshUser.userId,
        starterUsername: freshUser.username,
        starterAvatarUrl: ALLOWED_AVATAR_HOST_REGEX.test(avatarUrl) ? avatarUrl : '',
        item: resolvedItem,
        participants: [],
        status: 'open',
        createdAt: now,
        endsAt: now + GIVEAWAY_DURATION_MS,
      };
      giveawaysStore.set(giveaway.id, giveaway);
      persistGiveaways();
      recordAudit(
        'giveaway',
        freshUser.userId,
        freshUser.username,
        `Started giveaway #${giveaway.id}`,
        `${resolvedItem.name} (${resolvedItem.value} Value)`
      );
      return { giveaway, user: freshUser };
    });

    if ('error' in outcome) {
      res.status(outcome.status ?? 400).json({ error: outcome.error });
      return;
    }

    scheduleGiveawayTimer(outcome.giveaway);
    const safeGiveaway = sanitizeGiveawayForClient(outcome.giveaway);
    emitMatchSocket('new giveaway', safeGiveaway);

    res.status(200).json({
      status: 'ok',
      giveaway: safeGiveaway,
      user: sanitizeUser(outcome.user),
    });
  });

  app.post('/api/giveaways/join', async (req: Request, res: Response) => {
    const user = getAuthenticatedUserFromRequest(req);
    if (!user) {
      res.status(401).json({ error: 'You must be logged in to join a giveaway.' });
      return;
    }
    if (!checkRateLimit(`giveaway:${user.userId}`)) {
      res.status(429).json({ error: 'Too many requests. Please slow down.' });
      return;
    }

    const giveawayId = Number(req.body?.giveawayId);
    if (!Number.isInteger(giveawayId) || giveawayId <= 0) {
      res.status(404).json({ error: 'This giveaway has ended.' });
      return;
    }

    const outcome = await withLocks([`giveaway:${giveawayId}`, `user:${user.userId}`], () => {
      const giveaway = giveawaysStore.get(giveawayId);
      if (!giveaway || giveaway.status !== 'open' || Date.now() >= giveaway.endsAt) {
        return { error: 'This giveaway has ended.', status: 404 as const };
      }
      if (giveaway.starterId === user.userId) {
        return { error: 'You cannot join your own giveaway.', status: 400 as const };
      }
      if (giveaway.participants.some((p) => p.userId === user.userId)) {
        return { error: 'You already joined this giveaway.', status: 400 as const };
      }

      giveaway.participants.push({ userId: user.userId, username: user.username });
      giveawaysStore.set(giveaway.id, giveaway);
      persistGiveaways();
      return { giveaway };
    });

    if ('error' in outcome) {
      res.status(outcome.status ?? 400).json({ error: outcome.error });
      return;
    }

    emitMatchSocket('update giveaway joined', {
      giveawayId: outcome.giveaway.id,
      participantsCount: outcome.giveaway.participants.length,
    });

    res.status(200).json({
      status: 'ok',
      giveaway: sanitizeGiveawayForClient(outcome.giveaway),
    });
  });

  // --- Owner-only Administration APIs ---
  function sanitizeUserForAdmin(u: StoredUser) {
    const owner = isOwnerUser(u.userId);
    const totalValue = roundValue(u.inventory.reduce((sum, item) => sum + (Number(item.value) || 0), 0));
    return {
      userId: u.userId,
      username: u.username,
      displayName: u.displayName,
      avatarUrl: u.avatarUrl,
      isOwner: owner,
      banned: !owner && Boolean(u.banned),
      banReason: !owner ? u.banReason || '' : '',
      mutedUntil: !owner && typeof u.mutedUntil === 'number' ? u.mutedUntil : 0,
      muteReason: !owner ? u.muteReason || '' : '',
      profit: u.profit,
      inventoryCount: u.inventory.length,
      inventoryValue: totalValue,
      inventory: u.inventory,
      history: u.history.slice(0, 20),
      updatedAt: u.updatedAt,
    };
  }

  app.get('/api/admin/overview', (req: Request, res: Response) => {
    const owner = requireOwner(req, res);
    if (!owner) return;

    const users = Array.from(usersStore.values())
      .map(sanitizeUserForAdmin)
      .sort((a, b) => Number(b.isOwner) - Number(a.isOwner) || b.updatedAt - a.updatedAt);

    const openMatches = Array.from(matchesStore.values())
      .filter((m) => m.status === 'open')
      .sort((a, b) => b.createdAt - a.createdAt)
      .map(sanitizeMatchForClient);

    const openGiveaways = Array.from(giveawaysStore.values())
      .filter((g) => g.status === 'open')
      .sort((a, b) => b.createdAt - a.createdAt)
      .map(sanitizeGiveawayForClient);

    res.status(200).json({
      users,
      auditLogs: auditLogs.slice(0, 200),
      openMatches,
      openGiveaways,
      chatHistory: chatHistory.slice(-50),
      stats: {
        totalUsers: usersStore.size,
        bannedUsers: users.filter((u) => u.banned).length,
        mutedUsers: users.filter((u) => u.mutedUntil === -1 || u.mutedUntil > Date.now()).length,
        totalMatches: matchesStore.size,
        openMatches: openMatches.length,
        openGiveaways: openGiveaways.length,
        syncedPets: petValuesList.length,
      },
    });
  });

  app.get('/api/admin/pets', (req: Request, res: Response) => {
    const owner = requireOwner(req, res);
    if (!owner) return;

    const q = typeof req.query.q === 'string' ? req.query.q.trim().toLowerCase() : '';
    const list = q
      ? petValuesList.filter((p) => p.name.toLowerCase().includes(q))
      : petValuesList;
    const sorted = [...list].sort((a, b) => b.value - a.value).slice(0, 60);
    res.status(200).json({ pets: sorted });
  });

  app.post('/api/admin/users/lookup', async (req: Request, res: Response) => {
    const owner = requireOwner(req, res);
    if (!owner) return;

    const rawUsername = typeof req.body?.username === 'string' ? req.body.username.trim() : '';
    if (!USERNAME_REGEX.test(rawUsername)) {
      res.status(400).json({ error: 'Enter a valid Roblox username (3-20 characters).' });
      return;
    }

    try {
      const rbxUser = await lookupRobloxUser(rawUsername);
      if (!rbxUser) {
        res.status(404).json({ error: 'Roblox user not found.' });
        return;
      }

      const existing = usersStore.get(rbxUser.id);
      if (existing) {
        await ensureUserAvatar(existing);
        res.status(200).json({ user: sanitizeUserForAdmin(existing) });
        return;
      }

      const avatarUrl = await fetchRobloxAvatarUrl(rbxUser.id);
      const now = Date.now();
      const created = await withLocks([`user:${rbxUser.id}`], () => {
        const current = usersStore.get(rbxUser.id);
        if (current) return current;
        const record: StoredUser = {
          userId: rbxUser.id,
          username: rbxUser.name,
          displayName: rbxUser.displayName,
          avatarUrl,
          role: isOwnerUser(rbxUser.id) ? 'owner' : 'user',
          banned: false,
          banReason: '',
          mutedUntil: 0,
          muteReason: '',
          profit: 0,
          inventory: [],
          history: [],
          createdAt: now,
          updatedAt: now,
        };
        usersStore.set(record.userId, record);
        persistUsers();
        return record;
      });
      recordAudit('admin', owner.userId, owner.username, 'Added/looked up user', `${created.username} (${created.userId})`);
      res.status(200).json({ user: sanitizeUserForAdmin(created) });
    } catch {
      res.status(502).json({ error: 'Could not look up Roblox user right now.' });
    }
  });

  app.post('/api/admin/inventory/add', async (req: Request, res: Response) => {
    const owner = requireOwner(req, res);
    if (!owner) return;

    const targetId = Number(req.body?.userId);
    const catalogId = typeof req.body?.catalogId === 'string' ? req.body.catalogId.trim() : '';
    const count = Math.min(25, Math.max(1, Math.floor(Number(req.body?.count) || 1)));

    if (!Number.isSafeInteger(targetId) || targetId <= 0 || !catalogId) {
      res.status(400).json({ error: 'Invalid user or pet selection.' });
      return;
    }

    const catalogPet = petValuesByCatalogId.get(catalogId);
    if (!catalogPet) {
      res.status(404).json({ error: 'Pet not found in synced AMVGG values.' });
      return;
    }

    const outcome = await withLocks([`user:${targetId}`], () => {
      const target = usersStore.get(targetId);
      if (!target) {
        return { error: 'User not found.', status: 404 as const };
      }
      const now = Date.now();
      const timeLabel = new Date(now).toISOString().slice(0, 16).replace('T', ' ');
      const added: InventoryItem[] = [];
      for (let i = 0; i < count; i++) {
        added.push({
          id: crypto.randomUUID(),
          catalogId: catalogPet.catalogId,
          name: catalogPet.name,
          value: catalogPet.value,
          imageUrl: catalogPet.imageUrl,
        });
      }
      target.inventory = dedupeInventoryItems([...target.inventory, ...added]);
      target.history.unshift({
        timestamp: timeLabel,
        text: `Received ${count}x ${catalogPet.name} from Owner`,
      });
      target.history = target.history.slice(0, 50);
      target.updatedAt = now;
      usersStore.set(target.userId, target);
      persistUsers();
      recordAudit(
        'admin',
        owner.userId,
        owner.username,
        `Gave ${count}x ${catalogPet.name}`,
        `To ${target.username} (${catalogPet.value * count} Value)`
      );
      return { target };
    });

    if ('error' in outcome) {
      res.status(outcome.status ?? 400).json({ error: outcome.error });
      return;
    }
    res.status(200).json({ status: 'ok', user: sanitizeUserForAdmin(outcome.target) });
  });

  app.post('/api/admin/inventory/remove', async (req: Request, res: Response) => {
    const owner = requireOwner(req, res);
    if (!owner) return;

    const targetId = Number(req.body?.userId);
    const itemId = typeof req.body?.itemId === 'string' ? req.body.itemId.trim() : '';
    if (!Number.isSafeInteger(targetId) || targetId <= 0 || !itemId) {
      res.status(400).json({ error: 'Invalid user or item ID.' });
      return;
    }

    const outcome = await withLocks([`user:${targetId}`], () => {
      const target = usersStore.get(targetId);
      if (!target) {
        return { error: 'User not found.', status: 404 as const };
      }
      const idx = target.inventory.findIndex((i) => i.id === itemId);
      if (idx === -1) {
        return { error: 'Item not found in user inventory.', status: 404 as const };
      }
      const [removed] = target.inventory.splice(idx, 1);
      const now = Date.now();
      target.updatedAt = now;
      usersStore.set(target.userId, target);
      persistUsers();
      recordAudit(
        'admin',
        owner.userId,
        owner.username,
        `Removed ${removed.name}`,
        `From ${target.username} (${removed.value} Value)`
      );
      return { target };
    });

    if ('error' in outcome) {
      res.status(outcome.status ?? 400).json({ error: outcome.error });
      return;
    }
    res.status(200).json({ status: 'ok', user: sanitizeUserForAdmin(outcome.target) });
  });

  app.post('/api/admin/inventory/clear', async (req: Request, res: Response) => {
    const owner = requireOwner(req, res);
    if (!owner) return;

    const targetId = Number(req.body?.userId);
    if (!Number.isSafeInteger(targetId) || targetId <= 0) {
      res.status(400).json({ error: 'Invalid user ID.' });
      return;
    }

    const outcome = await withLocks([`user:${targetId}`], () => {
      const target = usersStore.get(targetId);
      if (!target) {
        return { error: 'User not found.', status: 404 as const };
      }
      const count = target.inventory.length;
      target.inventory = [];
      target.updatedAt = Date.now();
      usersStore.set(target.userId, target);
      persistUsers();
      recordAudit('admin', owner.userId, owner.username, `Cleared inventory`, `Removed ${count} items from ${target.username}`);
      return { target };
    });

    if ('error' in outcome) {
      res.status(outcome.status ?? 400).json({ error: outcome.error });
      return;
    }
    res.status(200).json({ status: 'ok', user: sanitizeUserForAdmin(outcome.target) });
  });

  app.post('/api/admin/users/ban', async (req: Request, res: Response) => {
    const owner = requireOwner(req, res);
    if (!owner) return;

    const targetId = Number(req.body?.userId);
    const banned = Boolean(req.body?.banned);
    const reason = typeof req.body?.reason === 'string' ? req.body.reason.trim().slice(0, 160) : '';

    if (!Number.isSafeInteger(targetId) || targetId <= 0) {
      res.status(400).json({ error: 'Invalid user ID.' });
      return;
    }
    if (isOwnerUser(targetId)) {
      res.status(400).json({ error: 'Cannot ban the Owner account.' });
      return;
    }

    const outcome = await withLocks([`user:${targetId}`], () => {
      const target = usersStore.get(targetId);
      if (!target) {
        return { error: 'User not found.', status: 404 as const };
      }
      target.banned = banned;
      target.banReason = banned ? reason || 'Banned by Owner' : '';
      target.bannedAt = banned ? Date.now() : undefined;
      target.updatedAt = Date.now();
      usersStore.set(target.userId, target);
      persistUsers();
      if (banned) {
        revokeSessionsForUser(target.userId);
      }
      recordAudit(
        'admin',
        owner.userId,
        owner.username,
        banned ? `Banned ${target.username}` : `Unbanned ${target.username}`,
        banned ? target.banReason || 'No reason' : 'Ban lifted'
      );
      return { target };
    });

    if ('error' in outcome) {
      res.status(outcome.status ?? 400).json({ error: outcome.error });
      return;
    }

    if (banned) {
      disconnectBannedUser(outcome.target.userId, outcome.target.banReason || 'Banned by Owner');
    }

    res.status(200).json({ status: 'ok', user: sanitizeUserForAdmin(outcome.target) });
  });

  app.post('/api/admin/users/mute', async (req: Request, res: Response) => {
    const owner = requireOwner(req, res);
    if (!owner) return;

    const targetId = Number(req.body?.userId);
    const durationMinutes = Number(req.body?.durationMinutes);
    const reason = typeof req.body?.reason === 'string' ? req.body.reason.trim().slice(0, 160) : '';

    if (!Number.isSafeInteger(targetId) || targetId <= 0 || !Number.isFinite(durationMinutes)) {
      res.status(400).json({ error: 'Invalid mute parameters.' });
      return;
    }
    if (isOwnerUser(targetId)) {
      res.status(400).json({ error: 'Cannot mute the Owner account.' });
      return;
    }

    const outcome = await withLocks([`user:${targetId}`], () => {
      const target = usersStore.get(targetId);
      if (!target) {
        return { error: 'User not found.', status: 404 as const };
      }
      let mutedUntil = 0;
      let label = 'Unmuted';
      if (durationMinutes === -1) {
        mutedUntil = -1;
        label = 'Muted permanently';
      } else if (durationMinutes > 0) {
        const clampedMins = Math.min(525600, Math.floor(durationMinutes));
        mutedUntil = Date.now() + clampedMins * 60 * 1000;
        label = `Muted for ${clampedMins}m`;
      }
      target.mutedUntil = mutedUntil;
      target.muteReason = mutedUntil !== 0 ? reason || 'Muted by Owner' : '';
      target.updatedAt = Date.now();
      usersStore.set(target.userId, target);
      persistUsers();
      recordAudit(
        'admin',
        owner.userId,
        owner.username,
        `${label}: ${target.username}`,
        target.muteReason || 'Chat moderation'
      );
      return { target };
    });

    if ('error' in outcome) {
      res.status(outcome.status ?? 400).json({ error: outcome.error });
      return;
    }
    res.status(200).json({ status: 'ok', user: sanitizeUserForAdmin(outcome.target) });
  });

  app.post('/api/admin/matches/cancel', async (req: Request, res: Response) => {
    const owner = requireOwner(req, res);
    if (!owner) return;

    const gameId = Number(req.body?.gameId);
    const preview = Number.isInteger(gameId) && gameId > 0 ? matchesStore.get(gameId) : undefined;
    if (!preview || preview.status !== 'open') {
      res.status(404).json({ error: 'Open match not found.' });
      return;
    }

    const outcome = await withLocks([`match:${gameId}`, `user:${preview.starterId}`], () => {
      const match = matchesStore.get(gameId);
      if (!match || match.status !== 'open') {
        return { error: 'Open match not found.', status: 404 as const };
      }
      matchesStore.delete(match.id);
      const starter = usersStore.get(match.starterId);
      if (starter) {
        starter.inventory = dedupeInventoryItems([...starter.inventory, ...match.starterItems]);
        starter.updatedAt = Date.now();
        usersStore.set(starter.userId, starter);
        persistUsers();
      }
      persistMatches();
      recordAudit(
        'admin',
        owner.userId,
        owner.username,
        `Force-cancelled match #${match.id}`,
        `Refunded ${match.starterUsername} (${match.starterValue} Value)`
      );
      return { matchId: match.id };
    });

    if ('error' in outcome) {
      res.status(outcome.status ?? 400).json({ error: outcome.error });
      return;
    }
    emitMatchSocket('delete game', outcome.matchId);
    res.status(200).json({ status: 'ok' });
  });

  app.post('/api/admin/chat/delete', (req: Request, res: Response) => {
    const owner = requireOwner(req, res);
    if (!owner) return;

    const messageId = typeof req.body?.messageId === 'string' ? req.body.messageId.trim() : '';
    if (!messageId) {
      res.status(400).json({ error: 'Invalid message ID.' });
      return;
    }

    const idx = chatHistory.findIndex((m) => m.id === messageId);
    if (idx === -1) {
      res.status(404).json({ error: 'Message not found.' });
      return;
    }
    const [removed] = chatHistory.splice(idx, 1);
    persistChatHistory();
    emitMatchSocket('chat delete', { id: removed.id });
    recordAudit('chat', owner.userId, owner.username, `Deleted message from ${removed.displayname}`, removed.message);
    res.status(200).json({ status: 'ok' });
  });

  // Always return clean JSON for unknown /api routes
  app.use('/api', (_req: Request, res: Response) => {
    res.status(404).json({ error: 'Not found.' });
  });

  if (isProd) {
    const distDir = path.resolve(__dirname, 'dist');
    app.use(express.static(distDir));
    app.get('*', (_req: Request, res: Response) => {
      res.sendFile(path.join(distDir, 'index.html'));
    });
  } else {
    const vite = await createViteServer({
      server: { middlewareMode: true },
      appType: 'custom',
    });
    app.use(vite.middlewares);

    // Serve root-level static asset directories explicitly in dev if requested
    const rootCss = path.resolve(__dirname, 'css');
    const rootImg = path.resolve(__dirname, 'img');
    const rootJs = path.resolve(__dirname, 'js');
    if (fs.existsSync(rootCss)) app.use('/css', express.static(rootCss));
    if (fs.existsSync(rootImg)) app.use('/img', express.static(rootImg));
    if (fs.existsSync(rootJs)) app.use('/js', express.static(rootJs));

    app.use('*', async (req: Request, res: Response, next) => {
      try {
        const url = req.originalUrl;
        const templatePath = path.resolve(__dirname, 'index.html');
        let template = fs.readFileSync(templatePath, 'utf-8');
        template = await vite.transformIndexHtml(url, template);
        res.status(200).set({ 'Content-Type': 'text/html' }).end(template);
      } catch (err) {
        vite.ssrFixStacktrace(err as Error);
        next(err);
      }
    });
  }

  const httpServer = http.createServer(app);
  const io = new SocketIOServer(httpServer, {
    cors: { origin: false },
    transports: ['polling', 'websocket'],
  });

  emitMatchSocket = (event: string, payload: unknown) => {
    io.emit(event, payload);
  };

  const lastMessageAt = new Map<string, number>();

  const emitOnlineCount = () => {
    const count = io.sockets.sockets.size;
    io.emit('count users', count);
  };

  // Sync AMVGG ride pot pet values >= 1, update inventories, seed requested test pet, schedule giveaways
  void (async () => {
    await syncAmvggValues();
    syncUserInventoryValues();
    seedRequestedUserPet();
    for (const g of giveawaysStore.values()) {
      if (g.status === 'open') {
        scheduleGiveawayTimer(g);
      }
    }
    let chatChanged = false;
    for (const user of usersStore.values()) {
      if (!ALLOWED_AVATAR_HOST_REGEX.test(user.avatarUrl)) {
        await ensureUserAvatar(user);
      }
    }
    for (const msg of chatHistory) {
      const filtered = filterChatMessage(msg.message);
      if (filtered !== msg.message) {
        msg.message = filtered;
        chatChanged = true;
      }
      if (!ALLOWED_AVATAR_HOST_REGEX.test(msg.thumbnail)) {
        const u = usersStore.get(msg.userid);
        if (u && ALLOWED_AVATAR_HOST_REGEX.test(u.avatarUrl)) {
          msg.thumbnail = u.avatarUrl;
          chatChanged = true;
        } else if (msg.userid > 0) {
          const fetched = await fetchRobloxAvatarUrl(msg.userid);
          if (fetched) {
            msg.thumbnail = fetched;
            chatChanged = true;
          }
        }
      }
    }
    if (chatChanged) {
      persistChatHistory();
    }
  })();

  disconnectBannedUser = (userId: number, reason: string) => {
    for (const [, s] of io.sockets.sockets) {
      const sockUser = resolveUserFromCookieHeader(s.handshake.headers.cookie);
      if (sockUser && sockUser.userId === userId) {
        s.emit('force logout', { reason });
        s.disconnect(true);
      }
    }
  };

  io.on('connection', async (socket) => {
    const connectedUser = resolveUserFromCookieHeader(socket.handshake.headers.cookie);
    if (connectedUser && connectedUser.banned && !isOwnerUser(connectedUser.userId)) {
      socket.emit('force logout', { reason: connectedUser.banReason || 'Your account has been banned.' });
      socket.disconnect(true);
      return;
    }
    emitOnlineCount();
    if (connectedUser && !ALLOWED_AVATAR_HOST_REGEX.test(connectedUser.avatarUrl)) {
      await ensureUserAvatar(connectedUser);
    }
    socket.emit('chat history', chatHistory);

    socket.on('count users', () => {
      socket.emit('count users', io.sockets.sockets.size);
    });

    socket.on('chat message', async (rawMessage: unknown) => {
      const user = resolveUserFromCookieHeader(socket.handshake.headers.cookie);
      if (!user) {
        socket.emit('chat error', 'You need to log in to send messages');
        return;
      }
      if (user.banned && !isOwnerUser(user.userId)) {
        socket.emit('force logout', { reason: user.banReason || 'Your account has been banned.' });
        socket.disconnect(true);
        return;
      }

      const now = Date.now();
      if (!isOwnerUser(user.userId) && user.mutedUntil && (user.mutedUntil === -1 || user.mutedUntil > now)) {
        const remainingMsg =
          user.mutedUntil === -1
            ? 'permanently'
            : `for ${Math.max(1, Math.ceil((user.mutedUntil - now) / 60000))} more minute(s)`;
        socket.emit(
          'chat error',
          `You are muted ${remainingMsg}${user.muteReason ? `: ${user.muteReason}` : '.'}`
        );
        return;
      }

      if (typeof rawMessage !== 'string') {
        return;
      }

      const trimmed = rawMessage.trim().slice(0, 200);
      if (!trimmed) {
        return;
      }

      const prevAt = lastMessageAt.get(socket.id) || 0;
      if (now - prevAt < CHAT_COOLDOWN_MS) {
        socket.emit('chat error', 'Please wait a moment before sending another message.');
        return;
      }
      lastMessageAt.set(socket.id, now);

      const avatarUrl = await ensureUserAvatar(user);
      const filteredMessage = filterChatMessage(trimmed);

      const chatMsg: ChatMessage = {
        id: crypto.randomUUID(),
        userid: user.userId,
        displayname: user.username,
        rank: isOwnerUser(user.userId) ? 2 : 0,
        thumbnail: ALLOWED_AVATAR_HOST_REGEX.test(avatarUrl) ? avatarUrl : '',
        message: filteredMessage,
        timestamp: now,
      };
      chatHistory.push(chatMsg);
      if (chatHistory.length > CHAT_HISTORY_LIMIT) {
        chatHistory.splice(0, chatHistory.length - CHAT_HISTORY_LIMIT);
      }
      persistChatHistory();
      io.emit('chat message', chatMsg);
    });

    socket.on('disconnect', () => {
      lastMessageAt.delete(socket.id);
      emitOnlineCount();
    });
  });

  httpServer.listen(PORT, '0.0.0.0', () => {
    console.log(`Server listening on http://localhost:${PORT}`);
  });
}

startServer().catch((err) => {
  console.error('Failed to start server:', err);
  process.exit(1);
});
