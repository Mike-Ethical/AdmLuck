import 'dotenv/config';
import crypto from 'crypto';
import express, { NextFunction, Request, Response } from 'express';
import fs from 'fs';
import http from 'http';
import path from 'path';
import { Pool } from 'pg';
import { Server as SocketIOServer } from 'socket.io';
import { fileURLToPath } from 'url';
import { createServer as createViteServer } from 'vite';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

function resolveListenPort(): number {
  const idx = process.argv.indexOf('--port');
  if (idx !== -1 && process.argv[idx + 1]) {
    const cliPort = Number(process.argv[idx + 1]);
    if (Number.isInteger(cliPort) && cliPort > 0) return cliPort;
  }
  for (const arg of process.argv) {
    if (arg.startsWith('--port=')) {
      const cliPort = Number(arg.slice('--port='.length));
      if (Number.isInteger(cliPort) && cliPort > 0) return cliPort;
    }
  }
  const envPort = Number(process.env.PORT);
  const nginxPort = Number(process.env.NGINX_PORT);
  if (Number.isInteger(envPort) && envPort > 0 && (!nginxPort || envPort !== nginxPort)) {
    return envPort;
  }
  return Number(process.env.DEFAULT_APP_PORT) || 3000;
}

const PORT = resolveListenPort();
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
const AMVGG_VALUES_UNIT = 'ridePotionX100V6';
const VALUE_SCALE_MULTIPLIER = 100;
const PET_WEAR_MIN_RAW_VALUE = 1;
const DEFAULT_RIDE_POTION_MULTIPLIER = 143;
const DEFAULT_GIVEAWAY_DURATION_MS = 2 * 60 * 1000;
const MIN_GIVEAWAY_DURATION_MS = 60 * 1000;
const MAX_GIVEAWAY_DURATION_MS = 24 * 60 * 60 * 1000;

const OWNER_USER_IDS = new Set<number>([1217156548]); // pinkisnotsus_lol
const PRIMARY_OWNER_ID = 1217156548;
const MAX_OPEN_MATCHES_PER_USER = 5;

function resolveDataDir(): string {
  const fallbackDir = path.resolve(__dirname, '.data');
  const configured = (process.env.DATA_DIR || process.env.RENDER_DISK_PATH || '').trim();
  const candidates: string[] = [];
  if (configured) {
    candidates.push(path.resolve(configured));
  } else if (process.env.RENDER === 'true' && fs.existsSync('/var/data')) {
    candidates.push('/var/data');
  }
  candidates.push(fallbackDir);

  for (const dir of candidates) {
    try {
      if (!fs.existsSync(dir)) {
        fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
      }
      fs.accessSync(dir, fs.constants.R_OK | fs.constants.W_OK);
      return dir;
    } catch (err) {
      console.warn(`[storage] Data directory "${dir}" is not writable, trying fallback.`, err);
    }
  }
  return fallbackDir;
}

const DATA_DIR = resolveDataDir();
const USERS_FILE = path.join(DATA_DIR, 'users.json');
const SESSIONS_FILE = path.join(DATA_DIR, 'sessions.json');
const CHAT_FILE = path.join(DATA_DIR, 'chat.json');
const VALUES_FILE = path.join(DATA_DIR, 'values.json');
const MATCHES_FILE = path.join(DATA_DIR, 'matches.json');
const GIVEAWAYS_FILE = path.join(DATA_DIR, 'giveaways.json');
const RAINS_FILE = path.join(DATA_DIR, 'rains.json');
const JACKPOT_FILE = path.join(DATA_DIR, 'jackpot.json');
const BLACKJACK_FILE = path.join(DATA_DIR, 'blackjack.json');
const RPS_FILE = path.join(DATA_DIR, 'rps.json');
const AUDIT_FILE = path.join(DATA_DIR, 'audit.json');
const STATS_FILE = path.join(DATA_DIR, 'stats.json');
const BOT_SETTINGS_FILE = path.join(DATA_DIR, 'bot-settings.json');
const ANNOUNCEMENT_FILE = path.join(DATA_DIR, 'announcement.json');
const REMOTE_STORE_FILES = {
  users: USERS_FILE,
  sessions: SESSIONS_FILE,
  chat: CHAT_FILE,
  matches: MATCHES_FILE,
  giveaways: GIVEAWAYS_FILE,
  rains: RAINS_FILE,
  jackpot: JACKPOT_FILE,
  blackjack: BLACKJACK_FILE,
  rps: RPS_FILE,
  audit: AUDIT_FILE,
  stats: STATS_FILE,
  botSettings: BOT_SETTINGS_FILE,
  announcement: ANNOUNCEMENT_FILE,
} as const;
type RemoteStoreKey = keyof typeof REMOTE_STORE_FILES;
const REMOTE_STORE_KEYS = Object.keys(REMOTE_STORE_FILES) as RemoteStoreKey[];

let dbPool: Pool | null = null;
let isPostgresReady = false;
let isHydratingFromRemote = false;
const pendingRemoteSaves = new Map<RemoteStoreKey, string>();
let remoteFlushTimer: NodeJS.Timeout | null = null;
let remoteFlushPromise: Promise<void> | null = null;

function shouldUsePgSsl(connectionString: string): boolean | { rejectUnauthorized: boolean } {
  if (String(process.env.PGSSLMODE || '').toLowerCase() === 'disable') {
    return false;
  }
  try {
    const parsed = new URL(connectionString);
    const sslMode = String(parsed.searchParams.get('sslmode') || '').toLowerCase();
    if (sslMode === 'disable') {
      return false;
    }
    const host = parsed.hostname.toLowerCase();
    if (host === 'localhost' || host === '127.0.0.1' || host === '::1') {
      return false;
    }
  } catch {
    // Fallback to SSL for hosted cloud URLs
  }
  return { rejectUnauthorized: false };
}

function getStorageStatus(): {
  mode: 'postgres' | 'disk' | 'ephemeral';
  isPersistent: boolean;
  label: string;
  warning: string | null;
} {
  if (isPostgresReady && dbPool) {
    return {
      mode: 'postgres',
      isPersistent: true,
      label: 'PostgreSQL Database',
      warning: null,
    };
  }
  const hasExplicitDisk = Boolean(
    (process.env.DATA_DIR || '').trim() ||
    (process.env.RENDER_DISK_PATH || '').trim() ||
    fs.existsSync('/var/data')
  );
  if (process.env.RENDER === 'true' && !hasExplicitDisk) {
    return {
      mode: 'ephemeral',
      isPersistent: false,
      label: 'Temporary Storage (Resets on Deploy)',
      warning: 'Render is using temporary storage that wipes users and inventories on every deploy. Add a free Postgres DATABASE_URL environment variable (or attach a Persistent Disk at /var/data) to keep all data permanently.',
    };
  }
  return {
    mode: 'disk',
    isPersistent: true,
    label: hasExplicitDisk ? 'Persistent Disk' : 'Local Disk',
    warning: null,
  };
}

function scheduleRemoteFlush(delayMs = 120) {
  if (!isPostgresReady || !dbPool || remoteFlushTimer) return;
  remoteFlushTimer = setTimeout(() => {
    remoteFlushTimer = null;
    void flushRemoteSaves();
  }, delayMs);
  remoteFlushTimer.unref?.();
}

function queueRemoteSave(key: RemoteStoreKey, data: unknown) {
  if (!isPostgresReady || !dbPool || isHydratingFromRemote) return;
  try {
    pendingRemoteSaves.set(key, JSON.stringify(data));
    scheduleRemoteFlush();
  } catch (err) {
    console.error(`[postgres] Failed to serialize store "${key}":`, err);
  }
}

async function flushRemoteSaves(): Promise<void> {
  if (remoteFlushTimer) {
    clearTimeout(remoteFlushTimer);
    remoteFlushTimer = null;
  }
  if (!isPostgresReady || !dbPool) return;
  if (remoteFlushPromise) {
    await remoteFlushPromise;
    if (pendingRemoteSaves.size === 0) return;
  }
  if (pendingRemoteSaves.size === 0) return;

  const batch = Array.from(pendingRemoteSaves.entries());
  pendingRemoteSaves.clear();

  const pool = dbPool;
  const run = (async () => {
    const now = Date.now();
    for (const [key, payload] of batch) {
      try {
        await pool.query(
          `INSERT INTO app_state (store_key, payload, updated_at)
           VALUES ($1, $2::jsonb, $3)
           ON CONFLICT (store_key)
           DO UPDATE SET payload = EXCLUDED.payload, updated_at = EXCLUDED.updated_at`,
          [key, payload, now]
        );
      } catch (err) {
        if (!pendingRemoteSaves.has(key)) {
          pendingRemoteSaves.set(key, payload);
        }
        console.error(`[postgres] Failed to save store "${key}":`, err instanceof Error ? err.message : err);
      }
    }
  })();

  remoteFlushPromise = run;
  try {
    await run;
  } finally {
    if (remoteFlushPromise === run) {
      remoteFlushPromise = null;
    }
  }
}

async function initPostgresPersistence(): Promise<void> {
  const databaseUrl = (process.env.DATABASE_URL || '').trim();
  if (!databaseUrl) return;

  const candidatePool = new Pool({
    connectionString: databaseUrl,
    ssl: shouldUsePgSsl(databaseUrl),
    max: 5,
    idleTimeoutMillis: 30000,
    connectionTimeoutMillis: 10000,
  });

  try {
    await candidatePool.query(
      `CREATE TABLE IF NOT EXISTS app_state (
         store_key TEXT PRIMARY KEY,
         payload JSONB NOT NULL,
         updated_at BIGINT NOT NULL
       )`
    );

    const { rows } = await candidatePool.query<{ store_key: string; payload: unknown }>(
      `SELECT store_key, payload FROM app_state`
    );

    dbPool = candidatePool;
    isPostgresReady = true;

    if (rows.length > 0) {
      isHydratingFromRemote = true;
      let hydratedCount = 0;
      try {
        for (const row of rows) {
          const key = row.store_key as RemoteStoreKey;
          const filePath = REMOTE_STORE_FILES[key];
          if (!filePath || row.payload === undefined || row.payload === null) continue;
          writeJsonAtomic(filePath, row.payload);
          hydratedCount += 1;
        }
        loadPersistentStores();
        loadBotSettings();
        loadAnnouncement();
      } finally {
        isHydratingFromRemote = false;
      }
      console.log(`[postgres] Restored ${hydratedCount} state store(s) from PostgreSQL.`);
      // Persist any startup migrations/pruning back to PostgreSQL cleanly
      queueRemoteSave('users', Object.fromEntries(usersStore.entries()));
      queueRemoteSave('sessions', Object.fromEntries(sessionsStore.entries()));
      queueRemoteSave('stats', siteStats);
      await flushRemoteSaves();
    } else {
      console.log('[postgres] Connected to empty database; seeding current local state.');
      queueRemoteSave('users', Object.fromEntries(usersStore.entries()));
      queueRemoteSave('sessions', Object.fromEntries(sessionsStore.entries()));
      queueRemoteSave('chat', chatHistory.slice(-CHAT_HISTORY_LIMIT));
      queueRemoteSave('matches', Array.from(matchesStore.values()));
      queueRemoteSave('giveaways', Array.from(giveawaysStore.values()));
      queueRemoteSave('rains', Array.from(rainsStore.values()));
      queueRemoteSave('jackpot', {
        nextJackpotRoundId,
        current: currentJackpotRound,
        history: jackpotHistory.slice(0, JACKPOT_HISTORY_LIMIT),
      });
      queueRemoteSave('blackjack', {
        nextBlackjackId,
        matches: Array.from(blackjackStore.values()).sort((a, b) => b.id - a.id).slice(0, 120),
      });
      queueRemoteSave('rps', {
        nextRpsId,
        matches: Array.from(rpsStore.values()).sort((a, b) => b.id - a.id).slice(0, 120),
      });
      queueRemoteSave('audit', auditLogs.slice(0, AUDIT_HISTORY_LIMIT));
      queueRemoteSave('stats', siteStats);
      queueRemoteSave('botSettings', botSettings);
      queueRemoteSave('announcement', activeAnnouncement);
      await flushRemoteSaves();
    }
  } catch (err) {
    console.error('[postgres] Connection failed; falling back to local disk storage:', err instanceof Error ? err.message : err);
    isPostgresReady = false;
    dbPool = null;
    try {
      await candidatePool.end();
    } catch {
      // ignore cleanup error
    }
  }
}

const JACKPOT_COUNTDOWN_MS = 30 * 1000;
const JACKPOT_SPIN_DURATION_MS = 6000;
const JACKPOT_HISTORY_LIMIT = 50;
const COINFLIP_PRE_TOSS_WAIT_MS = 0;
const COINFLIP_FLIP_DURATION_MS = 4800;
const BLACKJACK_TURN_MS = 25 * 1000;
const BLACKJACK_START_DELAY_MS = 5 * 1000;
const BLACKJACK_MIN_PLAYERS = 2;
const BLACKJACK_MAX_PLAYERS = 2;
const BLACKJACK_HISTORY_LIMIT = 40;
const RPS_ROUND_TIMEOUT_MS = 15 * 1000;
const RPS_REVEAL_MS = 2500;
const RPS_TARGET_WINS = 2;
const RPS_HISTORY_LIMIT = 40;
const MAX_COINFLIP_ITEMS = 20;
const MAX_COINFLIP_HARD_CAP = 500;
const CHAT_HISTORY_LIMIT = 50;
const AUDIT_HISTORY_LIMIT = 500;
const CHAT_COOLDOWN_MS = 700;
const RAIN_DEPOSIT_WINDOW_MS = 3 * 24 * 60 * 60 * 1000;
const MIN_RAIN_DURATION_MS = 30 * 1000;
const MAX_RAIN_DURATION_MS = 7 * 24 * 60 * 60 * 1000;

type PetVariantCode = 'np' | 'r' | 'f' | 'fr' | 'n' | 'nr' | 'nf' | 'nfr' | 'm' | 'mr' | 'mf' | 'mfr';

type ItemCategory = 'pet' | 'petwear' | 'potion' | 'item';

interface AmvggPetValue {
  catalogId: string;
  baseId?: string;
  baseName?: string;
  variant?: PetVariantCode;
  category?: ItemCategory;
  name: string;
  value: number;
  imageUrl: string;
}

interface AmvggPetGroup {
  baseId: string;
  name: string;
  category?: ItemCategory;
  imageUrl: string;
  maxValue: number;
  variants: Partial<Record<PetVariantCode, { catalogId: string; name: string; value: number }>>;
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
  maxJoinItems?: number;
  status: 'open' | 'flipping' | 'completed';
  playerId?: number;
  playerUsername?: string;
  playerAvatarUrl?: string;
  playerItems?: InventoryItem[];
  playerValue?: number;
  winnerSide?: 0 | 1;
  winnerId?: number;
  outcomeHash?: string;
  serverSeed?: string;
  serverSeedHash?: string;
  clientSeed?: string;
  rollTicket?: number;
  starterChancePct?: number;
  flipStartedAt?: number;
  flipEndsAt?: number;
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
  durationMs?: number;
}

interface ChatGiveawayPayload {
  id: number;
  starterId: number;
  starterUsername: string;
  starterAvatarUrl: string;
  item: InventoryItem;
  participantIds: number[];
  participantsCount: number;
  status: 'open' | 'ended';
  winnerId?: number;
  winnerUsername?: string;
  createdAt: number;
  endsAt: number;
  durationMs: number;
}

interface StoredRain {
  id: number;
  starterId: number;
  starterUsername: string;
  starterAvatarUrl: string;
  items: InventoryItem[];
  totalValue: number;
  requireDeposit3Days: boolean;
  inventoryBacked?: boolean;
  participants: Array<{ userId: number; username: string }>;
  winners?: Array<{ userId: number; username: string; itemName: string; itemValue: number }>;
  status: 'open' | 'ended' | 'cancelled';
  createdAt: number;
  endsAt: number;
  endedAt?: number;
  durationMs: number;
}

interface ChatRainPayload {
  id: number;
  starterId: number;
  starterUsername: string;
  starterAvatarUrl: string;
  items: InventoryItem[];
  totalValue: number;
  requireDeposit3Days: boolean;
  participantIds: number[];
  participantsCount: number;
  winners?: Array<{ userId: number; username: string; itemName: string; itemValue: number }>;
  status: 'open' | 'ended' | 'cancelled';
  createdAt: number;
  endsAt: number;
  durationMs: number;
}

interface JackpotEntry {
  entryId: string;
  userId: number;
  username: string;
  avatarUrl: string;
  item: InventoryItem;
  value: number;
  color: string;
  joinedAt: number;
  ticketStart: number;
  ticketEnd: number;
  chancePct: number;
}

interface JackpotRound {
  id: number;
  status: 'open' | 'countdown' | 'spinning' | 'completed';
  entries: JackpotEntry[];
  totalValue: number;
  createdAt: number;
  countdownEndsAt: number | null;
  spinningStartedAt: number | null;
  completedAt: number | null;
  serverSeed: string;
  serverSeedHash: string;
  clientSeed: string;
  nonce: number;
  winningTicketPct: number | null;
  winningRollValue: number | null;
  winnerId?: number;
  winnerUsername?: string;
  winnerAvatarUrl?: string;
  winnerEntryId?: string;
  winnerChancePct?: number;
}

type CardSuit = 'spades' | 'hearts' | 'diamonds' | 'clubs';
type CardRank = 'A' | '2' | '3' | '4' | '5' | '6' | '7' | '8' | '9' | '10' | 'J' | 'Q' | 'K';

interface PlayingCard {
  rank: CardRank;
  suit: CardSuit;
}

type BlackjackHandStatus = 'waiting' | 'playing' | 'stand' | 'bust' | 'blackjack';

interface BlackjackPlayerSeat {
  userId: number;
  username: string;
  avatarUrl: string;
  item: InventoryItem;
  items?: InventoryItem[];
  value: number;
  hand: PlayingCard[];
  score: number;
  status: BlackjackHandStatus;
  isHost: boolean;
}

interface BlackjackMatch {
  id: number;
  status: 'open' | 'starting' | 'playing' | 'completed' | 'cancelled';
  maxPlayers: number;
  minJoinValue: number;
  maxJoinValue: number;
  players: BlackjackPlayerSeat[];
  hostId: number;
  hostUsername: string;
  hostAvatarUrl: string;
  hostItem: InventoryItem;
  hostValue: number;
  joinerId?: number;
  joinerUsername?: string;
  joinerAvatarUrl?: string;
  joinerItem?: InventoryItem;
  joinerValue?: number;
  deck: PlayingCard[];
  hostHand: PlayingCard[];
  hostScore: number;
  hostStatus: BlackjackHandStatus;
  joinerHand: PlayingCard[];
  joinerScore: number;
  joinerStatus: BlackjackHandStatus;
  turn: 'host' | 'joiner' | null;
  turnIndex: number | null;
  turnEndsAt: number | null;
  startAt: number | null;
  winnerId?: number;
  winnerUsername?: string;
  resultText?: string;
  createdAt: number;
  startedAt?: number;
  completedAt?: number;
}

type RpsMove = 'rock' | 'paper' | 'scissors';

interface RpsSeat {
  userId: number;
  username: string;
  avatarUrl: string;
  item: InventoryItem;
  items?: InventoryItem[];
  value: number;
  isHost: boolean;
}

interface RpsRoundEntry {
  round: number;
  hostMove: RpsMove;
  joinerMove: RpsMove;
  winner: 'host' | 'joiner' | 'tie';
}

interface RpsMatch {
  id: number;
  status: 'open' | 'choosing' | 'revealing' | 'completed' | 'cancelled';
  minJoinValue: number;
  maxJoinValue: number;
  players: RpsSeat[];
  hostId: number;
  hostUsername: string;
  hostAvatarUrl: string;
  hostItem: InventoryItem;
  hostValue: number;
  joinerId?: number;
  joinerUsername?: string;
  joinerAvatarUrl?: string;
  joinerItem?: InventoryItem;
  joinerValue?: number;
  currentRound: number;
  hostWins: number;
  joinerWins: number;
  hostMove: RpsMove | null;
  joinerMove: RpsMove | null;
  roundEndsAt: number | null;
  revealEndsAt: number | null;
  roundHistory: RpsRoundEntry[];
  lastRoundWinner: 'host' | 'joiner' | 'tie' | null;
  winnerId?: number;
  winnerUsername?: string;
  resultText?: string;
  createdAt: number;
  startedAt?: number;
  completedAt?: number;
}

interface ChatReplyPayload {
  id: string;
  userid: number;
  displayname: string;
  message: string;
}

interface ChatMessage {
  id: string;
  userid: number;
  displayname: string;
  rank: number;
  thumbnail: string;
  message: string;
  timestamp: number;
  giveaway?: ChatGiveawayPayload;
  rain?: ChatRainPayload;
  replyTo?: ChatReplyPayload;
}

interface PendingVerification {
  mode: 'outfit' | 'bio';
  userId: number;
  username: string;
  displayName: string;
  phrase: string;
  clientIp?: string;
  expiresAt: number;
}

interface StoredUser {
  userId: number;
  username: string;
  displayName: string;
  avatarUrl: string;
  role?: 'owner' | 'coowner' | 'mod' | 'user';
  banned?: boolean;
  banReason?: string;
  bannedAt?: number;
  mutedUntil?: number;
  muteReason?: string;
  profit: number;
  totalWagered?: number;
  wins?: number;
  matchesPlayed?: number;
  lastDepositAt?: number;
  inventory: InventoryItem[];
  history: Array<{
    timestamp: string;
    text: string;
  }>;
  createdAt: number;
  updatedAt: number;
}

function collectEscrowedItemIds(): Set<string> {
  const locked = new Set<string>();
  for (const m of matchesStore.values()) {
    if (m.status !== 'open' && m.status !== 'flipping') continue;
    for (const it of m.starterItems || []) {
      if (it && it.id) locked.add(it.id);
    }
    for (const it of m.playerItems || []) {
      if (it && it.id) locked.add(it.id);
    }
  }
  if (
    currentJackpotRound &&
    (currentJackpotRound.status === 'open' ||
      currentJackpotRound.status === 'countdown' ||
      currentJackpotRound.status === 'spinning')
  ) {
    for (const entry of currentJackpotRound.entries || []) {
      if (entry?.item && entry.item.id) {
        locked.add(entry.item.id);
      }
    }
  }
  for (const bj of blackjackStore.values()) {
    if (bj.status !== 'open' && bj.status !== 'starting' && bj.status !== 'playing') continue;
    for (const seat of bj.players || []) {
      const seatItems = Array.isArray(seat.items) && seat.items.length > 0 ? seat.items : (seat.item ? [seat.item] : []);
      for (const it of seatItems) {
        if (it && it.id) locked.add(it.id);
      }
    }
  }
  for (const rps of rpsStore.values()) {
    if (rps.status !== 'open' && rps.status !== 'choosing' && rps.status !== 'revealing') continue;
    for (const seat of rps.players || []) {
      const seatItems = Array.isArray(seat.items) && seat.items.length > 0 ? seat.items : (seat.item ? [seat.item] : []);
      for (const it of seatItems) {
        if (it && it.id) locked.add(it.id);
      }
    }
  }
  for (const g of giveawaysStore.values()) {
    if (g.status !== 'open') continue;
    if (g.item && g.item.id) locked.add(g.item.id);
  }
  for (const r of rainsStore.values()) {
    if (r.status !== 'open') continue;
    for (const it of r.items || []) {
      if (it && it.id) locked.add(it.id);
    }
  }
  return locked;
}

function collectOtherUsersItemIds(excludeUserId: number): Set<string> {
  const owned = new Set<string>();
  for (const u of usersStore.values()) {
    if (u.userId === excludeUserId) continue;
    for (const it of u.inventory || []) {
      if (it && it.id) owned.add(it.id);
    }
  }
  return owned;
}

function awardItemsToUser(user: StoredUser, items: InventoryItem[]) {
  const physical: InventoryItem[] = [];
  const otherOwned = collectOtherUsersItemIds(user.userId);
  for (const item of items) {
    if (!item || item.catalogId === 'lucknotes') continue;
    if (item.id && !otherOwned.has(item.id)) {
      physical.push(item);
    } else if (item.id && otherOwned.has(item.id)) {
      recordAudit('security', user.userId, user.username, 'Blocked duplicate item ID award', `${item.name} (${item.id})`);
    }
  }
  if (physical.length > 0) {
    user.inventory = dedupeInventoryItems([...user.inventory, ...physical]);
  }
}

function resolveCatalogItemSnapshot(item: InventoryItem): InventoryItem {
  const match =
    (item.catalogId
      ? petValuesByCatalogId.get(item.catalogId) || allSyncedPetValuesByCatalogId.get(item.catalogId)
      : undefined) ||
    petValuesByNameLower.get(item.name.toLowerCase()) ||
    allSyncedPetValuesByNameLower.get(item.name.toLowerCase());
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

interface StoredSession {
  userId: number;
  createdAt: number;
  expiresAt: number;
}

interface CoinflipTaxSettings {
  enabled: boolean;
  minItems: number;
  maxTaxValue: number;
  maxSharePct: number;
  minTotalPot: number;
  recipientUserId: number;
  totalTaxedPets: number;
  totalTaxedValue: number;
  updatedAt: number;
}

interface SiteStats {
  totalMatches: number;
  totalValueFlipped: number;
  leaderboardRewardsEndsAt?: number;
  valueUnit?: string;
  coinflipTax?: CoinflipTaxSettings;
  minOneElve?: boolean;
  rpsBotReconcileV1?: boolean;
  ownerPruneSubOneElveV1?: boolean;
}

const LEADERBOARD_REWARD_PERIOD_MS = 14 * 24 * 60 * 60 * 1000;
const LEADERBOARD_REWARDS: Record<number, number> = {
  1: 400,
  2: 250,
  3: 150,
};

type AuditCategory = 'match' | 'giveaway' | 'tip' | 'admin' | 'auth' | 'security' | 'chat';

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
const usersStore = new Map<number, StoredUser>();
const sessionsStore = new Map<string, StoredSession>();
const socketTokenToSession = new Map<string, string>();
const avatarImageCache = new Map<number, { body: Buffer; contentType: string; expiresAt: number }>();
const chatHistory: ChatMessage[] = [];
const auditLogs: AuditLogEntry[] = [];
const allSyncedPetValues: AmvggPetValue[] = [];
const allSyncedPetValuesByCatalogId = new Map<string, AmvggPetValue>();
const allSyncedPetValuesByNameLower = new Map<string, AmvggPetValue>();
const petValuesList: AmvggPetValue[] = [];
const petValuesByCatalogId = new Map<string, AmvggPetValue>();
const petValuesByNameLower = new Map<string, AmvggPetValue>();
const petBaseGroupsList: AmvggPetGroup[] = [];
const petBaseGroupsById = new Map<string, AmvggPetGroup>();
let lastValuesSyncedAt = 0;
const matchesStore = new Map<number, StoredMatch>();
let nextMatchId = 1;
const coinflipFinalizeTimers = new Map<number, NodeJS.Timeout>();
const giveawaysStore = new Map<number, StoredGiveaway>();
let nextGiveawayId = 1;
const rainsStore = new Map<number, StoredRain>();
let nextRainId = 1;
const rainTimers = new Map<number, NodeJS.Timeout>();
const JACKPOT_COLORS = [
  '#3b82f6',
  '#f59e0b',
  '#10b981',
  '#ec4899',
  '#8b5cf6',
  '#06b6d4',
  '#ef4444',
  '#84cc16',
  '#f97316',
  '#14b8a6',
];
let nextJackpotRoundId = 1;
let currentJackpotRound: JackpotRound | null = null;
const jackpotHistory: JackpotRound[] = [];
let jackpotCountdownTimer: NodeJS.Timeout | null = null;
let jackpotFinalizeTimer: NodeJS.Timeout | null = null;

function createFreshJackpotRound(): JackpotRound {
  const serverSeed = crypto.randomBytes(32).toString('hex');
  const serverSeedHash = crypto.createHash('sha256').update(serverSeed).digest('hex');
  const id = nextJackpotRoundId++;
  return {
    id,
    status: 'open',
    entries: [],
    totalValue: 0,
    createdAt: Date.now(),
    countdownEndsAt: null,
    spinningStartedAt: null,
    completedAt: null,
    serverSeed,
    serverSeedHash,
    clientSeed: `admluck-jackpot-round-${id}`,
    nonce: 0,
    winningTicketPct: null,
    winningRollValue: null,
  };
}

function recalcJackpotChances(round: JackpotRound) {
  let total = 0;
  for (const e of round.entries) {
    total += Math.max(0, Number(e.value) || 0);
  }
  round.totalValue = total;
  let running = 0;
  for (const e of round.entries) {
    const val = Math.max(0, Number(e.value) || 0);
    const pct = total > 0 ? (val / total) * 100 : 0;
    e.ticketStart = Number(running.toFixed(6));
    running += pct;
    e.ticketEnd = Number(running.toFixed(6));
    e.chancePct = Number(pct.toFixed(4));
  }
  if (round.entries.length > 0) {
    round.entries[round.entries.length - 1].ticketEnd = 100;
  }
}

function buildJackpotClientSeed(round: JackpotRound): string {
  const summary = round.entries
    .map((e) => `${e.userId}:${e.item.id}:${e.value}`)
    .join('|');
  return crypto
    .createHash('sha256')
    .update(`admluck-jp-${round.id}|${summary}`)
    .digest('hex')
    .slice(0, 24);
}

function countUniqueJackpotPlayers(round: JackpotRound): number {
  const ids = new Set<number>();
  for (const e of round.entries) {
    ids.add(e.userId);
  }
  return ids.size;
}

function sanitizeJackpotRoundForClient(round: JackpotRound) {
  const revealSeed = round.status === 'spinning' || round.status === 'completed';
  const visibleEntries = siteStats.minOneElve
    ? round.entries.filter((e) => e && e.item && isItemVisibleUnderMinElve(e.item))
    : round.entries;
  const visibleTotalValue = siteStats.minOneElve
    ? roundValue(visibleEntries.reduce((sum, e) => sum + (Number(e.value) || 0), 0))
    : round.totalValue;
  const uniqueIds = new Set<number>();
  for (const e of visibleEntries) uniqueIds.add(e.userId);
  const uniquePlayers = siteStats.minOneElve ? uniqueIds.size : countUniqueJackpotPlayers(round);
  return {
    id: round.id,
    status: round.status,
    entries: visibleEntries,
    uniquePlayers,
    totalValue: visibleTotalValue,
    createdAt: round.createdAt,
    countdownEndsAt: round.countdownEndsAt,
    spinningStartedAt: round.spinningStartedAt,
    completedAt: round.completedAt,
    serverSeedHash: round.serverSeedHash,
    serverSeed: revealSeed ? round.serverSeed : null,
    clientSeed: round.clientSeed,
    nonce: round.nonce,
    winningTicketPct: revealSeed ? round.winningTicketPct : null,
    winningRollValue: revealSeed ? round.winningRollValue : null,
    winnerId: revealSeed ? round.winnerId : undefined,
    winnerUsername: revealSeed ? round.winnerUsername : undefined,
    winnerAvatarUrl: revealSeed ? round.winnerAvatarUrl : undefined,
    winnerEntryId: revealSeed ? round.winnerEntryId : undefined,
    winnerChancePct: revealSeed ? round.winnerChancePct : undefined,
    spinDurationMs: JACKPOT_SPIN_DURATION_MS,
    countdownDurationMs: JACKPOT_COUNTDOWN_MS,
  };
}

function persistJackpot() {
  const payload = {
    nextJackpotRoundId,
    current: currentJackpotRound,
    history: jackpotHistory.slice(0, JACKPOT_HISTORY_LIMIT),
  };
  try {
    writeJsonAtomic(JACKPOT_FILE, payload);
  } catch (err) {
    console.error('Failed to persist jackpot store:', err);
  }
  queueRemoteSave('jackpot', payload);
}

const blackjackStore = new Map<number, BlackjackMatch>();
let nextBlackjackId = 1;
const blackjackTurnTimers = new Map<number, NodeJS.Timeout>();
const blackjackStartTimers = new Map<number, NodeJS.Timeout>();
const blackjackBotTimers = new Map<number, NodeJS.Timeout>();

const rpsStore = new Map<number, RpsMatch>();
let nextRpsId = 1;
const rpsRoundTimers = new Map<number, NodeJS.Timeout>();
const rpsRevealTimers = new Map<number, NodeJS.Timeout>();
const rpsBotTimers = new Map<number, NodeJS.Timeout>();

function createShuffledDeck(): PlayingCard[] {
  const suits: CardSuit[] = ['spades', 'hearts', 'diamonds', 'clubs'];
  const ranks: CardRank[] = ['A', '2', '3', '4', '5', '6', '7', '8', '9', '10', 'J', 'Q', 'K'];
  const deck: PlayingCard[] = [];
  for (const suit of suits) {
    for (const rank of ranks) {
      deck.push({ rank, suit });
    }
  }
  for (let i = deck.length - 1; i > 0; i--) {
    const j = crypto.randomInt(i + 1);
    const tmp = deck[i];
    deck[i] = deck[j];
    deck[j] = tmp;
  }
  return deck;
}

function calcBlackjackScore(hand: PlayingCard[]): number {
  let total = 0;
  let aces = 0;
  for (const card of hand) {
    if (card.rank === 'A') {
      total += 11;
      aces += 1;
    } else if (card.rank === 'K' || card.rank === 'Q' || card.rank === 'J') {
      total += 10;
    } else {
      total += Number(card.rank) || 0;
    }
  }
  while (total > 21 && aces > 0) {
    total -= 10;
    aces -= 1;
  }
  return total;
}

function computeFairJoinRange(baseValue: number) {
  const safeVal = Math.max(1, roundValue(baseValue));
  const spread = Math.max(2, Math.floor(safeVal * 0.05));
  return {
    minJoinValue: Math.max(1, safeVal - spread),
    maxJoinValue: safeVal + spread,
  };
}

function computeBlackjackValueRange(hostValue: number) {
  return computeFairJoinRange(hostValue);
}

function getSeatItems(seat: BlackjackPlayerSeat): InventoryItem[] {
  if (Array.isArray(seat.items) && seat.items.length > 0) return seat.items;
  return seat.item ? [seat.item] : [];
}

function syncLegacyBlackjackFields(m: BlackjackMatch) {
  const host = m.players[0];
  if (host) {
    m.hostId = host.userId;
    m.hostUsername = host.username;
    m.hostAvatarUrl = host.avatarUrl;
    m.hostItem = host.item;
    m.hostValue = host.value;
    m.hostHand = host.hand;
    m.hostScore = host.score;
    m.hostStatus = host.status;
  }
  const joiner = m.players[1];
  if (joiner) {
    m.joinerId = joiner.userId;
    m.joinerUsername = joiner.username;
    m.joinerAvatarUrl = joiner.avatarUrl;
    m.joinerItem = joiner.item;
    m.joinerValue = joiner.value;
    m.joinerHand = joiner.hand;
    m.joinerScore = joiner.score;
    m.joinerStatus = joiner.status;
  }
  m.turn = m.turnIndex === 0 ? 'host' : m.turnIndex === 1 ? 'joiner' : null;
}

function normalizeBlackjackMatch(raw: BlackjackMatch): BlackjackMatch {
  const players: BlackjackPlayerSeat[] = Array.isArray(raw.players) && raw.players.length > 0
    ? raw.players.map((p, idx) => {
        const seatItems = Array.isArray(p.items) && p.items.length > 0
          ? p.items
          : p.item
            ? [p.item]
            : [];
        const seatVal = seatItems.length > 0
          ? roundValue(seatItems.reduce((sum, it) => sum + (Number(it?.value) || 0), 0))
          : roundValue(Number(p.value) || 0);
        return {
          userId: Number(p.userId),
          username: String(p.username || 'Player'),
          avatarUrl: typeof p.avatarUrl === 'string' ? p.avatarUrl : '',
          item: seatItems[0] || p.item,
          items: seatItems,
          value: seatVal,
          hand: Array.isArray(p.hand) ? p.hand : [],
          score: Number(p.score) || 0,
          status: (p.status || 'waiting') as BlackjackHandStatus,
          isHost: idx === 0 || Boolean(p.isHost),
        };
      })
    : [
        {
          userId: raw.hostId,
          username: raw.hostUsername || 'Host',
          avatarUrl: raw.hostAvatarUrl || '',
          item: raw.hostItem,
          items: raw.hostItem ? [raw.hostItem] : [],
          value: roundValue(Number(raw.hostValue) || 0),
          hand: Array.isArray(raw.hostHand) ? raw.hostHand : [],
          score: Number(raw.hostScore) || 0,
          status: (raw.hostStatus || 'waiting') as BlackjackHandStatus,
          isHost: true,
        },
        ...(raw.joinerId && raw.joinerItem
          ? [{
              userId: raw.joinerId,
              username: raw.joinerUsername || 'Player',
              avatarUrl: raw.joinerAvatarUrl || '',
              item: raw.joinerItem,
              items: [raw.joinerItem],
              value: roundValue(Number(raw.joinerValue) || 0),
              hand: Array.isArray(raw.joinerHand) ? raw.joinerHand : [],
              score: Number(raw.joinerScore) || 0,
              status: (raw.joinerStatus || 'waiting') as BlackjackHandStatus,
              isHost: false,
            }]
          : []),
      ];

  const hostVal = players[0]?.value || Number(raw.hostValue) || 1;
  const range = computeFairJoinRange(hostVal);
  const maxPlayers = BLACKJACK_MAX_PLAYERS;
  const turnIndex =
    typeof raw.turnIndex === 'number' && raw.turnIndex >= 0 && raw.turnIndex < players.length
      ? raw.turnIndex
      : raw.turn === 'host'
        ? 0
        : raw.turn === 'joiner' && players.length > 1
          ? 1
          : null;

  const normalized: BlackjackMatch = {
    ...raw,
    maxPlayers,
    minJoinValue: range.minJoinValue,
    maxJoinValue: range.maxJoinValue,
    players,
    turnIndex,
    startAt: typeof raw.startAt === 'number' ? raw.startAt : null,
    turnEndsAt: typeof raw.turnEndsAt === 'number' ? raw.turnEndsAt : null,
    deck: Array.isArray(raw.deck) ? raw.deck : [],
  };
  syncLegacyBlackjackFields(normalized);
  return normalized;
}

function sanitizeBlackjackForClient(m: BlackjackMatch) {
  syncLegacyBlackjackFields(m);
  const potValue = roundValue(m.players.reduce((sum, p) => sum + (Number(p.value) || 0), 0));
  return {
    id: m.id,
    status: m.status,
    maxPlayers: m.maxPlayers,
    minJoinValue: m.minJoinValue,
    maxJoinValue: m.maxJoinValue,
    players: m.players.map((p) => {
      const seatItems = getSeatItems(p);
      return {
        userId: p.userId,
        username: p.username,
        avatarUrl: p.avatarUrl,
        item: seatItems[0] || p.item,
        items: seatItems,
        value: p.value,
        hand: p.hand,
        score: p.score,
        status: p.status,
        isHost: p.isHost,
      };
    }),
    hostId: m.hostId,
    hostUsername: m.hostUsername,
    hostAvatarUrl: m.hostAvatarUrl,
    hostItem: m.hostItem,
    hostValue: m.hostValue,
    joinerId: m.joinerId,
    joinerUsername: m.joinerUsername,
    joinerAvatarUrl: m.joinerAvatarUrl,
    joinerItem: m.joinerItem,
    joinerValue: m.joinerValue,
    hostHand: m.hostHand,
    hostScore: m.hostScore,
    hostStatus: m.hostStatus,
    joinerHand: m.joinerHand,
    joinerScore: m.joinerScore,
    joinerStatus: m.joinerStatus,
    turn: m.turn,
    turnIndex: m.turnIndex,
    turnEndsAt: m.turnEndsAt,
    startAt: m.startAt,
    winnerId: m.winnerId,
    winnerUsername: m.winnerUsername,
    resultText: m.resultText,
    createdAt: m.createdAt,
    startedAt: m.startedAt,
    completedAt: m.completedAt,
    potValue,
  };
}

function listBlackjackForClient() {
  const all = Array.from(blackjackStore.values()).filter((m) => m.status !== 'cancelled');
  const isVisibleBj = (m: BlackjackMatch) => {
    if (!siteStats.minOneElve) return true;
    if (m.status === 'playing' || m.status === 'starting') return true;
    for (const seat of m.players) {
      for (const it of getSeatItems(seat)) {
        if (!isItemVisibleUnderMinElve(it)) return false;
      }
    }
    return true;
  };
  const statusRank = (s: BlackjackMatch['status']) =>
    s === 'playing' ? 0 : s === 'starting' ? 1 : s === 'open' ? 2 : 3;
  const active = all
    .filter((m) => (m.status === 'playing' || m.status === 'starting' || m.status === 'open') && isVisibleBj(m))
    .sort((a, b) => {
      const dr = statusRank(a.status) - statusRank(b.status);
      if (dr !== 0) return dr;
      return b.createdAt - a.createdAt;
    });
  const recent = all
    .filter((m) => m.status === 'completed' && isVisibleBj(m))
    .sort((a, b) => (b.completedAt || b.createdAt) - (a.completedAt || a.createdAt))
    .slice(0, BLACKJACK_HISTORY_LIMIT);
  return [...active, ...recent].map(sanitizeBlackjackForClient);
}

function persistBlackjack() {
  const keep = Array.from(blackjackStore.values())
    .sort((a, b) => b.id - a.id)
    .slice(0, 120);
  const payload = {
    nextBlackjackId,
    matches: keep,
  };
  try {
    writeJsonAtomic(BLACKJACK_FILE, payload);
  } catch (err) {
    console.error('Failed to persist blackjack store:', err);
  }
  queueRemoteSave('blackjack', payload);
}

function clearBlackjackTurnTimers() {
  for (const t of blackjackTurnTimers.values()) {
    clearTimeout(t);
  }
  blackjackTurnTimers.clear();
  for (const t of blackjackStartTimers.values()) {
    clearTimeout(t);
  }
  blackjackStartTimers.clear();
  for (const t of blackjackBotTimers.values()) {
    clearTimeout(t);
  }
  blackjackBotTimers.clear();
}

function getRpsSeatItems(seat: RpsSeat): InventoryItem[] {
  if (Array.isArray(seat.items) && seat.items.length > 0) return seat.items;
  return seat.item ? [seat.item] : [];
}

function sanitizeRpsForClient(m: RpsMatch, viewerUserId?: number) {
  const potValue = roundValue(m.players.reduce((sum, p) => sum + (Number(p.value) || 0), 0));
  const revealMoves = m.status === 'revealing' || m.status === 'completed';
  const safeHostMove = revealMoves || (viewerUserId !== undefined && viewerUserId === m.hostId) ? m.hostMove : null;
  const safeJoinerMove = revealMoves || (viewerUserId !== undefined && viewerUserId === m.joinerId) ? m.joinerMove : null;

  return {
    id: m.id,
    status: m.status,
    minJoinValue: m.minJoinValue,
    maxJoinValue: m.maxJoinValue,
    players: m.players.map((p) => {
      const seatItems = getRpsSeatItems(p);
      return {
        userId: p.userId,
        username: p.username,
        avatarUrl: p.avatarUrl,
        item: seatItems[0] || p.item,
        items: seatItems,
        value: p.value,
        isHost: p.isHost,
      };
    }),
    hostId: m.hostId,
    hostUsername: m.hostUsername,
    hostAvatarUrl: m.hostAvatarUrl,
    hostItem: m.hostItem,
    hostValue: m.hostValue,
    joinerId: m.joinerId,
    joinerUsername: m.joinerUsername,
    joinerAvatarUrl: m.joinerAvatarUrl,
    joinerItem: m.joinerItem,
    joinerValue: m.joinerValue,
    currentRound: m.currentRound,
    targetWins: RPS_TARGET_WINS,
    hostWins: m.hostWins,
    joinerWins: m.joinerWins,
    hostLocked: Boolean(m.hostMove),
    joinerLocked: Boolean(m.joinerMove),
    hostMove: safeHostMove,
    joinerMove: safeJoinerMove,
    roundEndsAt: m.roundEndsAt,
    revealEndsAt: m.revealEndsAt,
    roundHistory: Array.isArray(m.roundHistory) ? m.roundHistory : [],
    lastRoundWinner: m.lastRoundWinner,
    winnerId: m.winnerId,
    winnerUsername: m.winnerUsername,
    resultText: m.resultText,
    createdAt: m.createdAt,
    startedAt: m.startedAt,
    completedAt: m.completedAt,
    potValue,
  };
}

function listRpsForClient(viewerUserId?: number) {
  const all = Array.from(rpsStore.values()).filter((m) => m.status !== 'cancelled');
  const isVisibleRps = (m: RpsMatch) => {
    if (!siteStats.minOneElve) return true;
    if (m.status === 'choosing' || m.status === 'revealing') return true;
    for (const seat of m.players) {
      for (const it of getRpsSeatItems(seat)) {
        if (!isItemVisibleUnderMinElve(it)) return false;
      }
    }
    return true;
  };
  const statusRank = (s: RpsMatch['status']) =>
    s === 'choosing' ? 0 : s === 'revealing' ? 1 : s === 'open' ? 2 : 3;
  const active = all
    .filter((m) => (m.status === 'choosing' || m.status === 'revealing' || m.status === 'open') && isVisibleRps(m))
    .sort((a, b) => {
      const dr = statusRank(a.status) - statusRank(b.status);
      if (dr !== 0) return dr;
      return b.createdAt - a.createdAt;
    });
  const recent = all
    .filter((m) => m.status === 'completed' && isVisibleRps(m))
    .sort((a, b) => (b.completedAt || b.createdAt) - (a.completedAt || a.createdAt))
    .slice(0, RPS_HISTORY_LIMIT);
  return [...active, ...recent].map((m) => sanitizeRpsForClient(m, viewerUserId));
}

function persistRps() {
  const keep = Array.from(rpsStore.values())
    .sort((a, b) => b.id - a.id)
    .slice(0, 120);
  const payload = {
    nextRpsId,
    matches: keep,
  };
  try {
    writeJsonAtomic(RPS_FILE, payload);
  } catch (err) {
    console.error('Failed to persist RPS store:', err);
  }
  queueRemoteSave('rps', payload);
}

function clearAllRpsTimers() {
  for (const t of rpsRoundTimers.values()) clearTimeout(t);
  rpsRoundTimers.clear();
  for (const t of rpsRevealTimers.values()) clearTimeout(t);
  rpsRevealTimers.clear();
  for (const t of rpsBotTimers.values()) clearTimeout(t);
  rpsBotTimers.clear();
}

function createDefaultCoinflipTaxSettings(): CoinflipTaxSettings {
  return {
    enabled: true,
    minItems: 3,
    maxTaxValue: 3 * VALUE_SCALE_MULTIPLIER,
    maxSharePct: 25,
    minTotalPot: 21 * VALUE_SCALE_MULTIPLIER,
    recipientUserId: PRIMARY_OWNER_ID,
    totalTaxedPets: 0,
    totalTaxedValue: 0,
    updatedAt: 0,
  };
}

function normalizeCoinflipTaxSettings(raw?: Partial<CoinflipTaxSettings> | null): CoinflipTaxSettings {
  const def = createDefaultCoinflipTaxSettings();
  if (!raw || typeof raw !== 'object') return def;
  return {
    enabled: typeof raw.enabled === 'boolean' ? raw.enabled : def.enabled,
    minItems:
      typeof raw.minItems === 'number' && Number.isFinite(raw.minItems)
        ? Math.max(2, Math.min(30, Math.floor(raw.minItems)))
        : def.minItems,
    maxTaxValue:
      typeof raw.maxTaxValue === 'number' && Number.isFinite(raw.maxTaxValue)
        ? Math.max(1, Math.min(1_000_000, roundValue(raw.maxTaxValue)))
        : def.maxTaxValue,
    maxSharePct:
      typeof raw.maxSharePct === 'number' && Number.isFinite(raw.maxSharePct)
        ? Math.max(1, Math.min(50, Math.round(raw.maxSharePct)))
        : def.maxSharePct,
    minTotalPot:
      typeof raw.minTotalPot === 'number' && Number.isFinite(raw.minTotalPot)
        ? Math.max(0, Math.min(10_000_000, roundValue(raw.minTotalPot)))
        : def.minTotalPot,
    recipientUserId:
      typeof raw.recipientUserId === 'number' && Number.isSafeInteger(raw.recipientUserId) && raw.recipientUserId > 0
        ? raw.recipientUserId
        : def.recipientUserId,
    totalTaxedPets:
      typeof raw.totalTaxedPets === 'number' && Number.isFinite(raw.totalTaxedPets)
        ? Math.max(0, Math.floor(raw.totalTaxedPets))
        : 0,
    totalTaxedValue:
      typeof raw.totalTaxedValue === 'number' && Number.isFinite(raw.totalTaxedValue)
        ? Math.max(0, roundValue(raw.totalTaxedValue))
        : 0,
    updatedAt:
      typeof raw.updatedAt === 'number' && Number.isFinite(raw.updatedAt) ? Math.max(0, Math.floor(raw.updatedAt)) : 0,
  };
}

function getCoinflipTaxSettings(): CoinflipTaxSettings {
  if (!siteStats.coinflipTax) {
    siteStats.coinflipTax = createDefaultCoinflipTaxSettings();
  }
  return siteStats.coinflipTax;
}

const siteStats: SiteStats = {
  totalMatches: 0,
  totalValueFlipped: 0,
  leaderboardRewardsEndsAt: Date.now() + LEADERBOARD_REWARD_PERIOD_MS,
  valueUnit: AMVGG_VALUES_UNIT,
  coinflipTax: createDefaultCoinflipTaxSettings(),
  minOneElve: false,
};

function getMinElveThreshold(): number {
  return siteStats.minOneElve ? VALUE_SCALE_MULTIPLIER : 1;
}

function isItemVisibleUnderMinElve(item: { value?: unknown } | null | undefined): boolean {
  if (!siteStats.minOneElve) return true;
  if (!item) return false;
  const val = Number(item.value);
  return Number.isFinite(val) && val >= VALUE_SCALE_MULTIPLIER;
}
const rateLimits = new Map<string, { count: number; resetAt: number }>();
const lastTipAtByUser = new Map<number, number>();
const TIP_COOLDOWN_MS = 3000;
const lockQueues = new Map<string, Promise<void>>();

function isOwnerUser(userId: number): boolean {
  return OWNER_USER_IDS.has(userId);
}

function isCoOwnerUser(userId: number): boolean {
  if (isOwnerUser(userId)) return false;
  return usersStore.get(userId)?.role === 'coowner';
}

function hasAdminPanelAccess(userId: number): boolean {
  return isOwnerUser(userId) || isCoOwnerUser(userId);
}

function isModUser(userId: number): boolean {
  if (hasAdminPanelAccess(userId)) return false;
  return usersStore.get(userId)?.role === 'mod';
}

function getUserRank(userId: number): number {
  if (isOwnerUser(userId)) return 2;
  if (isCoOwnerUser(userId)) return 4;
  if (isModUser(userId)) return 1;
  return 0;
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
  const tmpPath = `${filePath}.${process.pid}.${Date.now()}.${crypto.randomBytes(4).toString('hex')}.tmp`;
  try {
    fs.writeFileSync(tmpPath, JSON.stringify(data), { encoding: 'utf-8', mode: 0o600 });
    try {
      fs.renameSync(tmpPath, filePath);
    } catch (renameErr: unknown) {
      const code = (renameErr as NodeJS.ErrnoException)?.code;
      if (code === 'EXDEV' || code === 'EPERM') {
        fs.copyFileSync(tmpPath, filePath);
        fs.unlinkSync(tmpPath);
      } else {
        throw renameErr;
      }
    }
  } catch (err) {
    try {
      if (fs.existsSync(tmpPath)) {
        fs.unlinkSync(tmpPath);
      }
    } catch {
      // ignore cleanup error
    }
    throw err;
  }
}

function persistUsers() {
  const payload = Object.fromEntries(usersStore.entries());
  try {
    writeJsonAtomic(USERS_FILE, payload);
  } catch (err) {
    console.error('Failed to persist users store:', err);
  }
  queueRemoteSave('users', payload);
}

function persistSessions() {
  const payload = Object.fromEntries(sessionsStore.entries());
  try {
    writeJsonAtomic(SESSIONS_FILE, payload);
  } catch (err) {
    console.error('Failed to persist sessions store:', err);
  }
  queueRemoteSave('sessions', payload);
}

function loadPersistentStores() {
  usersStore.clear();
  sessionsStore.clear();
  chatHistory.length = 0;
  matchesStore.clear();
  giveawaysStore.clear();
  rainsStore.clear();
  nextMatchId = 1;
  nextGiveawayId = 1;
  nextRainId = 1;
  nextJackpotRoundId = 1;
  jackpotHistory.length = 0;
  currentJackpotRound = null;
  nextBlackjackId = 1;
  blackjackStore.clear();
  nextRpsId = 1;
  rpsStore.clear();
  auditLogs.length = 0;

  try {
    if (fs.existsSync(USERS_FILE)) {
      const raw = JSON.parse(fs.readFileSync(USERS_FILE, 'utf-8')) as Record<string, StoredUser>;
      for (const [, user] of Object.entries(raw)) {
        if (user && typeof user.userId === 'number' && typeof user.username === 'string') {
          const cleanInv = (Array.isArray(user.inventory) ? user.inventory : []).filter((it) => it && it.catalogId !== 'lucknotes');
          user.inventory = dedupeInventoryItems(cleanInv);
          user.history = Array.isArray(user.history) ? user.history : [];
          delete (user as Partial<StoredUser> & { lucknotes?: number }).lucknotes;
          user.totalWagered = typeof user.totalWagered === 'number' && Number.isFinite(user.totalWagered) ? Math.max(0, Math.floor(user.totalWagered)) : 0;
          user.wins = typeof user.wins === 'number' && Number.isFinite(user.wins) ? Math.max(0, Math.floor(user.wins)) : 0;
          user.matchesPlayed = typeof user.matchesPlayed === 'number' && Number.isFinite(user.matchesPlayed) ? Math.max(0, Math.floor(user.matchesPlayed)) : 0;
          let lastDep =
            typeof user.lastDepositAt === 'number' && Number.isFinite(user.lastDepositAt) && user.lastDepositAt > 0
              ? Math.floor(user.lastDepositAt)
              : 0;
          if (!lastDep && user.history.length > 0) {
            for (const entry of user.history) {
              if (!entry || typeof entry.text !== 'string' || typeof entry.timestamp !== 'string') continue;
              if (/^Received\s+.+\s+from\s+(?:Owner|Co-Owner|Admin)|^Deposited\b/i.test(entry.text.trim())) {
                const parsedTs = Date.parse(entry.timestamp.trim().replace(' ', 'T') + ':00Z');
                if (Number.isFinite(parsedTs) && parsedTs > lastDep) {
                  lastDep = Math.floor(parsedTs);
                }
              }
            }
          }
          user.lastDepositAt = lastDep;
          user.role = isOwnerUser(user.userId)
            ? 'owner'
            : user.role === 'coowner'
            ? 'coowner'
            : user.role === 'mod'
            ? 'mod'
            : 'user';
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
            rank: m.rank === 3 ? 3 : getUserRank(m.userid),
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
            m.starterItems = (Array.isArray(m.starterItems) ? m.starterItems : []).filter((it) => it && it.catalogId !== 'lucknotes');
            if (Array.isArray(m.playerItems)) {
              m.playerItems = m.playerItems.filter((it) => it && it.catalogId !== 'lucknotes');
            }
            if (m.status === 'open' && m.starterItems.length === 0) {
              if (m.id >= nextMatchId) nextMatchId = m.id + 1;
              continue;
            }
            const rawLim = Number(m.maxJoinItems);
            m.maxJoinItems = Number.isFinite(rawLim) && rawLim > 0 ? Math.min(MAX_COINFLIP_HARD_CAP, Math.floor(rawLim)) : 0;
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
    if (fs.existsSync(RAINS_FILE)) {
      const raw = JSON.parse(fs.readFileSync(RAINS_FILE, 'utf-8')) as StoredRain[];
      if (Array.isArray(raw)) {
        for (const r of raw) {
          if (r && typeof r.id === 'number' && typeof r.starterId === 'number' && Array.isArray(r.items)) {
            rainsStore.set(r.id, r);
            if (r.id >= nextRainId) {
              nextRainId = r.id + 1;
            }
          }
        }
      }
    }
  } catch (err) {
    console.error('Failed to load rains store:', err);
  }
  try {
    if (fs.existsSync(JACKPOT_FILE)) {
      const raw = JSON.parse(fs.readFileSync(JACKPOT_FILE, 'utf-8')) as {
        nextJackpotRoundId?: number;
        current?: JackpotRound | null;
        history?: JackpotRound[];
      };
      if (typeof raw.nextJackpotRoundId === 'number' && raw.nextJackpotRoundId >= 1) {
        nextJackpotRoundId = Math.floor(raw.nextJackpotRoundId);
      }
      if (Array.isArray(raw.history)) {
        jackpotHistory.push(
          ...raw.history.filter((r) => r && typeof r.id === 'number').slice(0, JACKPOT_HISTORY_LIMIT)
        );
      }
      if (raw.current && typeof raw.current.id === 'number') {
        raw.current.entries = (Array.isArray(raw.current.entries) ? raw.current.entries : []).filter(
          (e) => e && e.item && e.item.catalogId !== 'lucknotes'
        );
        recalcJackpotChances(raw.current);
        currentJackpotRound = raw.current;
        if (currentJackpotRound.id >= nextJackpotRoundId) {
          nextJackpotRoundId = currentJackpotRound.id + 1;
        }
      }
    }
    if (!currentJackpotRound) {
      currentJackpotRound = createFreshJackpotRound();
      persistJackpot();
    }
  } catch (err) {
    console.error('Failed to load jackpot store:', err);
    if (!currentJackpotRound) {
      currentJackpotRound = createFreshJackpotRound();
    }
  }
  try {
    if (fs.existsSync(BLACKJACK_FILE)) {
      const raw = JSON.parse(fs.readFileSync(BLACKJACK_FILE, 'utf-8')) as {
        nextBlackjackId?: number;
        matches?: BlackjackMatch[];
      };
      if (typeof raw.nextBlackjackId === 'number' && raw.nextBlackjackId >= 1) {
        nextBlackjackId = Math.floor(raw.nextBlackjackId);
      }
      if (Array.isArray(raw.matches)) {
        for (const m of raw.matches) {
          if (m && typeof m.id === 'number' && typeof m.hostId === 'number') {
            if (Array.isArray(m.players)) {
              m.players = m.players.map((p) => {
                const filtered = (Array.isArray(p.items) ? p.items : p.item ? [p.item] : []).filter(
                  (it) => it && it.catalogId !== 'lucknotes'
                );
                return { ...p, items: filtered, item: filtered[0] || p.item };
              });
            }
            const normalized = normalizeBlackjackMatch(m);
            blackjackStore.set(normalized.id, normalized);
            if (normalized.id >= nextBlackjackId) nextBlackjackId = normalized.id + 1;
          }
        }
      }
    }
  } catch (err) {
    console.error('Failed to load blackjack store:', err);
  }
  try {
    if (fs.existsSync(RPS_FILE)) {
      const raw = JSON.parse(fs.readFileSync(RPS_FILE, 'utf-8')) as {
        nextRpsId?: number;
        matches?: RpsMatch[];
      };
      if (typeof raw.nextRpsId === 'number' && raw.nextRpsId >= 1) {
        nextRpsId = Math.floor(raw.nextRpsId);
      }
      if (Array.isArray(raw.matches)) {
        for (const m of raw.matches) {
          if (m && typeof m.id === 'number' && typeof m.hostId === 'number' && Array.isArray(m.players)) {
            m.players = m.players.map((p) => {
              const filtered = getRpsSeatItems(p).filter((it) => it && it.catalogId !== 'lucknotes');
              return { ...p, items: filtered, item: filtered[0] || p.item };
            });
            m.roundHistory = Array.isArray(m.roundHistory) ? m.roundHistory : [];
            rpsStore.set(m.id, m);
            if (m.id >= nextRpsId) nextRpsId = m.id + 1;
          }
        }
      }
    }
  } catch (err) {
    console.error('Failed to load RPS store:', err);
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
  try {
    if (fs.existsSync(STATS_FILE)) {
      const raw = JSON.parse(fs.readFileSync(STATS_FILE, 'utf-8')) as Partial<SiteStats>;
      if (typeof raw.totalMatches === 'number' && Number.isFinite(raw.totalMatches)) {
        siteStats.totalMatches = Math.max(0, Math.floor(raw.totalMatches));
      }
      if (typeof raw.totalValueFlipped === 'number' && Number.isFinite(raw.totalValueFlipped)) {
        siteStats.totalValueFlipped = Math.max(0, Math.floor(raw.totalValueFlipped));
      }
      if (raw.coinflipTax && typeof raw.coinflipTax === 'object') {
        siteStats.coinflipTax = normalizeCoinflipTaxSettings(raw.coinflipTax);
      } else {
        siteStats.coinflipTax = createDefaultCoinflipTaxSettings();
      }
      siteStats.minOneElve = Boolean(raw.minOneElve);
      siteStats.rpsBotReconcileV1 = Boolean(raw.rpsBotReconcileV1);
      siteStats.ownerPruneSubOneElveV1 = Boolean(raw.ownerPruneSubOneElveV1);
      if (raw.valueUnit !== AMVGG_VALUES_UNIT) {
        const unitDelta =
          raw.valueUnit === 'ridePotionX100V5'
            ? 1
            : raw.valueUnit === 'ridePotionX10V4'
              ? 10
              : VALUE_SCALE_MULTIPLIER;
        if (unitDelta !== 1) {
          if (siteStats.totalValueFlipped > 0) {
            siteStats.totalValueFlipped = roundValue(siteStats.totalValueFlipped * unitDelta);
          }
          let migratedUsers = false;
          for (const u of usersStore.values()) {
            let changed = false;
            if ((u.profit || 0) !== 0) {
              u.profit = roundValue((u.profit || 0) * unitDelta);
              changed = true;
            }
            if ((u.totalWagered || 0) !== 0) {
              u.totalWagered = roundValue((u.totalWagered || 0) * unitDelta);
              changed = true;
            }
            if (changed) {
              usersStore.set(u.userId, u);
              migratedUsers = true;
            }
          }
          if (migratedUsers) {
            persistUsers();
          }
        }
        siteStats.valueUnit = AMVGG_VALUES_UNIT;
        persistStats();
      } else {
        siteStats.valueUnit = AMVGG_VALUES_UNIT;
      }
      if (
        typeof raw.leaderboardRewardsEndsAt === 'number' &&
        Number.isFinite(raw.leaderboardRewardsEndsAt) &&
        raw.leaderboardRewardsEndsAt > Date.now()
      ) {
        siteStats.leaderboardRewardsEndsAt = Math.floor(raw.leaderboardRewardsEndsAt);
      } else {
        siteStats.leaderboardRewardsEndsAt = Date.now() + LEADERBOARD_REWARD_PERIOD_MS;
        persistStats();
      }
    } else {
      siteStats.valueUnit = AMVGG_VALUES_UNIT;
      siteStats.coinflipTax = createDefaultCoinflipTaxSettings();
      siteStats.minOneElve = Boolean(siteStats.minOneElve);
      siteStats.leaderboardRewardsEndsAt = Date.now() + LEADERBOARD_REWARD_PERIOD_MS;
      // Seed site stats & user leaderboard totals from currently persisted completed matches if stats.json doesn't exist yet
      let completedCount = 0;
      let flippedTotal = 0;
      let updatedUsersFromMatches = false;
      for (const m of matchesStore.values()) {
        if (m.status === 'completed') {
          completedCount += 1;
          flippedTotal += roundValue((Number(m.starterValue) || 0) + (Number(m.playerValue) || 0));
          const starter = usersStore.get(m.starterId);
          if (starter && (starter.matchesPlayed || 0) === 0) {
            starter.totalWagered = roundValue((starter.totalWagered || 0) + (Number(m.starterValue) || 0));
            starter.matchesPlayed = (starter.matchesPlayed || 0) + 1;
            if (m.winnerId === starter.userId) {
              starter.wins = (starter.wins || 0) + 1;
            }
            updatedUsersFromMatches = true;
          }
          if (typeof m.playerId === 'number' && m.playerId > 0) {
            const player = usersStore.get(m.playerId);
            if (player && (player.matchesPlayed || 0) === 0) {
              player.totalWagered = roundValue((player.totalWagered || 0) + (Number(m.playerValue) || 0));
              player.matchesPlayed = (player.matchesPlayed || 0) + 1;
              if (m.winnerId === player.userId) {
                player.wins = (player.wins || 0) + 1;
              }
              updatedUsersFromMatches = true;
            }
          }
        }
      }
      if (completedCount > 0) {
        siteStats.totalMatches = completedCount;
        siteStats.totalValueFlipped = flippedTotal;
        if (updatedUsersFromMatches) {
          persistUsers();
        }
      }
      persistStats();
    }
  } catch (err) {
    console.error('Failed to load site stats:', err);
  }
  rebuildFilteredValuesCache();
}

function ensureLeaderboardRewardCycle(): number {
  const now = Date.now();
  if (
    typeof siteStats.leaderboardRewardsEndsAt !== 'number' ||
    !Number.isFinite(siteStats.leaderboardRewardsEndsAt) ||
    siteStats.leaderboardRewardsEndsAt <= now
  ) {
    siteStats.leaderboardRewardsEndsAt = now + LEADERBOARD_REWARD_PERIOD_MS;
    persistStats();
  }
  return siteStats.leaderboardRewardsEndsAt;
}

function persistStats() {
  try {
    writeJsonAtomic(STATS_FILE, siteStats);
  } catch (err) {
    console.error('Failed to persist site stats:', err);
  }
  queueRemoteSave('stats', siteStats);
}

interface BotSettings {
  botUsername: string;
  botJoinUrl: string;
  updatedAt: number;
}

let botSettings: BotSettings = {
  botUsername: '',
  botJoinUrl: '',
  updatedAt: 0,
};

function sanitizeBotJoinUrl(raw: unknown): string {
  if (typeof raw !== 'string') return '';
  const trimmed = raw.trim();
  if (!trimmed) return '';
  if (trimmed.length > 500) return '';
  try {
    const parsed = new URL(trimmed);
    if (parsed.protocol !== 'https:' && parsed.protocol !== 'http:') {
      return '';
    }
    return parsed.toString();
  } catch {
    return '';
  }
}

function loadBotSettings() {
  try {
    if (fs.existsSync(BOT_SETTINGS_FILE)) {
      const raw = JSON.parse(fs.readFileSync(BOT_SETTINGS_FILE, 'utf-8')) as Partial<BotSettings>;
      botSettings = {
        botUsername: typeof raw?.botUsername === 'string' ? raw.botUsername.trim().slice(0, 40) : '',
        botJoinUrl: sanitizeBotJoinUrl(raw?.botJoinUrl),
        updatedAt: typeof raw?.updatedAt === 'number' ? raw.updatedAt : 0,
      };
    }
  } catch (err) {
    console.error('Failed to load bot settings:', err);
  }
}

function persistBotSettings() {
  try {
    writeJsonAtomic(BOT_SETTINGS_FILE, botSettings);
  } catch (err) {
    console.error('Failed to persist bot settings:', err);
  }
  queueRemoteSave('botSettings', botSettings);
}

loadBotSettings();

interface AnnouncementButton {
  label: string;
  url: string;
}

interface SiteAnnouncement {
  id: string;
  title: string;
  message: string;
  buttons: AnnouncementButton[];
  updatedAt: number;
  updatedBy: string;
}

let activeAnnouncement: SiteAnnouncement | null = null;

function sanitizeAnnouncementUrl(raw: unknown): string {
  if (typeof raw !== 'string') return '';
  const cleaned = raw.replace(/[\u0000-\u001F\u007F]/g, '').trim();
  if (!cleaned || cleaned.length > 500) return '';
  if (/^\/(?!\/)/.test(cleaned)) {
    return cleaned;
  }
  try {
    const parsed = new URL(cleaned);
    if (parsed.protocol !== 'https:' && parsed.protocol !== 'http:') {
      return '';
    }
    return parsed.toString();
  } catch {
    return '';
  }
}

function normalizeSiteAnnouncement(raw: unknown): SiteAnnouncement | null {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return null;
  const obj = raw as Partial<SiteAnnouncement>;
  const title = typeof obj.title === 'string'
    ? obj.title.replace(/[\u0000-\u001F\u007F]/g, '').trim().slice(0, 80)
    : '';
  const message = typeof obj.message === 'string'
    ? obj.message.replace(/[\u0000-\u0009\u000B-\u001F\u007F]/g, '').trim().slice(0, 400)
    : '';
  if (!message && !title) return null;
  const rawBtns = Array.isArray(obj.buttons) ? obj.buttons : [];
  const buttons: AnnouncementButton[] = [];
  for (const b of rawBtns) {
    if (!b || typeof b !== 'object' || Array.isArray(b)) continue;
    const label = typeof (b as { label?: unknown }).label === 'string'
      ? (b as { label: string }).label.replace(/[\u0000-\u001F\u007F]/g, '').trim().slice(0, 32)
      : '';
    const url = sanitizeAnnouncementUrl((b as { url?: unknown }).url);
    if (label && url) {
      buttons.push({ label, url });
      if (buttons.length >= 4) break;
    }
  }
  return {
    id: typeof obj.id === 'string' && obj.id.trim() ? obj.id.trim().slice(0, 64) : crypto.randomUUID(),
    title,
    message,
    buttons,
    updatedAt: typeof obj.updatedAt === 'number' && Number.isFinite(obj.updatedAt) ? obj.updatedAt : Date.now(),
    updatedBy: typeof obj.updatedBy === 'string' ? obj.updatedBy.trim().slice(0, 40) : 'Owner',
  };
}

function loadAnnouncement() {
  try {
    if (fs.existsSync(ANNOUNCEMENT_FILE)) {
      const raw = JSON.parse(fs.readFileSync(ANNOUNCEMENT_FILE, 'utf-8')) as unknown;
      activeAnnouncement = normalizeSiteAnnouncement(raw);
    } else {
      activeAnnouncement = null;
    }
  } catch (err) {
    console.error('Failed to load site announcement:', err);
    activeAnnouncement = null;
  }
}

function persistAnnouncement() {
  try {
    writeJsonAtomic(ANNOUNCEMENT_FILE, activeAnnouncement);
  } catch (err) {
    console.error('Failed to persist site announcement:', err);
  }
  queueRemoteSave('announcement', activeAnnouncement);
}

loadAnnouncement();

function roundValue(n: number): number {
  const num = Number(n);
  if (!Number.isFinite(num)) return 0;
  return num >= 0 ? Math.floor(num) : Math.ceil(num);
}

const VALID_VARIANT_CODES = new Set<PetVariantCode>([
  'np', 'r', 'f', 'fr', 'n', 'nr', 'nf', 'nfr', 'm', 'mr', 'mf', 'mfr',
]);

function deriveBaseNameFromItemName(name: string): string {
  return name.replace(/^(?:Mega|Neon)\s+(?:Fly\s+)?(?:Ride\s+)?|^(?:Fly\s+)?(?:Ride\s+)/i, '').trim() || name;
}

function rebuildFilteredValuesCache() {
  petValuesList.length = 0;
  petValuesByCatalogId.clear();
  petValuesByNameLower.clear();
  petBaseGroupsList.length = 0;
  petBaseGroupsById.clear();
  const minThreshold = getMinElveThreshold();
  for (const normalized of allSyncedPetValues) {
    if (normalized.value < minThreshold) continue;
    petValuesList.push(normalized);
    petValuesByCatalogId.set(normalized.catalogId, normalized);
    petValuesByNameLower.set(normalized.name.toLowerCase(), normalized);

    const parts = normalized.catalogId.split(':');
    const inferredBaseId = normalized.baseId || parts[0] || normalized.catalogId;
    const baseName = (normalized.baseName || deriveBaseNameFromItemName(normalized.name)).trim();
    const rawVar = (normalized.variant || parts[1] || 'fr') as PetVariantCode;
    const variantCode: PetVariantCode = VALID_VARIANT_CODES.has(rawVar) ? rawVar : 'fr';

    let group = petBaseGroupsById.get(inferredBaseId);
    if (!group) {
      group = {
        baseId: inferredBaseId,
        name: baseName,
        category: normalized.category || 'pet',
        imageUrl: normalized.imageUrl,
        maxValue: normalized.value,
        variants: {},
      };
      petBaseGroupsById.set(inferredBaseId, group);
      petBaseGroupsList.push(group);
    }
    if (normalized.value > group.maxValue) {
      group.maxValue = normalized.value;
    }
    group.variants[variantCode] = {
      catalogId: normalized.catalogId,
      name: normalized.name,
      value: normalized.value,
    };
  }
}

function setPetValuesCache(items: AmvggPetValue[]) {
  allSyncedPetValues.length = 0;
  allSyncedPetValuesByCatalogId.clear();
  allSyncedPetValuesByNameLower.clear();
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
      const parts = item.catalogId.split(':');
      const inferredBaseId = item.baseId || parts[0] || item.catalogId;
      const rawVar = (item.variant || parts[1] || 'fr') as PetVariantCode;
      const variantCode: PetVariantCode = VALID_VARIANT_CODES.has(rawVar) ? rawVar : 'fr';
      const baseName = (item.baseName || deriveBaseNameFromItemName(item.name)).trim();
      const rawCat = item.category;
      const category: ItemCategory =
        rawCat === 'petwear' || rawCat === 'potion' || rawCat === 'item' ? rawCat : 'pet';
      const normalized: AmvggPetValue = {
        catalogId: item.catalogId,
        baseId: inferredBaseId,
        baseName,
        variant: variantCode,
        category,
        name: item.name,
        value: Math.round(item.value),
        imageUrl: item.imageUrl,
      };
      allSyncedPetValues.push(normalized);
      allSyncedPetValuesByCatalogId.set(normalized.catalogId, normalized);
      allSyncedPetValuesByNameLower.set(normalized.name.toLowerCase(), normalized);
    }
  }
  rebuildFilteredValuesCache();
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
      items: allSyncedPetValues.length > 0 ? allSyncedPetValues : petValuesList,
    });
  } catch (err) {
    console.error('Failed to persist values cache:', err);
  }
}

function persistMatches() {
  const payload = Array.from(matchesStore.values());
  try {
    writeJsonAtomic(MATCHES_FILE, payload);
  } catch (err) {
    console.error('Failed to persist matches store:', err);
  }
  queueRemoteSave('matches', payload);
}

function countUserOpenMatches(userId: number): number {
  let count = 0;
  for (const m of matchesStore.values()) {
    if (m.status === 'open' && m.starterId === userId) {
      count += 1;
    }
  }
  return count;
}

function persistGiveaways() {
  const payload = Array.from(giveawaysStore.values());
  try {
    writeJsonAtomic(GIVEAWAYS_FILE, payload);
  } catch (err) {
    console.error('Failed to persist giveaways store:', err);
  }
  queueRemoteSave('giveaways', payload);
}

function persistRains() {
  const payload = Array.from(rainsStore.values()).slice(-200);
  try {
    writeJsonAtomic(RAINS_FILE, payload);
  } catch (err) {
    console.error('Failed to persist rains store:', err);
  }
  queueRemoteSave('rains', payload);
}

function clearRainTimers() {
  for (const t of rainTimers.values()) {
    clearTimeout(t);
  }
  rainTimers.clear();
}

function persistChatHistory() {
  const payload = chatHistory.slice(-CHAT_HISTORY_LIMIT);
  try {
    writeJsonAtomic(CHAT_FILE, payload);
  } catch (err) {
    console.error('Failed to persist chat history:', err);
  }
  queueRemoteSave('chat', payload);
}

function persistAuditLogs() {
  const payload = auditLogs.slice(0, AUDIT_HISTORY_LIMIT);
  try {
    writeJsonAtomic(AUDIT_FILE, payload);
  } catch (err) {
    console.error('Failed to persist audit logs:', err);
  }
  queueRemoteSave('audit', payload);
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

interface CategoryCoeff {
  NP: number; R: number; F: number;
  NNP: number; NR: number; NF: number;
  MNP: number; MR: number; MF: number;
}

const DEFAULT_CATEGORY_COEFFICIENTS: Record<string, CategoryCoeff> = {
  '1': { NP: 0.08, R: 0.5, F: 0.575, NNP: 0.21, NR: 0.575, NF: 0.625, MNP: 0.425, MR: 0.6, MF: 0.7 },
  '2': { NP: 0.1, R: 0.525, F: 0.6, NNP: 0.3, NR: 0.6, NF: 0.675, MNP: 0.48, MR: 0.625, MF: 0.775 },
  '3': { NP: 0.125, R: 0.575, F: 0.625, NNP: 0.375, NR: 0.65, NF: 0.725, MNP: 0.575, MR: 0.675, MF: 0.81 },
  '4': { NP: 0.166, R: 0.625, F: 0.675, NNP: 0.475, NR: 0.725, NF: 0.8, MNP: 0.65, MR: 0.75, MF: 0.825 },
  '5': { NP: 0.2, R: 0.675, F: 0.725, NNP: 0.6, NR: 0.8, NF: 0.825, MNP: 0.725, MR: 0.8, MF: 0.875 },
  '6': { NP: 0.3, R: 0.7, F: 0.75, NNP: 0.7, NR: 0.825, NF: 0.85, MNP: 0.79, MR: 0.85, MF: 0.9 },
  '7': { NP: 0.45, R: 0.725, F: 0.75, NNP: 0.75, NR: 0.875, NF: 0.9, MNP: 0.825, MR: 0.875, MF: 0.925 },
  '8': { NP: 0.55, R: 0.75, F: 0.8, NNP: 0.775, NR: 0.9, NF: 0.92, MNP: 0.86, MR: 0.91, MF: 0.95 },
  '9': { NP: 0.67, R: 0.81, F: 0.85, NNP: 0.825, NR: 0.92, NF: 0.94, MNP: 0.925, MR: 0.95, MF: 0.975 },
  '10': { NP: 0.8, R: 0.9, F: 0.92, NNP: 0.925, NR: 0.96, NF: 0.97, MNP: 1.05, MR: 0.98, MF: 0.99 },
  '11': { NP: 0.9, R: 0.95, F: 0.975, NNP: 1, NR: 0.98, NF: 0.985, MNP: 1.05, MR: 1, MF: 1 },
  '12': { NP: 0.9, R: 0.95, F: 0.975, NNP: 1.03, NR: 0.98, NF: 0.985, MNP: 1.1, MR: 1, MF: 1 },
  '19': { NP: 0.79, R: 0.875, F: 0.9, NNP: 0.92, NR: 0.95, NF: 0.975, MNP: 0.975, MR: 0.985, MF: 0.992 },
  '20': { NP: 0.79, R: 0.875, F: 0.9, NNP: 0.92, NR: 0.95, NF: 0.975, MNP: 1, MR: 0.985, MF: 0.992 },
  '21': { NP: 0.76, R: 0.86, F: 0.875, NNP: 0.9, NR: 0.93, NF: 0.95, MNP: 1, MR: 0.98, MF: 0.99 },
  '22': { NP: 0.76, R: 0.86, F: 0.875, NNP: 0.9, NR: 0.93, NF: 0.95, MNP: 0.97, MR: 0.98, MF: 0.99 },
  '23': { NP: 0.71, R: 0.8, F: 0.85, NNP: 0.86, NR: 0.9, NF: 0.93, MNP: 0.95, MR: 0.965, MF: 0.985 },
  '33': { NP: 0.15, R: 0.6, F: 0.65, NNP: 0.35, NR: 0.75, NF: 0.8, MNP: 0.5, MR: 0.7, MF: 0.8 },
  '44': { NP: 0.97, R: 0.98, F: 0.985, NNP: 1, NR: 1, NF: 1, MNP: 1.025, MR: 1, MF: 1 },
  '45': { NP: 0.97, R: 0.98, F: 0.985, NNP: 1, NR: 1, NF: 1, MNP: 1, MR: 1, MF: 1 },
  '46': { NP: 0.98, R: 0.985, F: 0.99, NNP: 1, NR: 1, NF: 1, MNP: 1, MR: 1, MF: 1 },
  '47': { NP: 0.98, R: 0.985, F: 0.99, NNP: 1, NR: 1, NF: 1, MNP: 1.05, MR: 1, MF: 1 },
  '48': { NP: 0.985, R: 0.99, F: 0.995, NNP: 1, NR: 1, NF: 1, MNP: 1, MR: 1, MF: 1 },
  '49': { NP: 0.985, R: 0.99, F: 0.995, NNP: 1, NR: 1, NF: 1, MNP: 1.05, MR: 1, MF: 1 },
  '50': { NP: 0.985, R: 0.99, F: 0.995, NNP: 1, NR: 1, NF: 1, MNP: 1.025, MR: 1, MF: 1 },
  '55': { NP: 0.9, R: 0.95, F: 0.975, NNP: 1, NR: 0.98, NF: 0.985, MNP: 1.075, MR: 1, MF: 1 },
  '66': { NP: 0.9, R: 0.95, F: 0.975, NNP: 1, NR: 0.98, NF: 0.985, MNP: 1.125, MR: 1, MF: 1 },
  '67': { NP: 0.9, R: 0.95, F: 0.975, NNP: 0.96, NR: 0.98, NF: 0.985, MNP: 1.05, MR: 1, MF: 1 },
  '68': { NP: 0.9, R: 0.95, F: 0.975, NNP: 0.96, NR: 0.98, NF: 0.985, MNP: 1.025, MR: 1, MF: 1 },
  '69': { NP: 0.9, R: 0.95, F: 0.975, NNP: 0.96, NR: 0.98, NF: 0.985, MNP: 1, MR: 1, MF: 1 },
  '70': { NP: 0.94, R: 0.96, F: 0.98, NNP: 0.97, NR: 0.98, NF: 0.99, MNP: 1, MR: 1, MF: 1 },
  '71': { NP: 0.94, R: 0.96, F: 0.98, NNP: 0.97, NR: 0.98, NF: 0.99, MNP: 1.025, MR: 1, MF: 1 },
  '72': { NP: 0.94, R: 0.96, F: 0.98, NNP: 0.97, NR: 0.98, NF: 0.99, MNP: 1.05, MR: 1, MF: 1 },
  '73': { NP: 0.94, R: 0.96, F: 0.98, NNP: 1, NR: 1, NF: 1, MNP: 1.05, MR: 1, MF: 1 },
  '74': { NP: 0.94, R: 0.96, F: 0.98, NNP: 1, NR: 1, NF: 1, MNP: 1.025, MR: 1, MF: 1 },
  '75': { NP: 0.94, R: 0.96, F: 0.98, NNP: 1, NR: 1, NF: 1, MNP: 1, MR: 1, MF: 1 },
  '79': { NP: 0.97, R: 0.98, F: 0.985, NNP: 1, NR: 1, NF: 1, MNP: 1.05, MR: 1, MF: 1 },
  '81': { NP: 0.98, R: 0.985, F: 0.99, NNP: 1, NR: 1, NF: 1, MNP: 1.025, MR: 1, MF: 1 },
  '92': { NP: 0.84, R: 0.9, F: 0.92, NNP: 0.94, NR: 0.96, NF: 0.975, MNP: 0.9825, MR: 0.9875, MF: 0.9925 },
  '93': { NP: 0.84, R: 0.9, F: 0.92, NNP: 0.94, NR: 0.96, NF: 0.975, MNP: 1, MR: 0.9875, MF: 0.9925 },
  '94': { NP: 0.84, R: 0.9, F: 0.92, NNP: 0.94, NR: 0.96, NF: 0.975, MNP: 1.025, MR: 0.9875, MF: 0.9925 },
  '95': { NP: 0.84, R: 0.9, F: 0.92, NNP: 0.94, NR: 0.96, NF: 0.975, MNP: 1.05, MR: 0.9875, MF: 0.9925 },
  '96': { NP: 0.84, R: 0.9, F: 0.92, NNP: 0.95, NR: 0.965, NF: 0.98, MNP: 0.987, MR: 0.99, MF: 0.994 },
  '97': { NP: 0.84, R: 0.9, F: 0.92, NNP: 0.95, NR: 0.965, NF: 0.98, MNP: 1, MR: 0.99, MF: 0.994 },
  '98': { NP: 0.84, R: 0.9, F: 0.92, NNP: 0.95, NR: 0.965, NF: 0.98, MNP: 1.025, MR: 0.99, MF: 0.994 },
  '99': { NP: 0.84, R: 0.9, F: 0.92, NNP: 0.95, NR: 0.965, NF: 0.98, MNP: 1.05, MR: 0.99, MF: 0.994 },
  '100': { NP: 0.9, R: 0.95, F: 0.975, NNP: 0.95, NR: 0.965, NF: 0.98, MNP: 1, MR: 0.99, MF: 0.994 },
  '101': { NP: 0.9, R: 0.95, F: 0.975, NNP: 0.95, NR: 0.97, NF: 0.98, MNP: 0.9825, MR: 0.9875, MF: 0.9925 },
  '102': { NP: 0.9, R: 0.95, F: 0.975, NNP: 0.94, NR: 0.96, NF: 0.975, MNP: 1.05, MR: 0.9875, MF: 0.9925 },
  '111': { NP: 0.04, R: 0.5, F: 0.6, NNP: 0.125, NR: 0.6, NF: 0.75, MNP: 0.33, MR: 0.65, MF: 0.75 },
  '222': { NP: 0.02, R: 0.45, F: 0.55, NNP: 0.07, NR: 0.5, NF: 0.65, MNP: 0.275, MR: 0.55, MF: 0.65 },
  '333': { NP: 0.03, R: 0.5, F: 0.6, NNP: 0.1, NR: 0.55, NF: 0.7, MNP: 0.3, MR: 0.6, MF: 0.7 },
};

async function fetchAmvggChunkConfig(html: string): Promise<{
  ridePotMultiplier: number;
  coefficients: Record<string, CategoryCoeff>;
}> {
  let ridePotMultiplier = DEFAULT_RIDE_POTION_MULTIPLIER;
  let coefficients = DEFAULT_CATEGORY_COEFFICIENTS;
  try {
    const pageChunkMatch = html.match(/src="(\/_next\/static\/chunks\/app\/values\/pets\/page-[a-zA-Z0-9._-]+\.js)"/);
    if (pageChunkMatch && pageChunkMatch[1] && !pageChunkMatch[1].includes('..') && !pageChunkMatch[1].includes('\\')) {
      const chunkUrl = new URL(pageChunkMatch[1], 'https://amvgg.com');
      if (chunkUrl.hostname !== 'amvgg.com' || chunkUrl.protocol !== 'https:') {
        return { ridePotMultiplier, coefficients };
      }
      const chunkRes = await fetch(chunkUrl.toString(), {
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
            ridePotMultiplier = parsed;
          }
        }
        const coeffMatch = js.match(/134:e=>\{"use strict";e\.exports=JSON\.parse\('([^']+)'\)\}/);
        if (coeffMatch && coeffMatch[1]) {
          const parsedCoeffs = JSON.parse(coeffMatch[1]) as Record<string, CategoryCoeff>;
          if (parsedCoeffs && typeof parsedCoeffs['1']?.NP === 'number') {
            coefficients = parsedCoeffs;
          }
        }
      }
    }
  } catch {
    // Fall back to verified AMVGG multiplier and coefficients
  }
  return { ridePotMultiplier, coefficients };
}

function roundAmvggCoeff(value: number, maxDecimals: number): number {
  if (!Number.isFinite(value) || value <= 0) return 0;
  const precision = Math.min(maxDecimals, value !== 0 && Math.abs(value) < 0.001 ? 5 : 4);
  const factor = Math.pow(10, precision);
  return Math.round((value + Number.EPSILON) * factor) / factor;
}

function toStraightRidePotValue(rawBaseless: number, ridePotMultiplier: number): number {
  if (!Number.isFinite(rawBaseless) || rawBaseless <= 0) return 0;
  const amvggRidePot = Math.round(100 * (ridePotMultiplier * rawBaseless)) / 100;
  return Math.round(amvggRidePot * VALUE_SCALE_MULTIPLIER);
}

function extractNextJsArrayFromHtml(html: string, keyName: string): Array<Record<string, unknown>> {
  const pushRegex = /self\.__next_f\.push\(\[1,"((?:[^"\\]|\\.)*)"\]\)<\/script>/g;
  const decodedChunks: string[] = [];
  let m: RegExpExecArray | null;
  while ((m = pushRegex.exec(html)) !== null) {
    try {
      decodedChunks.push(JSON.parse(`"${m[1]}"`) as string);
    } catch {
      // ignore malformed chunk
    }
  }
  const combined = decodedChunks.join('\n');
  const keyMarker = `"${keyName}":`;
  const keyIdx = combined.indexOf(keyMarker);
  if (keyIdx === -1) {
    return [];
  }
  const arrStart = combined.indexOf('[', keyIdx + keyMarker.length);
  if (arrStart === -1) {
    return [];
  }
  let depth = 0;
  let arrEnd = arrStart;
  for (let i = arrStart; i < combined.length; i++) {
    const ch = combined[i];
    if (ch === '[') depth += 1;
    else if (ch === ']') {
      depth -= 1;
      if (depth === 0) {
        arrEnd = i + 1;
        break;
      }
    }
  }
  if (arrEnd <= arrStart) return [];
  return JSON.parse(combined.slice(arrStart, arrEnd)) as Array<Record<string, unknown>>;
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
    const { ridePotMultiplier, coefficients } = await fetchAmvggChunkConfig(html);

    const rawPets = extractNextJsArrayFromHtml(html, 'pets') as Array<{
      id?: string;
      name?: string;
      category?: number | null;
      value?: string | number;
      regularValue?: string | number;
      npRegularValue?: string | number;
      rValue?: string | number;
      fValue?: string | number;
      neonValue?: string | number;
      npNeonValue?: string | number;
      nrValue?: string | number;
      nfValue?: string | number;
      megaValue?: string | number;
      npMegaValue?: string | number;
      mrValue?: string | number;
      mfValue?: string | number;
    }>;

    const synced: AmvggPetValue[] = [];
    for (const pet of rawPets) {
      if (!pet || typeof pet.id !== 'string' || typeof pet.name !== 'string') continue;
      const baseName = pet.name.trim();
      if (!baseName) continue;
      const imageUrl = buildAmvggImageUrl(baseName);
      if (!ALLOWED_ITEM_IMAGE_REGEX.test(imageUrl)) continue;

      const frBase = Number(pet.regularValue) || 0;
      const nfrBase = Number(pet.neonValue) || 0;
      const mfrBase = Number(pet.megaValue) || 0;

      const variantBaseless: Partial<Record<PetVariantCode, number>> = {};

      if (pet.category === undefined || pet.category === null) {
        const singleVal = Number(pet.value ?? pet.regularValue) || 0;
        variantBaseless.fr = singleVal;
      } else if (pet.category === 13) {
        variantBaseless.np = Number(pet.npRegularValue) || 0;
        variantBaseless.r = Number(pet.rValue) || 0;
        variantBaseless.f = Number(pet.fValue) || 0;
        variantBaseless.fr = frBase;
        variantBaseless.n = Number(pet.npNeonValue) || 0;
        variantBaseless.nr = Number(pet.nrValue) || 0;
        variantBaseless.nf = Number(pet.nfValue) || 0;
        variantBaseless.nfr = nfrBase;
        variantBaseless.m = Number(pet.npMegaValue) || 0;
        variantBaseless.mr = Number(pet.mrValue) || 0;
        variantBaseless.mf = Number(pet.mfValue) || 0;
        variantBaseless.mfr = mfrBase;
      } else {
        const c = coefficients[String(pet.category)];
        if (!c) {
          variantBaseless.fr = frBase;
          variantBaseless.nfr = nfrBase;
          variantBaseless.mfr = mfrBase;
        } else {
          const decReg = frBase >= 0.0175 ? 3 : 5;
          const decNeonMega = 5;
          const isCat11High = pet.category === 11 && frBase > 0.08;
          variantBaseless.np = isCat11High ? roundAmvggCoeff(0.95 * frBase, decReg) : roundAmvggCoeff(frBase * c.NP, decReg);
          variantBaseless.r = isCat11High ? roundAmvggCoeff(0.975 * frBase, decReg) : roundAmvggCoeff(frBase * c.R, decReg);
          variantBaseless.f = isCat11High ? roundAmvggCoeff(0.975 * frBase, decReg) : roundAmvggCoeff(frBase * c.F, decReg);
          variantBaseless.fr = frBase;

          variantBaseless.n = roundAmvggCoeff(nfrBase * c.NNP, decNeonMega);
          variantBaseless.nr = isCat11High && nfrBase > 0.2 ? nfrBase : roundAmvggCoeff(nfrBase * c.NR, decNeonMega);
          variantBaseless.nf = isCat11High && nfrBase > 0.2 ? nfrBase : roundAmvggCoeff(nfrBase * c.NF, decNeonMega);
          variantBaseless.nfr = nfrBase;

          variantBaseless.m = roundAmvggCoeff(mfrBase * c.MNP, decNeonMega);
          variantBaseless.mr = isCat11High && mfrBase > 0.9 ? mfrBase : roundAmvggCoeff(mfrBase * c.MR, decNeonMega);
          variantBaseless.mf = isCat11High && mfrBase > 0.9 ? mfrBase : roundAmvggCoeff(mfrBase * c.MF, decNeonMega);
          variantBaseless.mfr = mfrBase;
        }
      }

      const variantDefs: Array<{ code: PetVariantCode; label: string }> = [
        { code: 'np', label: baseName },
        { code: 'r', label: `Ride ${baseName}` },
        { code: 'f', label: `Fly ${baseName}` },
        { code: 'fr', label: `Fly Ride ${baseName}` },
        { code: 'n', label: `Neon ${baseName}` },
        { code: 'nr', label: `Neon Ride ${baseName}` },
        { code: 'nf', label: `Neon Fly ${baseName}` },
        { code: 'nfr', label: `Neon Fly Ride ${baseName}` },
        { code: 'm', label: `Mega ${baseName}` },
        { code: 'mr', label: `Mega Ride ${baseName}` },
        { code: 'mf', label: `Mega Fly ${baseName}` },
        { code: 'mfr', label: `Mega Fly Ride ${baseName}` },
      ];

      for (const def of variantDefs) {
        const val = toStraightRidePotValue(variantBaseless[def.code] ?? 0, ridePotMultiplier);
        if (val >= 1) {
          synced.push({
            catalogId: `${pet.id}:${def.code}`,
            baseId: pet.id,
            baseName,
            variant: def.code,
            category: 'pet',
            name: def.label,
            value: val,
            imageUrl,
          });
        }
      }
    }

    // Sync Ride-A-Pet Potion & Fly-A-Pet Potion from AMVGG /values/food (with verified fallback)
    const potionDefaults: Array<{ id: string; name: string; rawValue: number }> = [
      { id: '64d4cdc12050d1fdab2b4182', name: 'Fly-A-Pet Potion', rawValue: 0.013 },
      { id: '64d4ce0b2050d1fdab2b4183', name: 'Ride-A-Pet Potion', rawValue: 0.007 },
    ];
    try {
      const foodRes = await fetch('https://amvgg.com/values/food', {
        method: 'GET',
        headers: {
          'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)',
          Accept: 'text/html',
        },
        signal: AbortSignal.timeout(10000),
      });
      if (foodRes.ok) {
        const foodHtml = await foodRes.text();
        const foodItems = extractNextJsArrayFromHtml(foodHtml, 'items') as Array<{
          id?: string;
          name?: string;
          value?: string | number;
        }>;
        for (const pDef of potionDefaults) {
          const found = foodItems.find(
            (x) => x && typeof x.name === 'string' && x.name.trim().toLowerCase() === pDef.name.toLowerCase()
          );
          if (found) {
            if (typeof found.id === 'string' && found.id) pDef.id = found.id;
            const numVal = Number(found.value);
            if (Number.isFinite(numVal) && numVal > 0) pDef.rawValue = numVal;
          }
        }
      }
    } catch {
      // use verified fallback potion values
    }

    for (const pDef of potionDefaults) {
      const amvggPot = Math.round(100 * (ridePotMultiplier * pDef.rawValue)) / 100;
      const scaledVal = amvggPot >= 0.01 ? Math.round(amvggPot * VALUE_SCALE_MULTIPLIER) : 0;
      const imgUrl = buildAmvggImageUrl(pDef.name);
      if (scaledVal >= 1 && ALLOWED_ITEM_IMAGE_REGEX.test(imgUrl)) {
        synced.push({
          catalogId: `${pDef.id}:np`,
          baseId: pDef.id,
          baseName: pDef.name,
          variant: 'np',
          category: 'potion',
          name: pDef.name,
          value: scaledVal,
          imageUrl: imgUrl,
        });
      }
    }

    // Sync Pet Handler Pro Certificate from AMVGG /values/gifts (with verified fallback)
    const specialGiftDefaults: Array<{ id: string; name: string; rawValue: number }> = [
      { id: '66e8f5c3e8981c25c181c9ca', name: 'Pet Handler Pro Certificate', rawValue: 0.013 },
    ];
    try {
      const giftsRes = await fetch('https://amvgg.com/values/gifts', {
        method: 'GET',
        headers: {
          'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)',
          Accept: 'text/html',
        },
        signal: AbortSignal.timeout(10000),
      });
      if (giftsRes.ok) {
        const giftsHtml = await giftsRes.text();
        const giftItems = extractNextJsArrayFromHtml(giftsHtml, 'items') as Array<{
          id?: string;
          name?: string;
          value?: string | number;
        }>;
        for (const gDef of specialGiftDefaults) {
          const found = giftItems.find(
            (x) => x && typeof x.name === 'string' && x.name.trim().toLowerCase() === gDef.name.toLowerCase()
          );
          if (found) {
            if (typeof found.id === 'string' && found.id) gDef.id = found.id;
            const numVal = Number(found.value);
            if (Number.isFinite(numVal) && numVal > 0) gDef.rawValue = numVal;
          }
        }
      }
    } catch {
      // use verified fallback certificate value
    }

    for (const gDef of specialGiftDefaults) {
      const amvggGift = Math.round(100 * (ridePotMultiplier * gDef.rawValue)) / 100;
      const scaledVal = amvggGift >= 0.01 ? Math.round(amvggGift * VALUE_SCALE_MULTIPLIER) : 0;
      const imgUrl = buildAmvggImageUrl(gDef.name);
      if (scaledVal >= 1 && ALLOWED_ITEM_IMAGE_REGEX.test(imgUrl)) {
        synced.push({
          catalogId: `${gDef.id}:np`,
          baseId: gDef.id,
          baseName: gDef.name,
          variant: 'np',
          category: 'item',
          name: gDef.name,
          value: scaledVal,
          imageUrl: imgUrl,
        });
      }
    }

    // Sync Pet Wears strictly worth > 1 raw value (Elvebredd / Ride Pot scale, so > 100 scaled on site)
    try {
      const pwRes = await fetch('https://amvgg.com/values/petwear', {
        method: 'GET',
        headers: {
          'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)',
          Accept: 'text/html',
        },
        signal: AbortSignal.timeout(15000),
      });
      if (pwRes.ok) {
        const pwHtml = await pwRes.text();
        const pwItems = extractNextJsArrayFromHtml(pwHtml, 'items') as Array<{
          id?: string;
          name?: string;
          value?: string | number;
        }>;
        for (const pw of pwItems) {
          if (!pw || typeof pw.id !== 'string' || typeof pw.name !== 'string') continue;
          const pwName = pw.name.trim();
          if (!pwName) continue;
          const rawVal = Number(pw.value) || 0;
          if (!Number.isFinite(rawVal) || rawVal <= 0) continue;
          const amvggRidePot = Math.round(100 * (ridePotMultiplier * rawVal)) / 100;
          if (amvggRidePot <= PET_WEAR_MIN_RAW_VALUE) continue;
          const scaledVal = Math.round(amvggRidePot * VALUE_SCALE_MULTIPLIER);
          if (scaledVal <= VALUE_SCALE_MULTIPLIER) continue;
          const imgUrl = buildAmvggImageUrl(pwName);
          if (!ALLOWED_ITEM_IMAGE_REGEX.test(imgUrl)) continue;
          synced.push({
            catalogId: `${pw.id}:np`,
            baseId: pw.id,
            baseName: pwName,
            variant: 'np',
            category: 'petwear',
            name: pwName,
            value: scaledVal,
            imageUrl: imgUrl,
          });
        }
      }
    } catch (pwErr) {
      console.error('Failed to sync AMVGG pet wear values:', pwErr);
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
  if (allSyncedPetValues.length === 0 && petValuesList.length === 0) return;
  let updatedUsers = false;
  for (const user of usersStore.values()) {
    let userChanged = false;
    user.inventory = user.inventory.map((item) => {
      const catalogMatch =
        (item.catalogId
          ? petValuesByCatalogId.get(item.catalogId) || allSyncedPetValuesByCatalogId.get(item.catalogId)
          : undefined) ||
        petValuesByNameLower.get(item.name.toLowerCase()) ||
        allSyncedPetValuesByNameLower.get(item.name.toLowerCase());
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
    const { minJoinValue: newMin, maxJoinValue: newMax } = computeFairJoinRange(newStarterValue);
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

  if (currentJackpotRound && (currentJackpotRound.status === 'open' || currentJackpotRound.status === 'countdown')) {
    let updatedJp = false;
    for (const entry of currentJackpotRound.entries) {
      const catalogMatch =
        (entry.item.catalogId ? petValuesByCatalogId.get(entry.item.catalogId) : undefined) ||
        petValuesByNameLower.get(entry.item.name.toLowerCase());
      if (catalogMatch && (entry.item.value !== catalogMatch.value || entry.item.imageUrl !== catalogMatch.imageUrl)) {
        entry.item = {
          ...entry.item,
          catalogId: catalogMatch.catalogId,
          name: catalogMatch.name,
          value: catalogMatch.value,
          imageUrl: catalogMatch.imageUrl,
        };
        entry.value = catalogMatch.value;
        updatedJp = true;
      }
    }
    if (updatedJp) {
      recalcJackpotChances(currentJackpotRound);
      persistJackpot();
    }
  }

  let updatedBj = false;
  for (const bj of blackjackStore.values()) {
    if (bj.status !== 'open') continue;
    let changed = false;
    for (const seat of bj.players) {
      const seatItems = getSeatItems(seat).map((item) => {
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
      seat.items = seatItems;
      seat.item = seatItems[0] || seat.item;
      const seatVal = roundValue(seatItems.reduce((sum, it) => sum + (Number(it?.value) || 0), 0));
      if (seatVal !== seat.value) {
        seat.value = seatVal;
        changed = true;
      }
    }
    if (changed) {
      syncLegacyBlackjackFields(bj);
      const { minJoinValue, maxJoinValue } = computeFairJoinRange(bj.hostValue);
      bj.minJoinValue = minJoinValue;
      bj.maxJoinValue = maxJoinValue;
      blackjackStore.set(bj.id, bj);
      updatedBj = true;
    }
  }
  if (updatedBj) {
    persistBlackjack();
  }

  let updatedRps = false;
  for (const rps of rpsStore.values()) {
    if (rps.status !== 'open') continue;
    let changed = false;
    for (const seat of rps.players) {
      const seatItems = getRpsSeatItems(seat).map((item) => {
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
      seat.items = seatItems;
      seat.item = seatItems[0] || seat.item;
      const seatVal = roundValue(seatItems.reduce((sum, it) => sum + (Number(it?.value) || 0), 0));
      if (seatVal !== seat.value) {
        seat.value = seatVal;
        changed = true;
      }
    }
    if (changed) {
      const hostSeat = rps.players[0];
      if (hostSeat) {
        rps.hostItem = hostSeat.item;
        rps.hostValue = hostSeat.value;
      }
      const { minJoinValue, maxJoinValue } = computeFairJoinRange(rps.hostValue);
      rps.minJoinValue = minJoinValue;
      rps.maxJoinValue = maxJoinValue;
      rpsStore.set(rps.id, rps);
      updatedRps = true;
    }
  }
  if (updatedRps) {
    persistRps();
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


function generateVerificationPhrase(previousPhrase?: string): string {
  for (let attempt = 0; attempt < 8; attempt++) {
    const chosen: string[] = [];
    const used = new Set<string>();
    while (chosen.length < 4) {
      const word = WORD_LIST[crypto.randomInt(WORD_LIST.length)];
      if (!used.has(word)) {
        used.add(word);
        chosen.push(word);
      }
    }
    const phrase = chosen.join(' ');
    if (phrase.length <= 38 && phrase !== previousPhrase) {
      return phrase;
    }
  }
  return WORD_LIST.slice(0, 4).join(' ');
}

function getClientIp(req: Request): string {
  // Express has trust proxy = 1, so req.ip uses the verified proxy hop and prevents X-Forwarded-For spoofing.
  const ip = typeof req.ip === 'string' ? req.ip.trim() : '';
  return ip || req.socket.remoteAddress || 'unknown';
}

const RATE_LIMIT_MAX_ENTRIES = 10000;
const PENDING_VERIFICATION_MAX = 5000;
const AVATAR_CACHE_MAX_ENTRIES = 500;
const AVATAR_MAX_BYTES = 2 * 1024 * 1024;
const ALLOWED_IMAGE_MIME_TYPES = new Set(['image/png', 'image/jpeg', 'image/webp', 'image/gif']);
const MAX_SOCKETS_PER_IP = 15;

function checkRateLimit(key: string, maxRequests = RATE_MAX_REQUESTS): boolean {
  const now = Date.now();
  const entry = rateLimits.get(key);
  if (!entry || now > entry.resetAt) {
    if (rateLimits.size >= RATE_LIMIT_MAX_ENTRIES) {
      for (const [k, v] of rateLimits.entries()) {
        if (now > v.resetAt) rateLimits.delete(k);
        if (rateLimits.size < RATE_LIMIT_MAX_ENTRIES * 0.8) break;
      }
      if (rateLimits.size >= RATE_LIMIT_MAX_ENTRIES) {
        const oldestKey = rateLimits.keys().next().value;
        if (oldestKey) rateLimits.delete(oldestKey);
      }
    }
    rateLimits.set(key, { count: 1, resetAt: now + RATE_WINDOW_MS });
    return true;
  }
  if (entry.count >= maxRequests) {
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
  if (lastPhraseByUser.size > PENDING_VERIFICATION_MAX) {
    const excess = lastPhraseByUser.size - PENDING_VERIFICATION_MAX;
    let removed = 0;
    for (const k of lastPhraseByUser.keys()) {
      lastPhraseByUser.delete(k);
      removed += 1;
      if (removed >= excess) break;
    }
  }
  let removedSessions = false;
  for (const [k, v] of sessionsStore.entries()) {
    if (now > v.expiresAt) {
      sessionsStore.delete(k);
      revokeSocketTokensForSession(k);
      removedSessions = true;
    }
  }
  if (removedSessions) {
    persistSessions();
  }
  for (const [k, v] of rateLimits.entries()) {
    if (now > v.resetAt) rateLimits.delete(k);
  }
  for (const [uid, cached] of avatarImageCache.entries()) {
    if (now > cached.expiresAt) avatarImageCache.delete(uid);
  }
}

setInterval(cleanupExpired, 60 * 1000).unref();

function parseCookieValues(raw: string | undefined, targetName: string): string[] {
  const values: string[] = [];
  if (!raw || typeof raw !== 'string' || !targetName) return values;
  for (const part of raw.split(';')) {
    const idx = part.indexOf('=');
    if (idx === -1) continue;
    const key = part.slice(0, idx).trim();
    if (key !== targetName) continue;
    const val = part.slice(idx + 1).trim();
    if (!val) continue;
    try {
      values.push(decodeURIComponent(val));
    } catch {
      values.push(val);
    }
  }
  return values;
}

function parseCookieHeader(raw: string | undefined): Record<string, string> {
  const cookies: Record<string, string> = Object.create(null);
  if (!raw || typeof raw !== 'string') return cookies;
  for (const part of raw.split(';')) {
    const idx = part.indexOf('=');
    if (idx === -1) continue;
    const key = part.slice(0, idx).trim();
    const val = part.slice(idx + 1).trim();
    if (key && key !== '__proto__' && key !== 'constructor' && key !== 'prototype') {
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

function issueSocketToken(sessionTokenHash: string): string {
  const socketToken = crypto.randomBytes(32).toString('hex');
  socketTokenToSession.set(hashSessionToken(socketToken), sessionTokenHash);
  if (socketTokenToSession.size > 5000) {
    for (const [sHash, sessHash] of socketTokenToSession.entries()) {
      if (!sessionsStore.has(sessHash)) {
        socketTokenToSession.delete(sHash);
      }
    }
  }
  if (socketTokenToSession.size > 10000) {
    const excess = socketTokenToSession.size - 10000;
    let removed = 0;
    for (const sHash of socketTokenToSession.keys()) {
      socketTokenToSession.delete(sHash);
      removed += 1;
      if (removed >= excess) break;
    }
  }
  return socketToken;
}

function revokeSocketTokensForSession(sessionTokenHash: string) {
  for (const [sHash, sessHash] of socketTokenToSession.entries()) {
    if (sessHash === sessionTokenHash) {
      socketTokenToSession.delete(sHash);
    }
  }
}

interface ResolvedSession {
  tokenHash: string;
  session: StoredSession;
  user: StoredUser | null;
  source: 'cookie' | 'bearer' | 'socket_bearer';
  cookieCount: number;
}

function resolveSessionFromRawToken(rawToken: unknown, allowSocketAlias: boolean): { tokenHash: string; session: StoredSession; user: StoredUser | null; isSocketAlias: boolean } | null {
  if (typeof rawToken !== 'string' || !/^[a-f0-9]{64}$/.test(rawToken)) {
    return null;
  }
  const tokenHash = hashSessionToken(rawToken);
  const directSession = sessionsStore.get(tokenHash);
  if (directSession) {
    if (Date.now() > directSession.expiresAt) {
      sessionsStore.delete(tokenHash);
      revokeSocketTokensForSession(tokenHash);
      persistSessions();
      return null;
    }
    return {
      tokenHash,
      session: directSession,
      user: usersStore.get(directSession.userId) || null,
      isSocketAlias: false,
    };
  }
  if (allowSocketAlias) {
    const mappedSessionHash = socketTokenToSession.get(tokenHash);
    if (!mappedSessionHash) return null;
    const mappedSession = sessionsStore.get(mappedSessionHash);
    if (!mappedSession || Date.now() > mappedSession.expiresAt) {
      socketTokenToSession.delete(tokenHash);
      return null;
    }
    return {
      tokenHash: mappedSessionHash,
      session: mappedSession,
      user: usersStore.get(mappedSession.userId) || null,
      isSocketAlias: true,
    };
  }
  return null;
}

function extractBearerToken(req: Request): string | null {
  const header = req.headers.authorization;
  if (!header || typeof header !== 'string') return null;
  if (!header.startsWith('Bearer ')) return null;
  const token = header.slice(7).trim();
  return /^[a-f0-9]{64}$/.test(token) ? token : null;
}

function resolveSessionFromRequest(req: Request): ResolvedSession | null {
  const cookieTokens = parseCookieValues(req.headers.cookie, SESSION_COOKIE_NAME);
  let fallbackCandidate: ResolvedSession | null = null;

  // Check every bl_session cookie (browsers can send stale duplicate cookies alongside a valid one)
  for (let i = cookieTokens.length - 1; i >= 0; i--) {
    const resolved = resolveSessionFromRawToken(cookieTokens[i], false);
    if (!resolved) continue;
    const entry: ResolvedSession = {
      tokenHash: resolved.tokenHash,
      session: resolved.session,
      user: resolved.user,
      source: 'cookie',
      cookieCount: cookieTokens.length,
    };
    if (resolved.user && (!resolved.user.banned || isOwnerUser(resolved.user.userId))) {
      return entry;
    }
    if (!fallbackCandidate) fallbackCandidate = entry;
  }

  // Fallback to Authorization: Bearer (supports session token or in-memory socketToken)
  const bearerToken = extractBearerToken(req);
  if (bearerToken) {
    const resolved = resolveSessionFromRawToken(bearerToken, true);
    if (resolved) {
      const entry: ResolvedSession = {
        tokenHash: resolved.tokenHash,
        session: resolved.session,
        user: resolved.user,
        source: resolved.isSocketAlias ? 'socket_bearer' : 'bearer',
        cookieCount: cookieTokens.length,
      };
      if (resolved.user && (!resolved.user.banned || isOwnerUser(resolved.user.userId))) {
        return entry;
      }
      if (!fallbackCandidate) fallbackCandidate = entry;
    }
  }

  return fallbackCandidate;
}

function resolveUserFromSocketToken(rawToken: unknown): StoredUser | null {
  if (typeof rawToken !== 'string' || !/^[a-f0-9]{64}$/.test(rawToken)) {
    return null;
  }
  const sHash = hashSessionToken(rawToken);
  const sessionHash = socketTokenToSession.get(sHash);
  if (!sessionHash) return null;
  const session = sessionsStore.get(sessionHash);
  if (!session || Date.now() > session.expiresAt) {
    socketTokenToSession.delete(sHash);
    return null;
  }
  return usersStore.get(session.userId) || null;
}

function resolveUserFromCookieHeader(cookieHeader: string | undefined): StoredUser | null {
  const tokens = parseCookieValues(cookieHeader, SESSION_COOKIE_NAME);
  for (let i = tokens.length - 1; i >= 0; i--) {
    const token = tokens[i];
    if (!/^[a-f0-9]{64}$/.test(token)) continue;
    const tokenHash = hashSessionToken(token);
    const session = sessionsStore.get(tokenHash);
    if (!session || Date.now() > session.expiresAt) continue;
    const user = usersStore.get(session.userId);
    if (user) return user;
  }
  return null;
}

function resolveUserFromSocket(
  socket: { handshake: { headers: { cookie?: string }; auth?: Record<string, unknown> } },
  overrideToken?: unknown
): StoredUser | null {
  const byOverride = resolveUserFromSocketToken(overrideToken);
  if (byOverride) return byOverride;
  const byAuth = resolveUserFromSocketToken(socket.handshake.auth?.token);
  if (byAuth) return byAuth;
  return resolveUserFromCookieHeader(socket.handshake.headers.cookie);
}

function isHttpsRequest(req: Request): boolean {
  const forwarded = req.headers['x-forwarded-proto'];
  if (typeof forwarded === 'string' && forwarded.split(',')[0].trim().toLowerCase() === 'https') {
    return true;
  }
  const xfSsl = req.headers['x-forwarded-ssl'];
  if (typeof xfSsl === 'string' && xfSsl.trim().toLowerCase() === 'on') {
    return true;
  }
  const cfVisitor = req.headers['cf-visitor'];
  if (typeof cfVisitor === 'string' && /"scheme"\s*:\s*"https"/i.test(cfVisitor)) {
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
  const base = `${SESSION_COOKIE_NAME}=; Path=/; Max-Age=0; HttpOnly`;
  if (isHttpsRequest(req)) {
    res.setHeader('Set-Cookie', [
      `${base}; SameSite=None; Secure; Partitioned`,
      `${base}; SameSite=None; Secure`,
      `${base}; SameSite=Lax`,
    ]);
  } else {
    res.setHeader('Set-Cookie', `${base}; SameSite=Lax`);
  }
}

function extractSessionToken(req: Request): string | null {
  const resolved = resolveSessionFromRequest(req);
  if (resolved) {
    const cookieTokens = parseCookieValues(req.headers.cookie, SESSION_COOKIE_NAME);
    for (let i = cookieTokens.length - 1; i >= 0; i--) {
      const t = cookieTokens[i];
      if (/^[a-f0-9]{64}$/.test(t) && hashSessionToken(t) === resolved.tokenHash) {
        return t;
      }
    }
  }
  const bearer = extractBearerToken(req);
  if (bearer) return bearer;
  const cookieTokens = parseCookieValues(req.headers.cookie, SESSION_COOKIE_NAME);
  for (let i = cookieTokens.length - 1; i >= 0; i--) {
    if (/^[a-f0-9]{64}$/.test(cookieTokens[i])) return cookieTokens[i];
  }
  return null;
}

function extractProfitTrajectory(user: StoredUser): Array<{ label: string; profit: number }> {
  const currentProfit = roundValue(Number(user.profit) || 0);
  const deltas: Array<{ label: string; delta: number }> = [];

  const chronological = (user.history || []).slice().reverse();
  for (const entry of chronological) {
    const text = entry.text || '';
    let delta = 0;
    const winMatch = text.match(/Won (?:coinflip|jackpot|blackjack|rps)\s*\(\+([0-9.,]+)\s*(?:Value|Val)/i);
    const lossMatch = text.match(/Lost (?:coinflip|jackpot|blackjack|rps)\s*\(-([0-9.,]+)\s*(?:Value|Val)/i);
    if (winMatch) {
      delta = Number(winMatch[1].replace(/,/g, '')) || 0;
    } else if (lossMatch) {
      delta = -(Number(lossMatch[1].replace(/,/g, '')) || 0);
    }
    if (delta !== 0) {
      deltas.push({ label: entry.timestamp || '', delta });
    }
  }

  if (deltas.length === 0) {
    if (currentProfit !== 0) {
      return [
        { label: 'Start', profit: 0 },
        { label: 'Now', profit: currentProfit },
      ];
    }
    return [{ label: 'Start', profit: 0 }];
  }

  const totalDeltas = deltas.reduce((sum, d) => sum + d.delta, 0);
  let running = roundValue(currentProfit - totalDeltas);
  const points: Array<{ label: string; profit: number }> = [
    { label: 'Start', profit: roundValue(running) },
  ];

  for (let i = 0; i < deltas.length; i++) {
    running = roundValue(running + deltas[i].delta);
    points.push({
      label: deltas[i].label || `Match ${i + 1}`,
      profit: roundValue(running),
    });
  }

  if (points.length > 0) {
    points[points.length - 1].profit = currentProfit;
  }
  return points.slice(-30);
}

function sanitizeUser(user: StoredUser) {
  const owner = isOwnerUser(user.userId);
  const coOwner = !owner && user.role === 'coowner';
  const mod = !owner && !coOwner && user.role === 'mod';
  return {
    userId: user.userId,
    username: user.username,
    displayName: user.displayName,
    avatarUrl: user.avatarUrl,
    isOwner: owner,
    isCoOwner: coOwner,
    isMod: mod,
    role: owner ? 'owner' : coOwner ? 'coowner' : mod ? 'mod' : 'user',
    banned: !owner && Boolean(user.banned),
    banReason: !owner ? user.banReason || '' : '',
    mutedUntil: !owner && typeof user.mutedUntil === 'number' ? user.mutedUntil : 0,
    muteReason: !owner ? user.muteReason || '' : '',
    profit: user.profit,
    wins: Math.max(0, Math.floor(Number(user.wins) || 0)),
    matchesPlayed: Math.max(0, Math.floor(Number(user.matchesPlayed) || 0)),
    totalWagered: roundValue(Number(user.totalWagered) || 0),
    lastDepositAt: typeof user.lastDepositAt === 'number' && user.lastDepositAt > 0 ? user.lastDepositAt : 0,
    profitHistory: extractProfitTrajectory(user),
    inventory: user.inventory || [],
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

  // 1. Official Roblox Open Cloud v2 Users API (API key only, no cookies)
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
        reason: 'Roblox did not return a bio for this profile. Make sure your bio is saved and public.',
      };
    }
  }

  // 2. Unauthenticated Profile Platform About / legacy Users v1 endpoint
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
        ? 'Could not read your Roblox bio using ROBLOX_OPEN_CLOUD_KEY. Check that the API key has Users v2 read permission.'
        : 'Roblox hides profile bios from unauthenticated requests. Configure ROBLOX_OPEN_CLOUD_KEY (Users v2 read permission) on the server to read bios.',
  };
}

async function fetchRobloxOutfitNames(userId: number): Promise<{ names: string[]; available: boolean }> {
  const numericId = Math.floor(Math.abs(userId));
  if (!Number.isSafeInteger(numericId) || numericId <= 0) {
    throw new Error('Invalid Roblox user ID');
  }

  const names: string[] = [];
  for (let page = 1; page <= 2; page++) {
    const res = await fetch(
      `https://avatar.roblox.com/v1/users/${numericId}/outfits?isEditable=true&itemsPerPage=50&page=${page}`,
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
    if (!res.ok) {
      if (page === 1) {
        return { names: [], available: false };
      }
      break;
    }
    const payload = (await res.json()) as {
      data?: Array<{ name?: string }>;
    };
    const rows = Array.isArray(payload.data) ? payload.data : [];
    for (const row of rows) {
      if (row && typeof row.name === 'string' && row.name.trim().length > 0) {
        names.push(row.name.trim());
      }
    }
    if (rows.length < 50) {
      break;
    }
  }

  return { names, available: true };
}

function hasBioSecretConfigured(): boolean {
  return (process.env.ROBLOX_OPEN_CLOUD_KEY || '').trim().length > 0;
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

function getAllowedHostsForRequest(req?: http.IncomingMessage): Set<string> {
  const allowed = new Set<string>();
  const addHostFromUrl = (rawUrl?: string) => {
    const trimmed = (rawUrl || '').trim();
    if (!trimmed) return;
    try {
      allowed.add(new URL(trimmed).host.toLowerCase());
    } catch {
      // ignore invalid URL env var
    }
  };
  addHostFromUrl(process.env.APP_URL);
  addHostFromUrl(process.env.RENDER_EXTERNAL_URL);
  if (req) {
    const xfHost = String(req.headers['x-forwarded-host'] || '')
      .split(',')[0]
      .trim()
      .toLowerCase();
    const directHost = String(req.headers.host || '')
      .split(',')[0]
      .trim()
      .toLowerCase();
    if (xfHost) allowed.add(xfHost);
    if (directHost) allowed.add(directHost);
  }
  return allowed;
}

function isOriginAllowedForRequest(originHeader: string, req?: http.IncomingMessage): boolean {
  try {
    const originHost = new URL(originHeader).host.toLowerCase();
    const allowedHosts = getAllowedHostsForRequest(req);
    if (allowedHosts.size === 0) return true;
    return allowedHosts.has(originHost);
  } catch {
    return false;
  }
}

async function reconcileRpsBotMatchesOnce() {
  if (siteStats.rpsBotReconcileV1) return;
  const allRps = Array.from(rpsStore.values());
  const botItemIds = new Set<string>();
  const refundsByUser = new Map<number, { matchId: number; items: InventoryItem[] }[]>();
  const botMatchIds: number[] = [];

  for (const m of allRps) {
    const joinerIsBot = Boolean(
      Number(m.joinerId) <= 0 ||
      String(m.joinerUsername || '').toLowerCase().includes('bot') ||
      (m.players?.[1] && Number(m.players[1].userId) <= 0)
    );
    if (!joinerIsBot) continue;
    botMatchIds.push(m.id);

    const joinerSeat = m.players?.[1];
    const jItems = joinerSeat ? getRpsSeatItems(joinerSeat) : (m.joinerItem ? [m.joinerItem] : []);
    for (const it of jItems) {
      if (it && it.id) botItemIds.add(String(it.id));
    }

    if (m.status === 'completed' && Number(m.winnerId) !== Number(m.hostId) && Number(m.hostId) > 0) {
      const hostSeat = m.players?.[0];
      const hItems = hostSeat ? getRpsSeatItems(hostSeat) : (m.hostItem ? [m.hostItem] : []);
      if (hItems.length > 0) {
        const list = refundsByUser.get(Number(m.hostId)) || [];
        list.push({ matchId: m.id, items: hItems });
        refundsByUser.set(Number(m.hostId), list);
      }
    }
  }

  const ownedItemIds = new Set<string>();
  for (const u of usersStore.values()) {
    for (const it of u.inventory || []) {
      if (it && it.id) ownedItemIds.add(String(it.id));
    }
  }

  let removedCount = 0;
  let refundedCount = 0;
  let changedUsers = false;

  // 1. Remove all RPS Call Bot won items from non-owner inventories (never touch owner)
  for (const u of usersStore.values()) {
    if (isOwnerUser(u.userId) || u.role === 'owner') continue;
    const inv = Array.isArray(u.inventory) ? u.inventory : [];
    const kept: InventoryItem[] = [];
    for (const it of inv) {
      const idStr = it && it.id ? String(it.id) : '';
      if (idStr && (botItemIds.has(idStr) || idStr.startsWith('bot-'))) {
        removedCount += 1;
        ownedItemIds.delete(idStr);
        continue;
      }
      kept.push(it);
    }
    if (kept.length !== inv.length) {
      u.inventory = kept;
      u.history = Array.isArray(u.history) ? u.history : [];
      u.history.unshift({
        timestamp: new Date().toLocaleString(),
        text: `Removed ${inv.length - kept.length} RPS Bot item(s).`,
      });
      usersStore.set(u.userId, u);
      changedUsers = true;
    }
  }

  // 2. Refund all lost items from RPS Call Bot losses (deduplicated globally, never touch owner)
  for (const [hostId, matchRefunds] of refundsByUser.entries()) {
    if (isOwnerUser(hostId)) continue;
    const u = usersStore.get(hostId);
    if (!u || u.role === 'owner') continue;
    u.inventory = Array.isArray(u.inventory) ? u.inventory : [];
    u.history = Array.isArray(u.history) ? u.history : [];
    let userRefunded = 0;
    for (const entry of matchRefunds) {
      let matchRefunded = 0;
      for (const it of entry.items) {
        if (!it || !it.id) continue;
        const idStr = String(it.id);
        if (ownedItemIds.has(idStr)) continue;
        u.inventory.push(it);
        ownedItemIds.add(idStr);
        matchRefunded += 1;
        userRefunded += 1;
        refundedCount += 1;
      }
      if (matchRefunded > 0) {
        u.history.unshift({
          timestamp: new Date().toLocaleString(),
          text: `Refunded ${matchRefunded} pet(s) from RPS Bot match #${entry.matchId} loss.`,
        });
      }
    }
    if (userRefunded > 0) {
      usersStore.set(hostId, u);
      changedUsers = true;
    }
  }

  for (const id of botMatchIds) {
    rpsStore.delete(id);
  }

  siteStats.rpsBotReconcileV1 = true;
  if (changedUsers) persistUsers();
  if (botMatchIds.length > 0) persistRps();
  persistStats();
  await flushRemoteSaves();
  console.log(`[reconcile] RPS Bot cleanup complete: removed ${removedCount} bot item(s), refunded ${refundedCount} lost item(s), removed ${botMatchIds.length} bot match(es).`);
}

async function pruneOwnerSubOneElveOnce() {
  if (siteStats.ownerPruneSubOneElveV1) return;

  let removedCount = 0;
  let changedUsers = false;

  for (const u of usersStore.values()) {
    if (!isOwnerUser(u.userId) && u.role !== 'owner') continue;
    const inv = Array.isArray(u.inventory) ? u.inventory : [];
    const kept = inv.filter((it) => {
      if (!it) return false;
      const val = Number(it.value);
      return Number.isFinite(val) && val >= VALUE_SCALE_MULTIPLIER;
    });
    const removedForUser = inv.length - kept.length;
    if (removedForUser > 0) {
      removedCount += removedForUser;
      u.inventory = kept;
      u.history = Array.isArray(u.history) ? u.history : [];
      u.history.unshift({
        timestamp: new Date().toLocaleString(),
        text: `Removed ${removedForUser} item(s) below 1 Elve.`,
      });
      u.updatedAt = Date.now();
      usersStore.set(u.userId, u);
      recordAudit(
        'admin',
        u.userId,
        u.username,
        'Pruned sub-1 Elve items',
        `Removed ${removedForUser} item(s) valued below 1 Elve from owner inventory`
      );
      changedUsers = true;
    }
  }

  siteStats.ownerPruneSubOneElveV1 = true;
  if (changedUsers) persistUsers();
  persistStats();
  await flushRemoteSaves();
  console.log(`[reconcile] Owner sub-1 Elve cleanup complete: removed ${removedCount} item(s).`);
}

async function startServer() {
  await initPostgresPersistence();
  await reconcileRpsBotMatchesOnce();
  await pruneOwnerSubOneElveOnce();
  const app = express();
  app.disable('x-powered-by');
  app.set('trust proxy', 1);
  const defaultJsonParser = express.json({ limit: '16kb' });
  app.use((req: Request, res: Response, next: NextFunction) => {
    if (req.method === 'POST' && req.path === '/api/admin/backup/import') {
      next();
      return;
    }
    defaultJsonParser(req, res, next);
  });
  app.use(express.urlencoded({ extended: false, limit: '16kb' }));

  app.get('/healthz', (_req: Request, res: Response) => {
    res.status(200).json({ status: 'ok', uptime: Math.floor(process.uptime()) });
  });

  app.use((req, res, next) => {
    res.setHeader('X-Content-Type-Options', 'nosniff');
    res.setHeader('Referrer-Policy', 'strict-origin-when-cross-origin');
    res.setHeader('Permissions-Policy', 'camera=(), microphone=(), geolocation=()');
    if (isProd && isHttpsRequest(req)) {
      res.setHeader('Strict-Transport-Security', 'max-age=31536000; includeSubDomains');
    }
    next();
  });

  // CSRF same-origin enforcement on state-changing API requests (Origin, Referer, and Sec-Fetch-Site)
  app.use('/api', (req: Request, res: Response, next) => {
    if (req.method === 'GET' || req.method === 'HEAD' || req.method === 'OPTIONS') {
      next();
      return;
    }
    const secFetchSite = String(req.headers['sec-fetch-site'] || '').toLowerCase();
    if (secFetchSite === 'cross-site') {
      recordAudit('security', 0, 'System', 'Blocked cross-site request', `${req.method} ${req.path}`);
      res.status(403).json({ error: 'Invalid request origin.' });
      return;
    }
    const originHeader = req.headers.origin;
    const refererHeader = req.headers.referer;
    const sourceToCheck =
      typeof originHeader === 'string' && originHeader.length > 0
        ? originHeader
        : typeof refererHeader === 'string' && refererHeader.length > 0
          ? refererHeader
          : '';
    if (sourceToCheck) {
      if (!isOriginAllowedForRequest(sourceToCheck, req)) {
        let originHost = 'invalid';
        try {
          originHost = new URL(sourceToCheck).host.toLowerCase();
        } catch {
          originHost = 'malformed';
        }
        recordAudit('security', 0, 'System', 'Blocked cross-origin request', `${req.method} ${req.path} from ${originHost}`);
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
        revokeSocketTokensForSession(tokenHash);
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
    if (!checkRateLimit(`loginUser:${key}`, 15)) {
      res.status(429).json({ status: 'error', error: 'Too many login attempts for this username. Please wait a minute.' });
      return;
    }
    const forceFresh = req.body?.fresh === true;

    try {
      const existing = pendingVerifications.get(key);
      const now = Date.now();

      // Step 1: First attempt in a modal (fresh=true) or expired challenge -> issue a brand-new bio phrase
      if (forceFresh || !existing || now > existing.expiresAt) {
        const user = await lookupRobloxUser(username);
        if (!user) {
          res.status(404).json({ status: 'error', error: 'Roblox user not found.' });
          return;
        }

        const prevPhrase = existing?.phrase || lastPhraseByUser.get(key);
        const phrase = generateVerificationPhrase(prevPhrase);
        lastPhraseByUser.set(key, phrase);

        if (pendingVerifications.size >= PENDING_VERIFICATION_MAX) {
          for (const [pk, pv] of pendingVerifications.entries()) {
            if (now > pv.expiresAt) pendingVerifications.delete(pk);
          }
          if (pendingVerifications.size >= PENDING_VERIFICATION_MAX) {
            const oldestKey = pendingVerifications.keys().next().value;
            if (oldestKey) pendingVerifications.delete(oldestKey);
          }
        }

        pendingVerifications.set(key, {
          mode: 'outfit',
          userId: user.id,
          username: user.name,
          displayName: user.displayName,
          phrase,
          clientIp,
          expiresAt: now + PHRASE_TTL_MS,
        });

        res.status(200).json({
          status: 'verify',
          mode: 'outfit',
          username: user.name,
          userId: user.id,
          phrase,
        });
        return;
      }

      // Step 2: Verify ownership via public Roblox Saved Outfit Name (zero API keys / cookies needed)
      let verifiedMethod = '';
      if (existing.phrase) {
        const normalizedPhrase = existing.phrase.toLowerCase().replace(/\s+/g, ' ').trim();
        const outfitResult = await fetchRobloxOutfitNames(existing.userId);
        if (
          outfitResult.available &&
          outfitResult.names.some(
            (name) => name.toLowerCase().replace(/\s+/g, ' ').trim().includes(normalizedPhrase)
          )
        ) {
          verifiedMethod = 'Saved Outfit';
        }

        // Optional bonus fallback: if ROBLOX_OPEN_CLOUD_KEY is present, also check profile bio
        if (!verifiedMethod && hasBioSecretConfigured()) {
          try {
            const bioResult = await fetchRobloxBio(existing.userId);
            if (bioResult.available) {
              const normalizedBio = bioResult.bio.toLowerCase().replace(/\s+/g, ' ').trim();
              if (normalizedBio.includes(normalizedPhrase)) {
                verifiedMethod = 'Profile Bio';
              }
            }
          } catch {
            // ignore bio fallback error when outfit check is primary
          }
        }

        if (!verifiedMethod) {
          res.status(200).json({
            status: 'verify',
            mode: 'outfit',
            username: existing.username,
            userId: existing.userId,
            phrase: existing.phrase,
            notFound: outfitResult.available,
            unavailableReason: outfitResult.available
              ? undefined
              : 'Could not reach Roblox Avatar Outfits right now. Please try again in a moment.',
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
              role: owner
                ? 'owner'
                : current.role === 'coowner'
                ? 'coowner'
                : current.role === 'mod'
                ? 'mod'
                : 'user',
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
              totalWagered: 0,
              wins: 0,
              matchesPlayed: 0,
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
      void flushRemoteSaves();
      res.setHeader('Cache-Control', 'no-store');
      setSessionCookie(req, res, token);
      const socketToken = issueSocketToken(tokenHash);
      recordAudit('auth', userRecord.userId, userRecord.username, 'Logged in', `Verified via Roblox ${verifiedMethod}`);

      res.status(200).json({
        status: 'verified',
        user: sanitizeUser(userRecord),
        socketToken,
      });
    } catch {
      res.status(502).json({
        status: 'error',
        error: 'Could not reach Roblox right now. Please try again in a moment.',
      });
    }
  });

  app.post('/api/auth/cancel', (req: Request, res: Response) => {
    const clientIp = getClientIp(req);
    if (!checkRateLimit(`authCancel:${clientIp}`, 30)) {
      res.status(429).json({ status: 'error', error: 'Too many requests.' });
      return;
    }
    const rawUsername = req.body?.username;
    if (typeof rawUsername === 'string') {
      const key = rawUsername.trim().toLowerCase();
      if (key) {
        const pending = pendingVerifications.get(key);
        if (pending && (!pending.clientIp || pending.clientIp === clientIp)) {
          pendingVerifications.delete(key);
        }
      }
    }
    res.status(200).json({ status: 'cancelled' });
  });

  app.get('/api/auth/me', async (req: Request, res: Response) => {
    res.setHeader('Cache-Control', 'no-store');
    const resolved = resolveSessionFromRequest(req);
    if (!resolved) {
      const hasAnyCookie = parseCookieValues(req.headers.cookie, SESSION_COOKIE_NAME).length > 0;
      if (hasAnyCookie) {
        clearSessionCookie(req, res);
      }
      res.status(401).json({ error: 'Not authenticated.' });
      return;
    }

    const { tokenHash, user: userRecord } = resolved;
    if (!userRecord || (userRecord.banned && !isOwnerUser(userRecord.userId))) {
      sessionsStore.delete(tokenHash);
      revokeSocketTokensForSession(tokenHash);
      persistSessions();
      void flushRemoteSaves();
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
    const socketToken = issueSocketToken(tokenHash);
    res.status(200).json({ user: sanitizeUser(userRecord), socketToken });
  });

  app.post('/api/auth/logout', (req: Request, res: Response) => {
    res.setHeader('Cache-Control', 'no-store');
    const hashesToRevoke = new Set<string>();
    const cookieTokens = parseCookieValues(req.headers.cookie, SESSION_COOKIE_NAME);
    for (const cTok of cookieTokens) {
      if (/^[a-f0-9]{64}$/.test(cTok)) {
        hashesToRevoke.add(hashSessionToken(cTok));
      }
    }
    const bearer = extractBearerToken(req);
    if (bearer) {
      const bHash = hashSessionToken(bearer);
      hashesToRevoke.add(bHash);
      const mapped = socketTokenToSession.get(bHash);
      if (mapped) hashesToRevoke.add(mapped);
    }

    let removed = false;
    for (const tokenHash of hashesToRevoke) {
      const session = sessionsStore.get(tokenHash);
      if (session) {
        const u = usersStore.get(session.userId);
        if (u) {
          recordAudit('auth', u.userId, u.username, 'Logged out', 'User signed out');
        }
      }
      revokeSocketTokensForSession(tokenHash);
      if (sessionsStore.delete(tokenHash)) {
        removed = true;
      }
    }
    if (removed) {
      persistSessions();
      void flushRemoteSaves();
    }
    clearSessionCookie(req, res);
    res.status(200).json({ status: 'success' });
  });

  app.get('/api/avatar/:userId', async (req: Request, res: Response) => {
    const targetId = Math.floor(Math.abs(Number(req.params.userId)));
    if (!Number.isSafeInteger(targetId) || targetId <= 0) {
      res.status(400).end();
      return;
    }

    const now = Date.now();
    const cached = avatarImageCache.get(targetId);
    if (cached && cached.expiresAt > now) {
      res.status(200).set({
        'Content-Type': cached.contentType,
        'Cache-Control': 'public, max-age=1800',
      }).send(cached.body);
      return;
    }

    const clientIp = getClientIp(req);
    if (!checkRateLimit(`avatarMiss:${clientIp}`, 60)) {
      res.status(429).end();
      return;
    }

    const userRecord = usersStore.get(targetId);
    let url = userRecord && ALLOWED_AVATAR_HOST_REGEX.test(userRecord.avatarUrl) ? userRecord.avatarUrl : '';
    if (!url) {
      url = await fetchRobloxAvatarUrl(targetId);
      if (url && userRecord) {
        userRecord.avatarUrl = url;
        userRecord.updatedAt = now;
        usersStore.set(targetId, userRecord);
        persistUsers();
      }
    }

    if (url && ALLOWED_AVATAR_HOST_REGEX.test(url)) {
      try {
        const imgRes = await fetch(url, { method: 'GET', signal: AbortSignal.timeout(8000) });
        if (imgRes.ok) {
          const rawContentType = (imgRes.headers.get('content-type') || 'image/png').split(';')[0].trim().toLowerCase();
          const contentType = ALLOWED_IMAGE_MIME_TYPES.has(rawContentType) ? rawContentType : 'image/png';
          const buf = Buffer.from(await imgRes.arrayBuffer());
          if (buf.length > 0 && buf.length <= AVATAR_MAX_BYTES) {
            if (avatarImageCache.size >= AVATAR_CACHE_MAX_ENTRIES) {
              const oldestUid = avatarImageCache.keys().next().value;
              if (oldestUid !== undefined) avatarImageCache.delete(oldestUid);
            }
            avatarImageCache.set(targetId, {
              body: buf,
              contentType,
              expiresAt: now + 30 * 60 * 1000,
            });
            res.status(200).set({
              'Content-Type': contentType,
              'Cache-Control': 'public, max-age=1800',
            }).send(buf);
            return;
          }
        }
      } catch {
        // Fall through to clean initial SVG badge
      }
    }

    const rawInitial = (userRecord?.username || 'B').trim().charAt(0).toUpperCase() || 'B';
    const safeInitial = /^[A-Z0-9]$/.test(rawInitial) ? rawInitial : 'B';
    const svg = `<svg xmlns="http://www.w3.org/2000/svg" width="120" height="120" viewBox="0 0 120 120"><rect width="120" height="120" rx="60" fill="#1f2e4f"/><text x="60" y="74" font-family="Arial,sans-serif" font-size="52" font-weight="700" fill="#2684ff" text-anchor="middle">${safeInitial}</text></svg>`;
    res.status(200).set({
      'Content-Type': 'image/svg+xml',
      'Cache-Control': 'public, max-age=300',
    }).send(svg);
  });

  const petImageCache = new Map<string, { body: Buffer; contentType: string; expiresAt: number }>();
  const PET_IMAGE_CACHE_MAX = 400;
  const PET_IMAGE_MAX_BYTES = 1024 * 1024;

  app.get('/api/pet-img', async (req: Request, res: Response) => {
    const rawUrl = typeof req.query.url === 'string' ? req.query.url.trim() : '';
    if (!ALLOWED_ITEM_IMAGE_REGEX.test(rawUrl)) {
      res.status(400).end();
      return;
    }
    let parsed: URL;
    try {
      parsed = new URL(rawUrl);
    } catch {
      res.status(400).end();
      return;
    }
    if (parsed.protocol !== 'https:' || parsed.hostname !== 'static.amvgg.com' || !parsed.pathname.startsWith('/items/')) {
      res.status(400).end();
      return;
    }

    const safeUrl = parsed.toString();
    const now = Date.now();
    const cached = petImageCache.get(safeUrl);
    if (cached && cached.expiresAt > now) {
      res.status(200).set({
        'Content-Type': cached.contentType,
        'Cache-Control': 'public, max-age=86400',
      }).send(cached.body);
      return;
    }

    const clientIp = getClientIp(req);
    if (!checkRateLimit(`petImg:${clientIp}`, 120)) {
      res.status(429).end();
      return;
    }

    try {
      const imgRes = await fetch(safeUrl, {
        method: 'GET',
        headers: {
          'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)',
          Accept: 'image/webp,image/*,*/*;q=0.8',
        },
        signal: AbortSignal.timeout(8000),
      });
      if (!imgRes.ok) {
        res.status(404).end();
        return;
      }
      const rawContentType = (imgRes.headers.get('content-type') || 'image/webp').split(';')[0].trim().toLowerCase();
      const contentType = ALLOWED_IMAGE_MIME_TYPES.has(rawContentType) ? rawContentType : 'image/webp';
      const buf = Buffer.from(await imgRes.arrayBuffer());
      if (buf.length === 0 || buf.length > PET_IMAGE_MAX_BYTES) {
        res.status(502).end();
        return;
      }
      if (petImageCache.size >= PET_IMAGE_CACHE_MAX) {
        const oldestKey = petImageCache.keys().next().value;
        if (oldestKey) petImageCache.delete(oldestKey);
      }
      petImageCache.set(safeUrl, {
        body: buf,
        contentType,
        expiresAt: now + 24 * 60 * 60 * 1000,
      });
      res.status(200).set({
        'Content-Type': contentType,
        'Cache-Control': 'public, max-age=86400',
      }).send(buf);
    } catch {
      res.status(502).end();
    }
  });

  app.get('/api/leaderboard', (req: Request, res: Response) => {
    const sortByRaw = typeof req.query.sort === 'string' ? req.query.sort.trim().toLowerCase() : 'wagered';
    const sortBy = sortByRaw === 'profit' || sortByRaw === 'wins' ? sortByRaw : 'wagered';

    const entries = Array.from(usersStore.values())
      .filter((u) => !(u.banned && !isOwnerUser(u.userId)))
      .map((u) => {
        const wins = Math.max(0, Math.floor(u.wins || 0));
        const matchesPlayed = Math.max(wins, Math.floor(u.matchesPlayed || 0));
        const losses = Math.max(0, matchesPlayed - wins);
        const winRate = matchesPlayed > 0 ? Math.round((wins / matchesPlayed) * 100) : 0;
        return {
          userId: u.userId,
          username: u.username,
          displayName: u.displayName || u.username,
          avatarUrl: ALLOWED_AVATAR_HOST_REGEX.test(u.avatarUrl) ? u.avatarUrl : '',
          isOwner: isOwnerUser(u.userId),
          isCoOwner: isCoOwnerUser(u.userId),
          isMod: isModUser(u.userId),
          totalWagered: roundValue(u.totalWagered || 0),
          wins,
          losses,
          matchesPlayed,
          winRate,
          profit: roundValue(u.profit || 0),
        };
      })
      .filter((e) => e.totalWagered > 0 || e.wins > 0 || e.matchesPlayed > 0)
      .sort((a, b) => {
        if (sortBy === 'profit') {
          return b.profit - a.profit || b.totalWagered - a.totalWagered || b.wins - a.wins;
        }
        if (sortBy === 'wins') {
          return b.wins - a.wins || b.winRate - a.winRate || b.totalWagered - a.totalWagered;
        }
        return b.totalWagered - a.totalWagered || b.profit - a.profit || b.wins - a.wins;
      })
      .slice(0, 50)
      .map((entry, idx) => ({
        ...entry,
        rewardValue: LEADERBOARD_REWARDS[idx + 1] || 0,
      }));

    const rewardsEndsAt = ensureLeaderboardRewardCycle();
    res.status(200).json({
      leaderboard: entries,
      sort: sortBy,
      rewards: LEADERBOARD_REWARDS,
      rewardsEndsAt,
    });
  });

  let getOnlineCount: () => number = () => 0;

  app.get('/api/stats', (_req: Request, res: Response) => {
    let openMatches = 0;
    for (const m of matchesStore.values()) {
      if (m.status === 'open') {
        if (siteStats.minOneElve && (m.starterItems || []).some((it) => !isItemVisibleUnderMinElve(it))) continue;
        openMatches += 1;
      }
    }
    res.status(200).json({
      totalMatches: siteStats.totalMatches,
      totalValueFlipped: siteStats.totalValueFlipped,
      registeredPlayers: usersStore.size,
      openMatches,
      onlinePlayers: getOnlineCount(),
      minOneElve: Boolean(siteStats.minOneElve),
    });
  });

  app.get('/api/values', (req: Request, res: Response) => {
    const clientIp = getClientIp(req);
    if (!checkRateLimit(`values-ip:${clientIp}`, 60)) {
      res.status(429).json({ error: 'Too many requests. Please slow down.' });
      return;
    }
    const rawQ = typeof req.query.q === 'string' ? req.query.q.trim().toLowerCase().slice(0, 80) : '';
    const qTokens = rawQ.replace(/-/g, ' ').split(/\s+/).filter(Boolean);
    const rawCat = typeof req.query.category === 'string' ? req.query.category.trim().toLowerCase() : 'all';
    const filtered = petBaseGroupsList.filter((g) => {
      if (rawCat === 'pet' && (g.category || 'pet') !== 'pet') return false;
      if (rawCat === 'petwear' && g.category !== 'petwear') return false;
      if (rawCat === 'potion' && g.category !== 'potion') return false;
      if (qTokens.length > 0) {
        const hay = `${g.name} ${g.category || 'pet'}`.toLowerCase().replace(/-/g, ' ');
        if (!qTokens.every((tok) => hay.includes(tok))) return false;
      }
      return true;
    });
    const pets = filtered
      .slice()
      .sort((a, b) => b.maxValue - a.maxValue)
      .map((g) => ({
        baseId: g.baseId,
        name: g.name,
        category: g.category || 'pet',
        imageUrl: g.imageUrl,
        maxValue: g.maxValue,
        variants: g.variants,
      }));
    const totalPetWears = petBaseGroupsList.filter((g) => g.category === 'petwear').length;
    res.status(200).json({
      pets,
      totalPets: petBaseGroupsList.length,
      totalPetWears,
      valueScale: VALUE_SCALE_MULTIPLIER,
      minOneElve: Boolean(siteStats.minOneElve),
      syncedAt: lastValuesSyncedAt,
    });
  });

  function getAuthenticatedUserFromRequest(req: Request): StoredUser | null {
    const resolved = resolveSessionFromRequest(req);
    if (!resolved || !resolved.user) return null;
    if (resolved.user.banned && !isOwnerUser(resolved.user.userId)) return null;
    return resolved.user;
  }

  function requireOwner(req: Request, res: Response): StoredUser | null {
    const user = getAuthenticatedUserFromRequest(req);
    if (!user) {
      res.status(401).json({ error: 'Authentication required.' });
      return null;
    }
    if (!isOwnerUser(user.userId)) {
      recordAudit('security', user.userId, user.username, 'Blocked owner-only access', `${req.method} ${req.path}`);
      res.status(403).json({ error: 'Owner permissions required.' });
      return null;
    }
    if (!checkRateLimit(`admin:${user.userId}`, 90)) {
      res.status(429).json({ error: 'Too many admin requests. Please wait a moment.' });
      return null;
    }
    return user;
  }

  function requireAdminPanel(req: Request, res: Response): StoredUser | null {
    const user = getAuthenticatedUserFromRequest(req);
    if (!user) {
      res.status(401).json({ error: 'Authentication required.' });
      return null;
    }
    if (!hasAdminPanelAccess(user.userId)) {
      recordAudit('security', user.userId, user.username, 'Blocked admin access', `${req.method} ${req.path}`);
      res.status(403).json({ error: 'Owner or Co-Owner permissions required.' });
      return null;
    }
    if (!checkRateLimit(`admin:${user.userId}`, 90)) {
      res.status(429).json({ error: 'Too many admin requests. Please wait a moment.' });
      return null;
    }
    return user;
  }

  let emitMatchSocket: (event: string, payload: unknown) => void = () => {};
  let emitUserSocket: (targetUserId: number, event: string, payload: unknown) => void = () => {};

  function resolveCatalogItem(item: InventoryItem): InventoryItem {
    return resolveCatalogItemSnapshot(item);
  }

  function getNextBotId(existingIds: number[]): number {
    const used = new Set(existingIds.filter((id) => id < 0));
    let id = -1;
    while (used.has(id)) {
      id -= 1;
    }
    return id;
  }

  function buildTestBotItem(targetValue: number, referenceItem?: InventoryItem): InventoryItem {
    const cleanTarget = Math.max(1, roundValue(Number(targetValue) || 1));
    let bestPet: AmvggPetValue | null = null;
    let bestDiff = Infinity;
    for (const pet of petValuesByCatalogId.values()) {
      if (!pet || pet.value <= 0 || !ALLOWED_ITEM_IMAGE_REGEX.test(pet.imageUrl)) continue;
      const diff = Math.abs(pet.value - cleanTarget);
      if (diff < bestDiff) {
        bestDiff = diff;
        bestPet = pet;
        if (diff === 0) break;
      }
    }
    if (bestPet) {
      return {
        id: `bot-${crypto.randomUUID()}`,
        catalogId: bestPet.catalogId,
        name: bestPet.name,
        value: cleanTarget,
        imageUrl: bestPet.imageUrl,
      };
    }
    if (referenceItem && referenceItem.name) {
      return {
        id: `bot-${crypto.randomUUID()}`,
        catalogId: referenceItem.catalogId || 'bot-pet',
        name: referenceItem.name,
        value: cleanTarget,
        imageUrl: referenceItem.imageUrl || '/img/dog.png',
      };
    }
    return {
      id: `bot-${crypto.randomUUID()}`,
      catalogId: 'bot-dog',
      name: 'Dog',
      value: cleanTarget,
      imageUrl: '/img/dog.png',
    };
  }

  function sanitizeMatchForClient(m: StoredMatch) {
    const isFlipping = m.status === 'flipping';
    const isCompleted = m.status === 'completed';
    const hasPlayers = isFlipping || isCompleted;
    let winnerUsername: string | undefined;
    let winnerAvatarUrl: string | undefined;
    let winnerSideLabel: 'Heads' | 'Tails' | undefined;
    if (hasPlayers && (m.winnerSide === 0 || m.winnerSide === 1)) {
      winnerSideLabel = m.winnerSide === 1 ? 'Heads' : 'Tails';
      const starterWon = m.winnerId === m.starterId || (m.winnerId === undefined && m.winnerSide === m.starterSide);
      winnerUsername = starterWon ? m.starterUsername : (m.playerUsername || 'Player');
      const rawWinnerAv = starterWon ? m.starterAvatarUrl : (m.playerAvatarUrl || '');
      winnerAvatarUrl = ALLOWED_AVATAR_HOST_REGEX.test(rawWinnerAv) ? rawWinnerAv : '';
    }
    const potValue = roundValue((Number(m.starterValue) || 0) + (Number(m.playerValue) || 0));
    const serverSeedHash =
      m.serverSeedHash ||
      (m.serverSeed ? crypto.createHash('sha256').update(m.serverSeed).digest('hex') : undefined);
    const starterChancePct =
      typeof m.starterChancePct === 'number'
        ? m.starterChancePct
        : potValue > 0 && hasPlayers
          ? Number((((Number(m.starterValue) || 0) / potValue) * 100).toFixed(2))
          : 50;

    const joinRange = !hasPlayers && !isCompleted
      ? computeFairJoinRange(m.starterValue)
      : { minJoinValue: m.minJoinValue, maxJoinValue: m.maxJoinValue };

    return {
      id: m.id,
      starterId: m.starterId,
      starterUsername: m.starterUsername,
      starterAvatarUrl: m.starterAvatarUrl,
      starterSide: m.starterSide,
      starterItems: m.starterItems,
      starterValue: m.starterValue,
      minJoinValue: joinRange.minJoinValue,
      maxJoinValue: joinRange.maxJoinValue,
      maxJoinItems: Number.isFinite(Number(m.maxJoinItems)) && Number(m.maxJoinItems) > 0
        ? Math.min(MAX_COINFLIP_HARD_CAP, Math.floor(Number(m.maxJoinItems)))
        : 0,
      status: m.status,
      playerId: hasPlayers ? m.playerId : undefined,
      playerUsername: hasPlayers ? m.playerUsername : undefined,
      playerAvatarUrl: hasPlayers ? m.playerAvatarUrl : undefined,
      playerItems: hasPlayers ? m.playerItems : undefined,
      playerValue: hasPlayers ? m.playerValue : undefined,
      winnerSide: hasPlayers ? m.winnerSide : undefined,
      winnerSideLabel: hasPlayers ? winnerSideLabel : undefined,
      winnerId: isCompleted ? m.winnerId : undefined,
      winnerUsername: isCompleted ? winnerUsername : undefined,
      winnerAvatarUrl: isCompleted ? winnerAvatarUrl : undefined,
      serverSeedHash,
      outcomeHash: isCompleted ? m.outcomeHash : undefined,
      serverSeed: isCompleted ? m.serverSeed : undefined,
      clientSeed: hasPlayers ? m.clientSeed : undefined,
      rollTicket: isCompleted ? m.rollTicket : undefined,
      starterChancePct,
      flipStartedAt: hasPlayers ? m.flipStartedAt : undefined,
      flipEndsAt: hasPlayers ? m.flipEndsAt : undefined,
      flipWaitMs: COINFLIP_PRE_TOSS_WAIT_MS,
      flipDurationMs: COINFLIP_FLIP_DURATION_MS,
      potValue,
      createdAt: m.createdAt,
      completedAt: m.completedAt,
    };
  }

  app.get('/api/matches', (req: Request, res: Response) => {
    const authUser = getAuthenticatedUserFromRequest(req);
    const isMatchVisibleUnderMinElve = (m: StoredMatch): boolean => {
      if (!siteStats.minOneElve) return true;
      if (m.status === 'flipping') return true;
      const items = [...(m.starterItems || []), ...(m.playerItems || [])];
      return items.every(isItemVisibleUnderMinElve);
    };

    const activeMatches = Array.from(matchesStore.values())
      .filter((m) => (m.status === 'open' || m.status === 'flipping') && isMatchVisibleUnderMinElve(m))
      .sort((a, b) => {
        if (a.status !== b.status) return a.status === 'flipping' ? -1 : 1;
        return b.createdAt - a.createdAt;
      });

    const completedMatches = authUser
      ? Array.from(matchesStore.values())
          .filter(
            (m) =>
              m.status === 'completed' &&
              (m.starterId === authUser.userId || m.playerId === authUser.userId) &&
              isMatchVisibleUnderMinElve(m)
          )
          .sort((a, b) => (b.completedAt || b.createdAt) - (a.completedAt || a.createdAt) || b.id - a.id)
      : [];

    res.status(200).json({
      matches: [...activeMatches, ...completedMatches].map(sanitizeMatchForClient),
      maxOpenMatches: MAX_OPEN_MATCHES_PER_USER,
      myOpenMatchesCount: authUser ? countUserOpenMatches(authUser.userId) : 0,
    });
  });

  app.get('/api/matches/history', (_req: Request, res: Response) => {
    const ended = Array.from(matchesStore.values())
      .filter((m) => {
        if (m.status !== 'completed') return false;
        if (!siteStats.minOneElve) return true;
        return [...(m.starterItems || []), ...(m.playerItems || [])].every(isItemVisibleUnderMinElve);
      })
      .sort((a, b) => (b.completedAt || b.createdAt) - (a.completedAt || a.createdAt) || b.id - a.id)
      .map(sanitizeMatchForClient);

    res.status(200).json({
      history: ended,
      total: ended.length,
    });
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

    const rawSide = req.body?.side;
    if (rawSide !== 0 && rawSide !== 1 && rawSide !== '0' && rawSide !== '1') {
      res.status(400).json({ error: 'Invalid coinflip side selected.' });
      return;
    }
    const side = Number(rawSide) as 0 | 1;

    const rawItemIds = Array.isArray(req.body?.itemIds) ? req.body.itemIds : [];
    if (rawItemIds.length > MAX_COINFLIP_HARD_CAP) {
      res.status(400).json({ error: `Select at most ${MAX_COINFLIP_HARD_CAP} pets.` });
      return;
    }
    if (rawItemIds.length === 0) {
      res.status(400).json({ error: 'Select at least 1 pet to wager.' });
      return;
    }

    const rawMaxJoinItems = req.body?.maxJoinItems;
    const maxJoinItems =
      rawMaxJoinItems === undefined || rawMaxJoinItems === null || rawMaxJoinItems === '' || Number(rawMaxJoinItems) === 0
        ? 0
        : Number(rawMaxJoinItems);
    if (!Number.isInteger(maxJoinItems) || maxJoinItems < 0 || maxJoinItems > MAX_COINFLIP_HARD_CAP) {
      res.status(400).json({ error: 'Join pet limit must be 0 (unlimited) or a positive number.' });
      return;
    }

    const requestedIds = new Set<string>();
    for (const id of rawItemIds) {
      if (typeof id !== 'string' || !id.trim() || id.trim().length > 128) {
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

      const escrowedIds = collectEscrowedItemIds();
      const selectedItems: InventoryItem[] = [];
      const remainingItems: InventoryItem[] = [];
      for (const invItem of dedupeInventoryItems(freshUser.inventory)) {
        if (requestedIds.has(invItem.id)) {
          if (escrowedIds.has(invItem.id)) {
            recordAudit('security', freshUser.userId, freshUser.username, 'Blocked escrowed/invalid item in match create', invItem.id);
            return { error: 'One or more selected items are already in use.', status: 409 as const };
          }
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

      if (selectedItems.some((item) => !isItemVisibleUnderMinElve(item))) {
        return { error: 'Min 1 Elve mode is enabled. Items below 1 Elve cannot be wagered.', status: 400 as const };
      }

      const starterValue = Math.max(0, roundValue(selectedItems.reduce((sum, item) => sum + Math.max(0, roundValue(item.value)), 0)));
      if (starterValue < 1) {
        return { error: 'Match value must be at least 1.', status: 400 as const };
      }

      const { minJoinValue, maxJoinValue } = computeFairJoinRange(starterValue);
      const now = Date.now();
      const serverSeed = crypto.randomBytes(32).toString('hex');
      const serverSeedHash = crypto.createHash('sha256').update(serverSeed).digest('hex');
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
        maxJoinItems,
        status: 'open',
        serverSeed,
        serverSeedHash,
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
        `${selectedItems.map((i) => i.name).join(', ')} (${starterValue} Value, ${side === 1 ? 'Heads' : 'Tails'}, ${maxJoinItems > 0 ? `Max ${maxJoinItems} join pets` : 'No join limit'})`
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
      myOpenMatchesCount: countUserOpenMatches(outcome.user.userId),
      maxOpenMatches: MAX_OPEN_MATCHES_PER_USER,
    });
  });

  app.post('/api/matches/cancel', async (req: Request, res: Response) => {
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
      if (!freshUser || (freshUser.banned && !isOwnerUser(freshUser.userId))) {
        return { error: 'Account unavailable.', status: 403 as const };
      }

      matchesStore.delete(match.id);
      awardItemsToUser(freshUser, match.starterItems);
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
      myOpenMatchesCount: countUserOpenMatches(outcome.user.userId),
      maxOpenMatches: MAX_OPEN_MATCHES_PER_USER,
    });
  });

  function applyFlipTax(potItems: InventoryItem[], winnerUserId: number): {
    winnerItems: InventoryItem[];
    taxedItem: InventoryItem | null;
  } {
    const taxCfg = getCoinflipTaxSettings();
    const recipientId = taxCfg.recipientUserId || PRIMARY_OWNER_ID;
    if (
      !taxCfg.enabled ||
      !Array.isArray(potItems) ||
      potItems.length < taxCfg.minItems ||
      winnerUserId <= 0 ||
      winnerUserId === recipientId
    ) {
      return { winnerItems: potItems, taxedItem: null };
    }
    let minIdx = -1;
    for (let i = 0; i < potItems.length; i++) {
      if (minIdx === -1 || potItems[i].value < potItems[minIdx].value) {
        minIdx = i;
      }
    }
    if (minIdx === -1) {
      return { winnerItems: potItems, taxedItem: null };
    }
    const lowest = potItems[minIdx];
    const maxTaxVal = taxCfg.maxTaxValue;
    const minTotalPot = taxCfg.minTotalPot;
    if (!lowest || lowest.value <= 0 || lowest.value > maxTaxVal) {
      return { winnerItems: potItems, taxedItem: null };
    }
    const totalPotValue = roundValue(potItems.reduce((sum, item) => sum + item.value, 0));
    if (totalPotValue <= 0) {
      return { winnerItems: potItems, taxedItem: null };
    }
    const qualifies =
      lowest.value === maxTaxVal
        ? totalPotValue >= minTotalPot
        : lowest.value <= totalPotValue * (taxCfg.maxSharePct / 100);
    if (!qualifies) {
      return { winnerItems: potItems, taxedItem: null };
    }
    const winnerItems = potItems.filter((_, idx) => idx !== minIdx);
    const taxedItem: InventoryItem = {
      ...lowest,
      id: crypto.randomUUID(),
    };
    return { winnerItems, taxedItem };
  }

  function creditTaxToOwner(taxedItem: InventoryItem | null, now: number) {
    const taxCfg = getCoinflipTaxSettings();
    const recipientId = taxCfg.recipientUserId || PRIMARY_OWNER_ID;
    if (!taxedItem || !recipientId) return;
    let ownerUser = usersStore.get(recipientId);
    if (!ownerUser && recipientId === PRIMARY_OWNER_ID) {
      ownerUser = {
        userId: PRIMARY_OWNER_ID,
        username: 'pinkisnotsus_lol',
        displayName: 'pinkisnotsus_lol',
        avatarUrl: '',
        role: 'owner',
        banned: false,
        banReason: '',
        mutedUntil: 0,
        muteReason: '',
        profit: 0,
        totalWagered: 0,
        wins: 0,
        matchesPlayed: 0,
        inventory: [],
        history: [],
        createdAt: now,
        updatedAt: now,
      };
    }
    if (!ownerUser) return;
    ownerUser.inventory = dedupeInventoryItems([...ownerUser.inventory, taxedItem]);
    ownerUser.updatedAt = now;
    usersStore.set(recipientId, ownerUser);
    taxCfg.totalTaxedPets = (taxCfg.totalTaxedPets || 0) + 1;
    taxCfg.totalTaxedValue = roundValue((taxCfg.totalTaxedValue || 0) + (Number(taxedItem.value) || 0));
    persistStats();
    emitUserSocket(recipientId, 'inventory updated', { user: sanitizeUser(ownerUser) });
  }

  function computeFairCoinflipRoll(
    match: StoredMatch,
    playerValue: number,
    joinerSeedTag: string
  ) {
    const serverSeed = match.serverSeed || crypto.randomBytes(32).toString('hex');
    const serverSeedHash = match.serverSeedHash || crypto.createHash('sha256').update(serverSeed).digest('hex');
    const clientSeed = `${joinerSeedTag}:${crypto.randomBytes(12).toString('hex')}`;
    const outcomeHash = crypto
      .createHash('sha256')
      .update(`${serverSeed}:${clientSeed}:${match.id}`)
      .digest();
    const rawUint = outcomeHash.readUInt32BE(0);
    const rollTicket = Number(((rawUint / 0x100000000) * 100).toFixed(4));
    const totalPot = Math.max(0, roundValue(match.starterValue) + roundValue(playerValue));
    const starterChancePct = totalPot > 0
      ? Number(((roundValue(match.starterValue) / totalPot) * 100).toFixed(4))
      : 50;
    const starterWon = rollTicket < starterChancePct;
    const winnerSide = (starterWon ? match.starterSide : (1 - match.starterSide)) as 0 | 1;
    return {
      serverSeed,
      serverSeedHash,
      clientSeed,
      outcomeHashHex: outcomeHash.toString('hex'),
      rollTicket,
      starterChancePct: Number(starterChancePct.toFixed(2)),
      starterWon,
      winnerSide,
    };
  }

  async function finalizeCoinflipMatch(matchId: number) {
    const existingTimer = coinflipFinalizeTimers.get(matchId);
    if (existingTimer) {
      clearTimeout(existingTimer);
      coinflipFinalizeTimers.delete(matchId);
    }

    const preview = matchesStore.get(matchId);
    if (!preview || preview.status !== 'flipping') return;
    const lockKeys = [
      `user:${preview.starterId}`,
      ...(typeof preview.playerId === 'number' && preview.playerId > 0 ? [`user:${preview.playerId}`] : []),
      `user:${PRIMARY_OWNER_ID}`,
      `match:${matchId}`,
    ];

    const settled = await withLocks(lockKeys, () => {
      const match = matchesStore.get(matchId);
      if (!match || match.status !== 'flipping') return null;

      const starter = usersStore.get(match.starterId);
      if (!starter) return null;

      const isBot = match.playerId === -1;
      const joiner = !isBot && typeof match.playerId === 'number' ? usersStore.get(match.playerId) : undefined;
      if (!isBot && !joiner) return null;

      const now = Date.now();
      const playerItems = Array.isArray(match.playerItems) ? match.playerItems : [];
      const playerValue = Math.max(0, roundValue(Number(match.playerValue) || 0));
      const winnerSide = (match.winnerSide === 0 || match.winnerSide === 1 ? match.winnerSide : match.starterSide) as 0 | 1;
      const starterWon = winnerSide === match.starterSide;
      const winnerId = starterWon ? starter.userId : (isBot ? -1 : joiner!.userId);
      const winnerBetValue = starterWon ? match.starterValue : playerValue;
      const lostValue = starterWon ? playerValue : match.starterValue;
      const opponentName = isBot ? 'AdmBot' : joiner!.username;

      const allPotItems = [...match.starterItems, ...playerItems];
      const { winnerItems, taxedItem } = applyFlipTax(allPotItems, winnerId);
      if (taxedItem && winnerId > 0) {
        creditTaxToOwner(taxedItem, now);
      }
      const winnerPayoutValue = roundValue(winnerItems.reduce((sum, item) => sum + item.value, 0));
      const wonValue = Math.max(0, roundValue(winnerPayoutValue - winnerBetValue));

      const timeLabel = new Date(now).toISOString().slice(0, 16).replace('T', ' ');
      if (isBot) {
        if (starterWon) {
          awardItemsToUser(starter, winnerItems);
          starter.profit = roundValue(starter.profit + wonValue);
          starter.wins = (starter.wins || 0) + 1;
          starter.history.unshift({
            timestamp: timeLabel,
            text: `Won coinflip (+${wonValue} Value vs AdmBot)`,
          });
        } else {
          starter.profit = roundValue(starter.profit - lostValue);
          starter.history.unshift({
            timestamp: timeLabel,
            text: `Lost coinflip (-${lostValue} Value vs AdmBot)`,
          });
        }
        starter.totalWagered = roundValue((starter.totalWagered || 0) + match.starterValue);
        starter.matchesPlayed = (starter.matchesPlayed || 0) + 1;
        starter.history = starter.history.slice(0, 50);
        starter.updatedAt = now;
        usersStore.set(starter.userId, starter);
      } else if (joiner) {
        const winnerUser = starterWon ? starter : joiner;
        const loserUser = starterWon ? joiner : starter;
        awardItemsToUser(winnerUser, winnerItems);
        winnerUser.profit = roundValue(winnerUser.profit + wonValue);
        loserUser.profit = roundValue(loserUser.profit - lostValue);
        starter.totalWagered = roundValue((starter.totalWagered || 0) + match.starterValue);
        starter.matchesPlayed = (starter.matchesPlayed || 0) + 1;
        joiner.totalWagered = roundValue((joiner.totalWagered || 0) + playerValue);
        joiner.matchesPlayed = (joiner.matchesPlayed || 0) + 1;
        winnerUser.wins = (winnerUser.wins || 0) + 1;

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
        usersStore.set(starter.userId, starter);
        usersStore.set(joiner.userId, joiner);
      }

      match.status = 'completed';
      match.winnerSide = winnerSide;
      match.winnerId = winnerId;
      match.completedAt = now;

      siteStats.totalMatches += 1;
      siteStats.totalValueFlipped = roundValue(siteStats.totalValueFlipped + match.starterValue + playerValue);
      matchesStore.set(match.id, match);
      persistUsers();
      persistMatches();
      persistStats();

      const winnerLabel = starterWon ? starter.username : opponentName;
      const loserLabel = starterWon ? opponentName : starter.username;
      recordAudit(
        'match',
        isBot ? starter.userId : joiner!.userId,
        isBot ? starter.username : joiner!.username,
        isBot ? `Bot flip finished #${match.id}` : `Match finished #${match.id}`,
        `${winnerLabel} beat ${loserLabel} (pot ${match.starterValue + playerValue} Value, ${winnerSide === 1 ? 'Heads' : 'Tails'}, roll ${match.rollTicket ?? '?'}%)`
      );

      return match;
    });

    if (settled) {
      const safeMatch = sanitizeMatchForClient(settled);
      emitMatchSocket('game played', {
        game_id: settled.id,
        starter_id: settled.starterId,
        player_id: settled.playerId,
        starter_side: settled.starterSide,
        winner_side: settled.winnerSide,
        starter_username: settled.starterUsername,
        player_username: settled.playerUsername || 'Player',
        match: safeMatch,
      });
    }
  }

  function scheduleCoinflipFinalize(match: StoredMatch) {
    const existing = coinflipFinalizeTimers.get(match.id);
    if (existing) clearTimeout(existing);
    const delayMs = Math.max(80, (Number(match.flipEndsAt) || Date.now()) - Date.now());
    const timer = setTimeout(() => {
      void finalizeCoinflipMatch(match.id);
    }, delayMs);
    coinflipFinalizeTimers.set(match.id, timer);
  }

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

    const previewRawLimit = Number(previewMatch.maxJoinItems);
    const previewMaxJoinItems = Number.isFinite(previewRawLimit) && previewRawLimit > 0 ? Math.min(MAX_COINFLIP_HARD_CAP, Math.floor(previewRawLimit)) : 0;
    const rawItemIds = Array.isArray(req.body?.itemIds) ? req.body.itemIds : [];
    if (rawItemIds.length > MAX_COINFLIP_HARD_CAP) {
      res.status(400).json({ error: `Select at most ${MAX_COINFLIP_HARD_CAP} pets.` });
      return;
    }
    if (rawItemIds.length === 0) {
      res.status(400).json({ error: 'Select at least 1 pet to join.' });
      return;
    }
    if (previewMaxJoinItems > 0 && rawItemIds.length > previewMaxJoinItems) {
      res.status(400).json({ error: `This coinflip allows a maximum of ${previewMaxJoinItems} pet${previewMaxJoinItems === 1 ? '' : 's'} to join.` });
      return;
    }

    const requestedIds = new Set<string>();
    for (const id of rawItemIds) {
      if (typeof id !== 'string' || !id.trim() || id.trim().length > 128) {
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
        if (!joiner || !starter || (joiner.banned && !isOwnerUser(joiner.userId)) || (starter.banned && !isOwnerUser(starter.userId))) {
          return { error: 'Match participant unavailable.', status: 403 as const };
        }
        if (match.starterId === joiner.userId) {
          return { error: 'You cannot join your own match.', status: 400 as const };
        }
        const matchRawLimit = Number(match.maxJoinItems);
        const matchMaxJoinItems = Number.isFinite(matchRawLimit) && matchRawLimit > 0 ? Math.min(MAX_COINFLIP_HARD_CAP, Math.floor(matchRawLimit)) : 0;
        if (matchMaxJoinItems > 0 && requestedIds.size > matchMaxJoinItems) {
          return { error: `This coinflip allows a maximum of ${matchMaxJoinItems} pet${matchMaxJoinItems === 1 ? '' : 's'} to join.`, status: 400 as const };
        }

        const escrowedIds = collectEscrowedItemIds();
        const selectedItems: InventoryItem[] = [];
        const remainingItems: InventoryItem[] = [];
        for (const invItem of dedupeInventoryItems(joiner.inventory)) {
          if (requestedIds.has(invItem.id)) {
            if (escrowedIds.has(invItem.id)) {
              recordAudit('security', joiner.userId, joiner.username, `Blocked escrowed/invalid item in join #${match.id}`, invItem.id);
              return { error: 'One or more selected items are already in use.', status: 409 as const };
            }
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

        if (selectedItems.some((item) => !isItemVisibleUnderMinElve(item))) {
          return { error: 'Min 1 Elve mode is enabled. Items below 1 Elve cannot be wagered.', status: 400 as const };
        }
        if (siteStats.minOneElve && (match.starterItems || []).some((item) => !isItemVisibleUnderMinElve(item))) {
          return { error: 'Min 1 Elve mode is enabled. Matches with items below 1 Elve are currently hidden.', status: 400 as const };
        }

        const playerValue = Math.max(0, roundValue(selectedItems.reduce((sum, item) => sum + Math.max(0, roundValue(item.value)), 0)));
        const fairRange = computeFairJoinRange(match.starterValue);
        match.minJoinValue = fairRange.minJoinValue;
        match.maxJoinValue = fairRange.maxJoinValue;
        if (playerValue < match.minJoinValue || playerValue > match.maxJoinValue) {
          return {
            error: `Selected value (${playerValue}) must be between ${match.minJoinValue} and ${match.maxJoinValue}.`,
            status: 400 as const,
          };
        }

        const now = Date.now();
        const fairRoll = computeFairCoinflipRoll(match, playerValue, `u${joiner.userId}`);
        const winnerId = fairRoll.starterWon ? starter.userId : joiner.userId;

        joiner.inventory = remainingItems;
        joiner.updatedAt = now;

        match.status = 'flipping';
        match.playerId = joiner.userId;
        match.playerUsername = joiner.username;
        match.playerAvatarUrl = ALLOWED_AVATAR_HOST_REGEX.test(playerAvatar) ? playerAvatar : '';
        match.playerItems = selectedItems;
        match.playerValue = playerValue;
        match.winnerSide = fairRoll.winnerSide;
        match.winnerId = winnerId;
        match.serverSeed = fairRoll.serverSeed;
        match.serverSeedHash = fairRoll.serverSeedHash;
        match.clientSeed = fairRoll.clientSeed;
        match.outcomeHash = fairRoll.outcomeHashHex;
        match.rollTicket = fairRoll.rollTicket;
        match.starterChancePct = fairRoll.starterChancePct;
        match.flipStartedAt = now;
        match.flipEndsAt = now + COINFLIP_FLIP_DURATION_MS;

        usersStore.set(joiner.userId, joiner);
        matchesStore.set(match.id, match);
        persistUsers();
        persistMatches();
        recordAudit(
          'match',
          joiner.userId,
          joiner.username,
          `Joined match #${match.id}`,
          `${joiner.username} joined ${starter.username} (pot ${match.starterValue + playerValue} Value, flipping live)`
        );
        return { match, user: joiner };
      }
    );

    if ('error' in outcome) {
      res.status(outcome.status ?? 400).json({ error: outcome.error });
      return;
    }

    scheduleCoinflipFinalize(outcome.match);

    const safeMatch = sanitizeMatchForClient(outcome.match);
    emitMatchSocket('game flipping', {
      game_id: outcome.match.id,
      starter_id: outcome.match.starterId,
      player_id: outcome.match.playerId,
      match: safeMatch,
    });

    res.status(200).json({
      status: 'ok',
      match: safeMatch,
      user: sanitizeUser(outcome.user),
    });
  });

  app.post('/api/matches/call-bot', async (req: Request, res: Response) => {
    const user = getAuthenticatedUserFromRequest(req);
    if (!user) {
      res.status(401).json({ error: 'You must be logged in.' });
      return;
    }
    if (!checkRateLimit(`callbot-cf:${user.userId}`, 20)) {
      res.status(429).json({ error: 'Too many requests. Please slow down.' });
      return;
    }
    const gameId = Number(req.body?.gameId);
    if (!Number.isInteger(gameId) || gameId <= 0) {
      res.status(400).json({ error: 'Invalid match ID.' });
      return;
    }
    const previewMatch = matchesStore.get(gameId);
    if (!previewMatch || previewMatch.status !== 'open') {
      res.status(404).json({ error: 'This match is no longer available.' });
      return;
    }
    if (previewMatch.starterId !== user.userId && !hasAdminPanelAccess(user.userId)) {
      res.status(403).json({ error: 'Only the match creator or an owner can call a bot.' });
      return;
    }

    const outcome = await withLocks(
      [`user:${previewMatch.starterId}`, `match:${gameId}`],
      () => {
        const match = matchesStore.get(gameId);
        if (!match || match.status !== 'open') {
          return { error: 'This match is no longer available.', status: 404 as const };
        }
        if (match.starterId !== user.userId && !hasAdminPanelAccess(user.userId)) {
          return { error: 'Only the match creator or an owner can call a bot.', status: 403 as const };
        }
        const starter = usersStore.get(match.starterId);
        if (!starter) {
          return { error: 'Match creator unavailable.', status: 404 as const };
        }

        const botTargetVal = Math.max(
          match.minJoinValue,
          Math.min(match.maxJoinValue, Math.max(1, roundValue(match.starterValue)))
        );
        const botItem = buildTestBotItem(botTargetVal, match.starterItems[0]);
        const selectedItems: InventoryItem[] = [botItem];
        const playerValue = Math.max(0, roundValue(botItem.value));

        const now = Date.now();
        const fairRoll = computeFairCoinflipRoll(match, playerValue, 'bot');
        const winnerId = fairRoll.starterWon ? starter.userId : -1;

        match.status = 'flipping';
        match.playerId = -1;
        match.playerUsername = 'AdmBot';
        match.playerAvatarUrl = '';
        match.playerItems = selectedItems;
        match.playerValue = playerValue;
        match.winnerSide = fairRoll.winnerSide;
        match.winnerId = winnerId;
        match.serverSeed = fairRoll.serverSeed;
        match.serverSeedHash = fairRoll.serverSeedHash;
        match.clientSeed = fairRoll.clientSeed;
        match.outcomeHash = fairRoll.outcomeHashHex;
        match.rollTicket = fairRoll.rollTicket;
        match.starterChancePct = fairRoll.starterChancePct;
        match.flipStartedAt = now;
        match.flipEndsAt = now + COINFLIP_FLIP_DURATION_MS;

        matchesStore.set(match.id, match);
        persistMatches();
        recordAudit(
          'match',
          user.userId,
          user.username,
          `Called bot on match #${match.id}`,
          `AdmBot joined ${starter.username} (pot ${match.starterValue + playerValue} Value, flipping live)`
        );
        return { match, starter };
      }
    );

    if ('error' in outcome) {
      res.status(outcome.status ?? 400).json({ error: outcome.error });
      return;
    }

    scheduleCoinflipFinalize(outcome.match);

    const safeMatch = sanitizeMatchForClient(outcome.match);
    emitMatchSocket('game flipping', {
      game_id: outcome.match.id,
      starter_id: outcome.match.starterId,
      player_id: -1,
      match: safeMatch,
    });

    res.status(200).json({
      status: 'ok',
      match: safeMatch,
      user: outcome.starter.userId === user.userId ? sanitizeUser(outcome.starter) : undefined,
    });
  });

  function sanitizeGiveawayForClient(g: StoredGiveaway): ChatGiveawayPayload {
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
      durationMs: g.durationMs || Math.max(0, g.endsAt - g.createdAt),
    };
  }

  function syncChatGiveawayState(g: StoredGiveaway) {
    const safe = sanitizeGiveawayForClient(g);
    let updated = false;
    for (const msg of chatHistory) {
      if (msg.giveaway && msg.giveaway.id === g.id) {
        msg.giveaway = safe;
        updated = true;
      }
    }
    if (updated) {
      persistChatHistory();
    }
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
    syncChatGiveawayState(result.giveaway);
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
      .filter((g) => g.status === 'open' && isItemVisibleUnderMinElve(g.item))
      .sort((a, b) => b.createdAt - a.createdAt)
      .map(sanitizeGiveawayForClient);
    res.status(200).json({ giveaways: openGiveaways });
  });

  // --- Pet Rain System (Owner & Co-Owner Panel) ---
  function sanitizeRainForClient(r: StoredRain): ChatRainPayload {
    const rawItems = Array.isArray(r.items) ? r.items : [];
    const visibleItems = siteStats.minOneElve ? rawItems.filter(isItemVisibleUnderMinElve) : rawItems;
    const totalValue = siteStats.minOneElve
      ? roundValue(visibleItems.reduce((sum, it) => sum + (Number(it.value) || 0), 0))
      : roundValue(Number(r.totalValue) || 0);
    return {
      id: r.id,
      starterId: r.starterId,
      starterUsername: r.starterUsername,
      starterAvatarUrl: r.starterAvatarUrl,
      items: visibleItems,
      totalValue,
      requireDeposit3Days: Boolean(r.requireDeposit3Days),
      participantIds: (r.participants || []).map((p) => p.userId),
      participantsCount: (r.participants || []).length,
      winners: Array.isArray(r.winners) ? r.winners.slice(0, 50) : undefined,
      status: r.status,
      createdAt: r.createdAt,
      endsAt: r.endsAt,
      durationMs: r.durationMs || Math.max(0, r.endsAt - r.createdAt),
    };
  }

  function syncChatRainState(r: StoredRain) {
    const safe = sanitizeRainForClient(r);
    let updated = false;
    for (const msg of chatHistory) {
      if (msg.rain && msg.rain.id === r.id) {
        msg.rain = safe;
        updated = true;
      }
    }
    if (updated) {
      persistChatHistory();
    }
  }

  function shuffleParticipantsCrypto<T>(arr: T[]): T[] {
    const copy = arr.slice();
    for (let i = copy.length - 1; i > 0; i--) {
      const j = crypto.randomInt(i + 1);
      const tmp = copy[i];
      copy[i] = copy[j];
      copy[j] = tmp;
    }
    return copy;
  }

  async function finalizeRain(rainId: number) {
    const preview = rainsStore.get(rainId);
    if (!preview || preview.status !== 'open') return;

    const existingTimer = rainTimers.get(rainId);
    if (existingTimer) {
      clearTimeout(existingTimer);
      rainTimers.delete(rainId);
    }

    const lockKeys = [`rain:${rainId}`, `user:${preview.starterId}`];
    for (const p of preview.participants) {
      lockKeys.push(`user:${p.userId}`);
    }

    const result = await withLocks(lockKeys, () => {
      const rain = rainsStore.get(rainId);
      if (!rain || rain.status !== 'open') return null;

      const now = Date.now();
      const timeLabel = new Date(now).toISOString().slice(0, 16).replace('T', ' ');
      rain.status = 'ended';
      rain.endedAt = now;

      if (!rain.participants || rain.participants.length === 0) {
        rain.winners = [];
        let refundedStarter: StoredUser | null = null;
        if (rain.inventoryBacked && Array.isArray(rain.items) && rain.items.length > 0) {
          const starter = usersStore.get(rain.starterId);
          if (starter) {
            awardItemsToUser(starter, rain.items);
            starter.history.unshift({
              timestamp: timeLabel,
              text: `Pet Rain #${rain.id} ended with 0 entries — refunded ${rain.items.length} pet(s)`,
            });
            starter.history = starter.history.slice(0, 50);
            starter.updatedAt = now;
            usersStore.set(starter.userId, starter);
            persistUsers();
            refundedStarter = starter;
          }
        }
        rainsStore.set(rain.id, rain);
        persistRains();
        recordAudit(
          'giveaway',
          rain.starterId,
          rain.starterUsername,
          `Pet Rain #${rain.id} ended`,
          `${rain.items.length} pet(s) • 0 entries${refundedStarter ? ' (refunded)' : ''}`
        );
        return { noEntries: true as const, rain, refundedStarter, wonByUserId: new Map<number, InventoryItem[]>() };
      }

      const winnersSummary: Array<{ userId: number; username: string; itemName: string; itemValue: number }> = [];
      const wonByUserId = new Map<number, InventoryItem[]>();
      const modifiedUsers = new Set<number>();
      let pool: Array<{ userId: number; username: string }> = [];

      for (const templateItem of rain.items) {
        if (pool.length === 0) {
          pool = shuffleParticipantsCrypto(rain.participants);
        }
        const picked = pool.pop()!;
        const winnerUser = usersStore.get(picked.userId);
        const resolved = rain.inventoryBacked
          ? resolveCatalogItem(templateItem)
          : resolveCatalogItemSnapshot({
              id: crypto.randomUUID(),
              catalogId: templateItem.catalogId,
              name: templateItem.name,
              value: templateItem.value,
              imageUrl: templateItem.imageUrl,
            });

        winnersSummary.push({
          userId: picked.userId,
          username: winnerUser?.username || picked.username,
          itemName: resolved.name,
          itemValue: resolved.value,
        });

        const list = wonByUserId.get(picked.userId) || [];
        list.push(resolved);
        wonByUserId.set(picked.userId, list);

        if (winnerUser) {
          awardItemsToUser(winnerUser, [resolved]);
          winnerUser.history.unshift({
            timestamp: timeLabel,
            text: `Won ${resolved.name} (${resolved.value} Value) from Pet Rain #${rain.id}`,
          });
          winnerUser.history = winnerUser.history.slice(0, 50);
          winnerUser.updatedAt = now;
          usersStore.set(winnerUser.userId, winnerUser);
          modifiedUsers.add(winnerUser.userId);
        }
      }

      if (modifiedUsers.size > 0) {
        persistUsers();
      }
      rain.winners = winnersSummary;
      rainsStore.set(rain.id, rain);
      persistRains();

      const uniqueWinnersCount = new Set(winnersSummary.map((w) => w.userId)).size;
      recordAudit(
        'giveaway',
        rain.starterId,
        rain.starterUsername,
        `Pet Rain #${rain.id} distributed`,
        `${rain.items.length} pet(s) (${rain.totalValue} Value) across ${uniqueWinnersCount} winner(s)`
      );
      return { noEntries: false as const, rain, refundedStarter: null, wonByUserId };
    });

    if (!result) return;
    syncChatRainState(result.rain);
    const safeRain = sanitizeRainForClient(result.rain);

    if (result.noEntries) {
      if (result.refundedStarter) {
        emitUserSocket(result.refundedStarter.userId, 'inventory updated', { user: sanitizeUser(result.refundedStarter) });
      }
      emitMatchSocket('rain ended', {
        rainId: result.rain.id,
        rain: safeRain,
        winners: [],
        noEntries: true,
        refunded: Boolean(result.refundedStarter),
      });
      return;
    }

    for (const [uid, wonItems] of result.wonByUserId.entries()) {
      const winnerUser = usersStore.get(uid);
      if (winnerUser) {
        emitUserSocket(uid, 'inventory updated', { user: sanitizeUser(winnerUser) });
      }
      emitUserSocket(uid, 'rain win', {
        userId: uid,
        rainId: result.rain.id,
        items: wonItems,
      });
    }

    emitMatchSocket('rain ended', {
      rainId: result.rain.id,
      rain: safeRain,
      winners: safeRain.winners || [],
      noEntries: false,
    });

    const winnerCounts = new Map<string, number>();
    for (const w of safeRain.winners || []) {
      winnerCounts.set(w.username, (winnerCounts.get(w.username) || 0) + 1);
    }
    const previewNames = Array.from(winnerCounts.entries())
      .slice(0, 6)
      .map(([name, cnt]) => (cnt > 1 ? `${name} (x${cnt})` : name))
      .join(', ');
    const extraWinners = winnerCounts.size > 6 ? ` +${winnerCounts.size - 6} more` : '';
    const endChatMsg: ChatMessage = {
      id: `rain-end-${safeRain.id}-${crypto.randomBytes(4).toString('hex')}`,
      userid: 0,
      displayname: 'Pet Rain',
      rank: 3,
      thumbnail: '',
      message: `Pet Rain #${safeRain.id} ended! ${safeRain.items.length} pet${safeRain.items.length === 1 ? '' : 's'} dropped to: ${previewNames}${extraWinners}`,
      timestamp: Date.now(),
    };
    chatHistory.push(endChatMsg);
    if (chatHistory.length > CHAT_HISTORY_LIMIT) {
      chatHistory.splice(0, chatHistory.length - CHAT_HISTORY_LIMIT);
    }
    persistChatHistory();
    emitMatchSocket('chat message', endChatMsg);
  }

  function scheduleRainTimer(rain: StoredRain) {
    if (rain.status !== 'open') return;
    const prev = rainTimers.get(rain.id);
    if (prev) clearTimeout(prev);
    const delay = Math.max(0, rain.endsAt - Date.now());
    const t = setTimeout(() => {
      rainTimers.delete(rain.id);
      void finalizeRain(rain.id);
    }, delay);
    t.unref?.();
    rainTimers.set(rain.id, t);
  }

  app.get('/api/rains', (_req: Request, res: Response) => {
    const openRains = Array.from(rainsStore.values())
      .filter((r) => r.status === 'open')
      .sort((a, b) => b.createdAt - a.createdAt)
      .map(sanitizeRainForClient)
      .filter((r) => !siteStats.minOneElve || r.items.length > 0);
    res.status(200).json({ rains: openRains });
  });

  app.post('/api/rain/join', async (req: Request, res: Response) => {
    const user = getAuthenticatedUserFromRequest(req);
    if (!user) {
      res.status(401).json({ error: 'You must be logged in to join a Pet Rain.' });
      return;
    }
    if (!checkRateLimit(`rain:${user.userId}`)) {
      res.status(429).json({ error: 'Too many requests. Please slow down.' });
      return;
    }

    const rainId = Number(req.body?.rainId);
    if (!Number.isInteger(rainId) || rainId <= 0) {
      res.status(404).json({ error: 'This Pet Rain has ended.' });
      return;
    }

    const outcome = await withLocks([`rain:${rainId}`, `user:${user.userId}`], () => {
      const freshUser = usersStore.get(user.userId);
      if (!freshUser || (freshUser.banned && !isOwnerUser(freshUser.userId))) {
        return { error: 'Account unavailable.', status: 403 as const };
      }
      const rain = rainsStore.get(rainId);
      if (!rain || rain.status !== 'open' || Date.now() >= rain.endsAt) {
        return { error: 'This Pet Rain has ended.', status: 404 as const };
      }
      if (rain.participants.some((p) => p.userId === freshUser.userId)) {
        return { error: 'You already joined this Pet Rain.', status: 400 as const };
      }
      if (rain.requireDeposit3Days) {
        const lastDep = Number(freshUser.lastDepositAt) || 0;
        if (!lastDep || Date.now() - lastDep > RAIN_DEPOSIT_WINDOW_MS) {
          return {
            error: 'You must have deposited (or received pets from an Owner/Co-Owner) in the last 3 days to join this rain.',
            status: 403 as const,
          };
        }
      }

      rain.participants.push({ userId: freshUser.userId, username: freshUser.username });
      rainsStore.set(rain.id, rain);
      persistRains();
      return { rain };
    });

    if ('error' in outcome) {
      res.status(outcome.status ?? 400).json({ error: outcome.error });
      return;
    }

    syncChatRainState(outcome.rain);
    const safeRain = sanitizeRainForClient(outcome.rain);
    emitMatchSocket('update rain joined', {
      rainId: safeRain.id,
      participantsCount: safeRain.participantsCount,
      participantIds: safeRain.participantIds,
    });

    res.status(200).json({
      status: 'ok',
      rain: safeRain,
    });
  });

  // --- Provably Fair Jackpot Game Mode ---
  function clearJackpotTimers() {
    if (jackpotCountdownTimer) {
      clearTimeout(jackpotCountdownTimer);
      jackpotCountdownTimer = null;
    }
    if (jackpotFinalizeTimer) {
      clearTimeout(jackpotFinalizeTimer);
      jackpotFinalizeTimer = null;
    }
  }

  function scheduleJackpotCountdown(round: JackpotRound) {
    if (jackpotCountdownTimer) {
      clearTimeout(jackpotCountdownTimer);
      jackpotCountdownTimer = null;
    }
    if (round.status !== 'countdown' || !round.countdownEndsAt) return;
    const delay = Math.max(0, round.countdownEndsAt - Date.now());
    jackpotCountdownTimer = setTimeout(() => {
      void spinJackpotRound(round.id);
    }, delay);
  }

  async function finalizeJackpotRound(roundId: number) {
    const result = await withLocks(['jackpot'], () => {
      const round = currentJackpotRound;
      if (!round || round.id !== roundId || round.status !== 'spinning') return null;

      const winnerId = round.winnerId || 0;
      const allItems = round.entries.map((e) => e.item);
      const totalPot = round.totalValue;
      const now = Date.now();
      const timeLabel = new Date(now).toISOString().slice(0, 16).replace('T', ' ');

      const { winnerItems, taxedItem } = applyFlipTax(allItems, winnerId);
      if (taxedItem && winnerId > 0) {
        creditTaxToOwner(taxedItem, now);
      }
      const winnerPayoutValue = roundValue(winnerItems.reduce((sum, item) => sum + item.value, 0));

      // Track each player's total wagered in this round
      const wageredByUser = new Map<number, number>();
      for (const e of round.entries) {
        wageredByUser.set(e.userId, (wageredByUser.get(e.userId) || 0) + e.value);
      }

      for (const [uid, wagered] of wageredByUser.entries()) {
        const u = usersStore.get(uid);
        if (!u) continue;
        u.matchesPlayed = (u.matchesPlayed || 0) + 1;
        u.totalWagered = roundValue((u.totalWagered || 0) + wagered);
        if (uid === winnerId) {
          const netGain = roundValue(Math.max(0, winnerPayoutValue - wagered));
          u.wins = (u.wins || 0) + 1;
          u.profit = roundValue((u.profit || 0) + netGain);
          awardItemsToUser(u, winnerItems);
          u.history.unshift({
            timestamp: timeLabel,
            text: `Won Jackpot #${round.id} (${roundValue(winnerPayoutValue)} Val payout, ${allItems.length} entries)`,
          });
        } else {
          u.profit = roundValue((u.profit || 0) - wagered);
          u.history.unshift({
            timestamp: timeLabel,
            text: `Lost Jackpot #${round.id} (-${roundValue(wagered)} Val)`,
          });
        }
        u.history = u.history.slice(0, 50);
        u.updatedAt = now;
        usersStore.set(uid, u);
      }
      persistUsers();

      round.status = 'completed';
      round.completedAt = now;
      siteStats.totalMatches += 1;
      siteStats.totalValueFlipped = roundValue(siteStats.totalValueFlipped + totalPot);
      persistStats();

      jackpotHistory.unshift({ ...round, entries: [...round.entries] });
      if (jackpotHistory.length > JACKPOT_HISTORY_LIMIT) {
        jackpotHistory.splice(JACKPOT_HISTORY_LIMIT);
      }

      const finishedRound = sanitizeJackpotRoundForClient(round);
      recordAudit(
        'match',
        winnerId,
        round.winnerUsername || 'Player',
        `Jackpot #${round.id} won`,
        `${roundValue(totalPot)} Val pot (${(round.winnerChancePct || 0).toFixed(2)}% chance, ticket ${(round.winningTicketPct || 0).toFixed(4)}%)`
      );

      currentJackpotRound = createFreshJackpotRound();
      persistJackpot();
      return {
        finishedRound,
        nextRound: sanitizeJackpotRoundForClient(currentJackpotRound),
        winnerId,
        winnerUsername: round.winnerUsername || 'Player',
        totalPot,
      };
    });

    if (!result) return;
    emitMatchSocket('jackpot completed', {
      round: result.finishedRound,
      nextRound: result.nextRound,
    });
    emitMatchSocket('jackpot state', {
      current: result.nextRound,
      history: jackpotHistory.slice(0, 20).map(sanitizeJackpotRoundForClient),
    });
  }

  async function spinJackpotRound(roundId: number) {
    const spinPayload = await withLocks(['jackpot'], () => {
      const round = currentJackpotRound;
      if (!round || round.id !== roundId || round.status !== 'countdown') return null;
      if (countUniqueJackpotPlayers(round) < 2 || round.totalValue <= 0) {
        round.status = 'open';
        round.countdownEndsAt = null;
        persistJackpot();
        return null;
      }

      recalcJackpotChances(round);
      round.clientSeed = buildJackpotClientSeed(round);
      round.nonce = round.entries.length;
      const hmac = crypto
        .createHmac('sha256', round.serverSeed)
        .update(`${round.clientSeed}:${round.nonce}`)
        .digest('hex');
      const rawInt = parseInt(hmac.slice(0, 13), 16);
      const rollRatio = rawInt / Math.pow(2, 52); // uniform [0, 1)
      const rollValue = rollRatio * round.totalValue;

      let cumulative = 0;
      let winningEntry = round.entries[round.entries.length - 1];
      for (const e of round.entries) {
        cumulative += e.value;
        if (rollValue < cumulative) {
          winningEntry = e;
          break;
        }
      }

      round.status = 'spinning';
      round.spinningStartedAt = Date.now();
      round.winningTicketPct = Number((rollRatio * 100).toFixed(6));
      round.winningRollValue = Number(rollValue.toFixed(4));
      round.winnerId = winningEntry.userId;
      round.winnerUsername = winningEntry.username;
      round.winnerAvatarUrl = winningEntry.avatarUrl;
      round.winnerEntryId = winningEntry.entryId;
      round.winnerChancePct = winningEntry.chancePct;
      persistJackpot();

      return sanitizeJackpotRoundForClient(round);
    });

    if (!spinPayload) {
      if (currentJackpotRound) {
        emitMatchSocket('jackpot state', {
          current: sanitizeJackpotRoundForClient(currentJackpotRound),
          history: jackpotHistory.slice(0, 20).map(sanitizeJackpotRoundForClient),
        });
      }
      return;
    }

    emitMatchSocket('jackpot spinning', {
      round: spinPayload,
      spinDurationMs: JACKPOT_SPIN_DURATION_MS,
    });

    if (jackpotFinalizeTimer) {
      clearTimeout(jackpotFinalizeTimer);
    }
    jackpotFinalizeTimer = setTimeout(() => {
      void finalizeJackpotRound(roundId);
    }, JACKPOT_SPIN_DURATION_MS);
  }

  app.get('/api/jackpot', (_req: Request, res: Response) => {
    if (!currentJackpotRound) {
      currentJackpotRound = createFreshJackpotRound();
      persistJackpot();
    }
    res.status(200).json({
      current: sanitizeJackpotRoundForClient(currentJackpotRound),
      history: jackpotHistory.slice(0, 20).map(sanitizeJackpotRoundForClient),
    });
  });

  app.post('/api/jackpot/join', async (req: Request, res: Response) => {
    const user = getAuthenticatedUserFromRequest(req);
    if (!user) {
      res.status(401).json({ error: 'You must be logged in to join Jackpot.' });
      return;
    }
    if (!checkRateLimit(`jackpot:${user.userId}`, 25)) {
      res.status(429).json({ error: 'Too many requests. Please slow down.' });
      return;
    }

    const itemId = typeof req.body?.itemId === 'string' ? req.body.itemId.trim() : '';
    if (!itemId || itemId.length > 128) {
      res.status(400).json({ error: 'Select a pet to join Jackpot.' });
      return;
    }

    const avatarUrl = await ensureUserAvatar(user);
    const safeAvatar = ALLOWED_AVATAR_HOST_REGEX.test(avatarUrl) ? avatarUrl : '';

    const outcome = await withLocks([`user:${user.userId}`, 'jackpot'], () => {
      const freshUser = usersStore.get(user.userId);
      if (!freshUser || (freshUser.banned && !isOwnerUser(freshUser.userId))) {
        return { error: 'Account unavailable.', status: 403 as const };
      }

      if (!currentJackpotRound) {
        currentJackpotRound = createFreshJackpotRound();
      }
      const round = currentJackpotRound;
      if (round.status !== 'open' && round.status !== 'countdown') {
        return { error: 'Round is spinning right now. Join the next round!', status: 409 as const };
      }

      const escrowedIds = collectEscrowedItemIds();
      const idx = freshUser.inventory.findIndex((i) => i.id === itemId);
      if (idx === -1) {
        return { error: 'That pet is no longer in your inventory.', status: 404 as const };
      }
      if (escrowedIds.has(itemId)) {
        recordAudit('security', freshUser.userId, freshUser.username, 'Blocked escrowed/invalid item in Jackpot', itemId);
        return { error: 'That item is already in use.', status: 409 as const };
      }

      const [rawItem] = freshUser.inventory.splice(idx, 1);
      freshUser.inventory = dedupeInventoryItems(freshUser.inventory);
      const resolvedItem = resolveCatalogItem(rawItem);
      const petValue = Number(resolvedItem.value) || 0;
      if (petValue <= 0) {
        freshUser.inventory.unshift(rawItem);
        freshUser.inventory = dedupeInventoryItems(freshUser.inventory);
        return { error: 'Only pets with value greater than 0 can enter Jackpot.', status: 400 as const };
      }
      if (!isItemVisibleUnderMinElve(resolvedItem)) {
        freshUser.inventory.unshift(rawItem);
        freshUser.inventory = dedupeInventoryItems(freshUser.inventory);
        return { error: 'Min 1 Elve mode is enabled. Items below 1 Elve cannot enter Jackpot.', status: 400 as const };
      }

      const existingEntry = round.entries.find((e) => e.userId === freshUser.userId);
      const color = existingEntry
        ? existingEntry.color
        : JACKPOT_COLORS[countUniqueJackpotPlayers(round) % JACKPOT_COLORS.length];

      const entry: JackpotEntry = {
        entryId: `jp-${round.id}-${crypto.randomBytes(4).toString('hex')}`,
        userId: freshUser.userId,
        username: freshUser.username,
        avatarUrl: safeAvatar,
        item: resolvedItem,
        value: petValue,
        color,
        joinedAt: Date.now(),
        ticketStart: 0,
        ticketEnd: 0,
        chancePct: 0,
      };
      round.entries.push(entry);
      recalcJackpotChances(round);
      round.clientSeed = buildJackpotClientSeed(round);

      let startedCountdown = false;
      if (round.status === 'open' && countUniqueJackpotPlayers(round) >= 2) {
        round.status = 'countdown';
        round.countdownEndsAt = Date.now() + JACKPOT_COUNTDOWN_MS;
        startedCountdown = true;
      }

      const timeLabel = new Date().toISOString().slice(0, 16).replace('T', ' ');
      freshUser.history.unshift({
        timestamp: timeLabel,
        text: `Entered Jackpot #${round.id} (${resolvedItem.name}, ${petValue} Val)`,
      });
      freshUser.history = freshUser.history.slice(0, 50);
      freshUser.updatedAt = Date.now();
      usersStore.set(freshUser.userId, freshUser);
      persistUsers();
      persistJackpot();

      return {
        user: freshUser,
        round,
        startedCountdown,
      };
    });

    if ('error' in outcome) {
      res.status(outcome.status ?? 400).json({ error: outcome.error });
      return;
    }

    if (outcome.startedCountdown) {
      scheduleJackpotCountdown(outcome.round);
    }

    const safeRound = sanitizeJackpotRoundForClient(outcome.round);
    emitMatchSocket('jackpot state', {
      current: safeRound,
      history: jackpotHistory.slice(0, 20).map(sanitizeJackpotRoundForClient),
    });

    res.status(200).json({
      status: 'ok',
      current: safeRound,
      user: sanitizeUser(outcome.user),
    });
  });

  app.post('/api/jackpot/call-bot', async (req: Request, res: Response) => {
    const user = getAuthenticatedUserFromRequest(req);
    if (!user) {
      res.status(401).json({ error: 'You must be logged in to call a bot.' });
      return;
    }
    if (!checkRateLimit(`callbot-jp:${user.userId}`, 20)) {
      res.status(429).json({ error: 'Too many requests. Please slow down.' });
      return;
    }

    const outcome = await withLocks(['jackpot'], () => {
      if (!currentJackpotRound) {
        currentJackpotRound = createFreshJackpotRound();
      }
      const round = currentJackpotRound;
      if (round.status !== 'open' && round.status !== 'countdown') {
        return { error: 'Round is spinning right now. Wait for the next round!', status: 409 as const };
      }

      const existingIds = round.entries.map((e) => e.userId);
      const botId = getNextBotId(existingIds);
      const botNum = Math.abs(botId);
      const botName = botNum === 1 ? 'AdmBot' : `AdmBot #${botNum}`;
      const avgVal = round.entries.length > 0
        ? Math.max(1, roundValue(round.totalValue / round.entries.length))
        : 100;
      const botItem = buildTestBotItem(avgVal, round.entries[0]?.item);
      const petValue = Math.max(1, roundValue(botItem.value));
      const color = JACKPOT_COLORS[countUniqueJackpotPlayers(round) % JACKPOT_COLORS.length];

      const entry: JackpotEntry = {
        entryId: `jp-${round.id}-${crypto.randomBytes(4).toString('hex')}`,
        userId: botId,
        username: botName,
        avatarUrl: '',
        item: botItem,
        value: petValue,
        color,
        joinedAt: Date.now(),
        ticketStart: 0,
        ticketEnd: 0,
        chancePct: 0,
      };
      round.entries.push(entry);
      recalcJackpotChances(round);
      round.clientSeed = buildJackpotClientSeed(round);

      let startedCountdown = false;
      if (round.status === 'open' && countUniqueJackpotPlayers(round) >= 2) {
        round.status = 'countdown';
        round.countdownEndsAt = Date.now() + JACKPOT_COUNTDOWN_MS;
        startedCountdown = true;
      }

      persistJackpot();
      return { round, startedCountdown };
    });

    if ('error' in outcome) {
      res.status(outcome.status ?? 400).json({ error: outcome.error });
      return;
    }
    if (outcome.startedCountdown) {
      scheduleJackpotCountdown(outcome.round);
    }
    const safeRound = sanitizeJackpotRoundForClient(outcome.round);
    emitMatchSocket('jackpot state', {
      current: safeRound,
      history: jackpotHistory.slice(0, 20).map(sanitizeJackpotRoundForClient),
    });
    res.status(200).json({ status: 'ok', current: safeRound });
  });

  // --- Watchable Multi-Player PvP Blackjack Game Mode (2-5 Players) ---
  function clearBlackjackMatchTimer(matchId: number) {
    const existing = blackjackTurnTimers.get(matchId);
    if (existing) {
      clearTimeout(existing);
      blackjackTurnTimers.delete(matchId);
    }
    const existingStart = blackjackStartTimers.get(matchId);
    if (existingStart) {
      clearTimeout(existingStart);
      blackjackStartTimers.delete(matchId);
    }
    const existingBot = blackjackBotTimers.get(matchId);
    if (existingBot) {
      clearTimeout(existingBot);
      blackjackBotTimers.delete(matchId);
    }
  }

  function clearBlackjackTurnOnlyTimer(matchId: number) {
    const existing = blackjackTurnTimers.get(matchId);
    if (existing) {
      clearTimeout(existing);
      blackjackTurnTimers.delete(matchId);
    }
    const existingBot = blackjackBotTimers.get(matchId);
    if (existingBot) {
      clearTimeout(existingBot);
      blackjackBotTimers.delete(matchId);
    }
  }

  function createBlackjackDeckForTable(playerCount: number): PlayingCard[] {
    if (playerCount <= 3) return createShuffledDeck();
    const combined = [...createShuffledDeck(), ...createShuffledDeck()];
    for (let i = combined.length - 1; i > 0; i--) {
      const j = crypto.randomInt(0, i + 1);
      [combined[i], combined[j]] = [combined[j], combined[i]];
    }
    return combined;
  }

  function findNextWaitingSeatIndex(m: BlackjackMatch, startAfterIndex: number): number {
    for (let i = startAfterIndex + 1; i < m.players.length; i++) {
      if (m.players[i].status === 'waiting') return i;
    }
    for (let i = 0; i < m.players.length; i++) {
      if (m.players[i].status === 'waiting') return i;
    }
    return -1;
  }

  function isUserInActiveBlackjack(userId: number): boolean {
    for (const bm of blackjackStore.values()) {
      if (bm.status === 'starting' || bm.status === 'playing') {
        if (bm.players.some((p) => p.userId === userId)) return true;
      }
    }
    return false;
  }

  function settleBlackjackMatchLocked(m: BlackjackMatch) {
    const now = Date.now();
    const timeLabel = new Date(now).toISOString().slice(0, 16).replace('T', ' ');
    const potVal = roundValue(m.players.reduce((sum, p) => sum + (Number(p.value) || 0), 0));
    const allItems: InventoryItem[] = m.players.flatMap((p) => getSeatItems(p));

    const survivors = m.players.filter((p) => p.status !== 'bust');
    let winners: BlackjackPlayerSeat[] = [];
    if (survivors.length === 1) {
      winners = [survivors[0]];
    } else if (survivors.length > 1) {
      let bestBJ = -1;
      let bestScore = -1;
      for (const p of survivors) {
        const isBJ = p.status === 'blackjack' ? 1 : 0;
        if (isBJ > bestBJ || (isBJ === bestBJ && p.score > bestScore)) {
          bestBJ = isBJ;
          bestScore = p.score;
          winners = [p];
        } else if (isBJ === bestBJ && p.score === bestScore) {
          winners.push(p);
        }
      }
    }

    m.status = 'completed';
    m.turn = null;
    m.turnIndex = null;
    m.turnEndsAt = null;
    m.startAt = null;
    m.completedAt = now;

    if (winners.length === 1) {
      const winner = winners[0];
      const allOthersBusted = m.players.length >= 2 && survivors.length === 1;
      m.winnerId = winner.userId;
      m.winnerUsername = winner.username;
      m.resultText = allOthersBusted
        ? `${winner.username} won (opponents busted)!`
        : `${winner.username} won (${winner.status === 'blackjack' ? 'BJ 21' : winner.score})!`;

      const { winnerItems, taxedItem } = applyFlipTax(allItems, winner.userId);
      if (taxedItem && winner.userId > 0) {
        creditTaxToOwner(taxedItem, now);
      }
      const winnerPayoutValue = roundValue(winnerItems.reduce((sum, item) => sum + item.value, 0));

      for (const seat of m.players) {
        const u = usersStore.get(seat.userId);
        if (!u) continue;
        if (seat.userId === winner.userId) {
          const gain = roundValue(Math.max(0, winnerPayoutValue - seat.value));
          awardItemsToUser(u, winnerItems);
          u.wins = (u.wins || 0) + 1;
          u.matchesPlayed = (u.matchesPlayed || 0) + 1;
          u.totalWagered = roundValue((u.totalWagered || 0) + seat.value);
          u.profit = roundValue((u.profit || 0) + gain);
          u.history.unshift({ timestamp: timeLabel, text: `Won Blackjack #${m.id} (+${gain} Val)` });
        } else {
          u.matchesPlayed = (u.matchesPlayed || 0) + 1;
          u.totalWagered = roundValue((u.totalWagered || 0) + seat.value);
          u.profit = roundValue((u.profit || 0) - seat.value);
          u.history.unshift({ timestamp: timeLabel, text: `Lost Blackjack #${m.id} (-${seat.value} Val)` });
        }
        u.history = u.history.slice(0, 50);
        u.updatedAt = now;
        usersStore.set(u.userId, u);
      }
    } else {
      m.winnerId = 0;
      m.winnerUsername = 'Tie';
      m.resultText = survivors.length === 0
        ? 'All busted • Wagers refunded'
        : `Tie (${winners.map((w) => w.username).join(', ')}) • Wagers refunded`;
      for (const seat of m.players) {
        const u = usersStore.get(seat.userId);
        if (!u) continue;
        awardItemsToUser(u, getSeatItems(seat));
        u.history.unshift({ timestamp: timeLabel, text: `Blackjack #${m.id} tie - wagers refunded` });
        u.history = u.history.slice(0, 50);
        u.updatedAt = now;
        usersStore.set(u.userId, u);
      }
    }

    syncLegacyBlackjackFields(m);
    siteStats.totalMatches += 1;
    siteStats.totalValueFlipped = roundValue(siteStats.totalValueFlipped + potVal);
    persistUsers();
    persistStats();
    blackjackStore.set(m.id, m);
    persistBlackjack();
    clearBlackjackMatchTimer(m.id);
    recordAudit('match', m.winnerId || 0, m.winnerUsername || 'Tie', `Blackjack #${m.id} ended`, m.resultText || '');
  }

  function advanceOrSettleBlackjackLocked(m: BlackjackMatch, fromIndex: number) {
    const survivors = m.players.filter((p) => p.status !== 'bust');
    if (survivors.length <= 1) {
      settleBlackjackMatchLocked(m);
      return;
    }
    const nextIdx = findNextWaitingSeatIndex(m, fromIndex);
    if (nextIdx === -1) {
      settleBlackjackMatchLocked(m);
      return;
    }
    m.turnIndex = nextIdx;
    m.players[nextIdx].status = 'playing';
    m.turnEndsAt = Date.now() + BLACKJACK_TURN_MS;
    syncLegacyBlackjackFields(m);
    blackjackStore.set(m.id, m);
    persistBlackjack();
  }

  function scheduleBlackjackTurnTimer(m: BlackjackMatch) {
    clearBlackjackTurnOnlyTimer(m.id);
    if (m.status !== 'playing' || m.turnIndex === null || !m.turnEndsAt) return;
    const activeSeat = m.players[m.turnIndex];
    if (activeSeat && activeSeat.userId < 0) {
      const bt = setTimeout(() => {
        void performBlackjackBotStep(m.id);
      }, 900);
      blackjackBotTimers.set(m.id, bt);
    }
    const delay = Math.max(0, m.turnEndsAt - Date.now());
    const t = setTimeout(() => {
      void autoStandBlackjack(m.id);
    }, delay);
    blackjackTurnTimers.set(m.id, t);
  }

  async function performBlackjackBotStep(matchId: number) {
    const preview = blackjackStore.get(matchId);
    if (!preview || preview.status !== 'playing' || preview.turnIndex === null) return;
    const previewSeat = preview.players[preview.turnIndex];
    if (!previewSeat || previewSeat.userId >= 0) return;

    const lockKeys = [`bj:${matchId}`, ...preview.players.filter((p) => p.userId > 0).map((p) => `user:${p.userId}`)];
    const updated = await withLocks(lockKeys, () => {
      const m = blackjackStore.get(matchId);
      if (!m || m.status !== 'playing' || m.turnIndex === null) return null;
      const idx = m.turnIndex;
      const seat = m.players[idx];
      if (!seat || seat.userId >= 0) return null;

      if (seat.hand.length === 0) {
        const c1 = m.deck.pop();
        const c2 = m.deck.pop();
        if (c1) seat.hand.push(c1);
        if (c2) seat.hand.push(c2);
        seat.score = calcBlackjackScore(seat.hand);
        if (seat.score === 21) {
          seat.status = 'blackjack';
          advanceOrSettleBlackjackLocked(m, idx);
        } else {
          seat.status = 'playing';
          m.turnEndsAt = Date.now() + BLACKJACK_TURN_MS;
          syncLegacyBlackjackFields(m);
          blackjackStore.set(m.id, m);
          persistBlackjack();
        }
      } else if (seat.score < 17) {
        const card = m.deck.pop();
        if (card) seat.hand.push(card);
        seat.score = calcBlackjackScore(seat.hand);
        if (seat.score > 21) {
          seat.status = 'bust';
          advanceOrSettleBlackjackLocked(m, idx);
        } else if (seat.score === 21) {
          seat.status = 'stand';
          advanceOrSettleBlackjackLocked(m, idx);
        } else {
          m.turnEndsAt = Date.now() + BLACKJACK_TURN_MS;
          syncLegacyBlackjackFields(m);
          blackjackStore.set(m.id, m);
          persistBlackjack();
        }
      } else {
        seat.status = 'stand';
        advanceOrSettleBlackjackLocked(m, idx);
      }
      return m;
    });

    if (!updated) return;
    if (updated.status === 'playing') {
      scheduleBlackjackTurnTimer(updated);
    }
    emitMatchSocket('blackjack update', { match: sanitizeBlackjackForClient(updated) });
  }

  function scheduleBlackjackStartTimer(m: BlackjackMatch) {
    const existing = blackjackStartTimers.get(m.id);
    if (existing) {
      clearTimeout(existing);
      blackjackStartTimers.delete(m.id);
    }
    if (m.status !== 'starting' || !m.startAt) return;
    const delay = Math.max(0, m.startAt - Date.now());
    const t = setTimeout(() => {
      void beginBlackjackRound(m.id);
    }, delay);
    blackjackStartTimers.set(m.id, t);
  }

  async function beginBlackjackRound(matchId: number) {
    const preview = blackjackStore.get(matchId);
    if (!preview || preview.status !== 'starting') return;
    const lockKeys = [`bj:${matchId}`, ...preview.players.filter((p) => p.userId > 0).map((p) => `user:${p.userId}`)];

    const updated = await withLocks(lockKeys, () => {
      const m = blackjackStore.get(matchId);
      if (!m || m.status !== 'starting') return null;
      const existingStart = blackjackStartTimers.get(m.id);
      if (existingStart) {
        clearTimeout(existingStart);
        blackjackStartTimers.delete(m.id);
      }
      m.deck = createBlackjackDeckForTable(m.players.length);
      for (const seat of m.players) {
        seat.hand = [];
        seat.score = 0;
        seat.status = 'waiting';
      }
      m.status = 'playing';
      m.startedAt = Date.now();
      m.startAt = null;
      m.turnIndex = 0;
      if (m.players[0]) m.players[0].status = 'playing';
      m.turnEndsAt = Date.now() + BLACKJACK_TURN_MS;
      syncLegacyBlackjackFields(m);
      blackjackStore.set(m.id, m);
      persistBlackjack();
      return m;
    });

    if (!updated) return;
    scheduleBlackjackTurnTimer(updated);
    emitMatchSocket('blackjack update', { match: sanitizeBlackjackForClient(updated) });
  }

  async function autoStandBlackjack(matchId: number) {
    const preview = blackjackStore.get(matchId);
    if (!preview || preview.status !== 'playing' || preview.turnIndex === null) return;
    const lockKeys = [`bj:${matchId}`, ...preview.players.filter((p) => p.userId > 0).map((p) => `user:${p.userId}`)];

    const updated = await withLocks(lockKeys, () => {
      const m = blackjackStore.get(matchId);
      if (!m || m.status !== 'playing' || m.turnIndex === null) return null;
      const idx = m.turnIndex;
      const seat = m.players[idx];
      if (!seat) {
        settleBlackjackMatchLocked(m);
        return m;
      }
      if (seat.hand.length === 0) {
        const c1 = m.deck.pop();
        const c2 = m.deck.pop();
        if (c1) seat.hand.push(c1);
        if (c2) seat.hand.push(c2);
        seat.score = calcBlackjackScore(seat.hand);
        seat.status = seat.score === 21 ? 'blackjack' : 'stand';
      } else if (seat.status === 'playing') {
        seat.status = 'stand';
      }
      advanceOrSettleBlackjackLocked(m, idx);
      return m;
    });

    if (!updated) return;
    if (updated.status === 'playing') {
      scheduleBlackjackTurnTimer(updated);
    }
    emitMatchSocket('blackjack update', { match: sanitizeBlackjackForClient(updated) });
  }

  app.get('/api/blackjack', (_req: Request, res: Response) => {
    res.status(200).json({ matches: listBlackjackForClient() });
  });

  app.post('/api/blackjack/create', async (req: Request, res: Response) => {
    const user = getAuthenticatedUserFromRequest(req);
    if (!user) {
      res.status(401).json({ error: 'You must be logged in to post a Blackjack match.' });
      return;
    }
    if (!checkRateLimit(`bj:${user.userId}`, 25)) {
      res.status(429).json({ error: 'Too many requests. Please slow down.' });
      return;
    }
    const rawItemIds = Array.isArray(req.body?.itemIds)
      ? req.body.itemIds
      : typeof req.body?.itemId === 'string' && req.body.itemId.trim()
        ? [req.body.itemId.trim()]
        : [];
    if (rawItemIds.length > 500) {
      res.status(400).json({ error: 'Too many pets selected at once.' });
      return;
    }
    if (rawItemIds.length === 0) {
      res.status(400).json({ error: 'Select at least 1 pet to post.' });
      return;
    }
    const requestedIds = new Set<string>();
    for (const rawId of rawItemIds) {
      if (typeof rawId !== 'string' || !rawId.trim() || rawId.trim().length > 128) {
        res.status(400).json({ error: 'Invalid pet selection.' });
        return;
      }
      requestedIds.add(rawId.trim());
    }
    if (requestedIds.size !== rawItemIds.length) {
      res.status(400).json({ error: 'Duplicate pet in selection.' });
      return;
    }
    const avatarUrl = await ensureUserAvatar(user);
    const safeAvatar = ALLOWED_AVATAR_HOST_REGEX.test(avatarUrl) ? avatarUrl : '';

    const outcome = await withLocks([`user:${user.userId}`], () => {
      const freshUser = usersStore.get(user.userId);
      if (!freshUser || (freshUser.banned && !isOwnerUser(freshUser.userId))) {
        return { error: 'Account unavailable.', status: 403 as const };
      }
      if (isUserInActiveBlackjack(freshUser.userId)) {
        return { error: 'Finish your current Blackjack match first.', status: 409 as const };
      }
      const escrowedIds = collectEscrowedItemIds();
      const selectedItems: InventoryItem[] = [];
      const remainingItems: InventoryItem[] = [];
      for (const invItem of dedupeInventoryItems(freshUser.inventory)) {
        if (requestedIds.has(invItem.id)) {
          if (escrowedIds.has(invItem.id)) {
            recordAudit('security', freshUser.userId, freshUser.username, 'Blocked escrowed/invalid item in Blackjack create', invItem.id);
            return { error: 'One or more selected items are already in use.', status: 409 as const };
          }
          selectedItems.push(resolveCatalogItem(invItem));
        } else {
          remainingItems.push(invItem);
        }
      }
      if (selectedItems.length !== requestedIds.size) {
        return { error: 'One or more selected pets are no longer in your inventory.', status: 400 as const };
      }
      if (selectedItems.some((item) => !isItemVisibleUnderMinElve(item))) {
        return { error: 'Min 1 Elve mode is enabled. Items below 1 Elve cannot be wagered.', status: 400 as const };
      }
      const val = roundValue(selectedItems.reduce((sum, item) => sum + Math.max(0, roundValue(item.value)), 0));
      if (val < 1) {
        return { error: 'Total wager value must be at least 1.', status: 400 as const };
      }
      freshUser.inventory = remainingItems;
      const { minJoinValue, maxJoinValue } = computeFairJoinRange(val);
      const hostSeat: BlackjackPlayerSeat = {
        userId: freshUser.userId,
        username: freshUser.username,
        avatarUrl: safeAvatar,
        item: selectedItems[0],
        items: selectedItems,
        value: val,
        hand: [],
        score: 0,
        status: 'waiting',
        isHost: true,
      };
      const match: BlackjackMatch = {
        id: nextBlackjackId++,
        status: 'open',
        maxPlayers: BLACKJACK_MAX_PLAYERS,
        minJoinValue,
        maxJoinValue,
        players: [hostSeat],
        hostId: freshUser.userId,
        hostUsername: freshUser.username,
        hostAvatarUrl: safeAvatar,
        hostItem: selectedItems[0],
        hostValue: val,
        deck: [],
        hostHand: [],
        hostScore: 0,
        hostStatus: 'waiting',
        joinerHand: [],
        joinerScore: 0,
        joinerStatus: 'waiting',
        turn: null,
        turnIndex: null,
        turnEndsAt: null,
        startAt: null,
        createdAt: Date.now(),
      };
      blackjackStore.set(match.id, match);
      freshUser.updatedAt = Date.now();
      usersStore.set(freshUser.userId, freshUser);
      persistUsers();
      persistBlackjack();
      return { match, user: freshUser };
    });

    if ('error' in outcome) {
      res.status(outcome.status ?? 400).json({ error: outcome.error });
      return;
    }
    const safeMatch = sanitizeBlackjackForClient(outcome.match);
    emitMatchSocket('blackjack update', { match: safeMatch });
    res.status(200).json({ status: 'ok', match: safeMatch, user: sanitizeUser(outcome.user) });
  });

  app.post('/api/blackjack/cancel', async (req: Request, res: Response) => {
    const user = getAuthenticatedUserFromRequest(req);
    if (!user) {
      res.status(401).json({ error: 'You must be logged in.' });
      return;
    }
    const matchId = Number(req.body?.matchId);
    if (!Number.isInteger(matchId) || matchId <= 0) {
      res.status(400).json({ error: 'Invalid match.' });
      return;
    }
    const preview = blackjackStore.get(matchId);
    if (!preview || preview.status !== 'open') {
      res.status(400).json({ error: 'Match can no longer be cancelled.' });
      return;
    }
    const lockKeys = [`bj:${matchId}`, `user:${user.userId}`, ...preview.players.filter((p) => p.userId > 0).map((p) => `user:${p.userId}`)];
    const outcome = await withLocks(lockKeys, () => {
      const m = blackjackStore.get(matchId);
      if (!m || m.status !== 'open') {
        return { error: 'Match can no longer be cancelled.', status: 400 as const };
      }
      if (m.hostId !== user.userId) {
        return { error: 'Only the host can cancel this match.', status: 403 as const };
      }
      const now = Date.now();
      m.status = 'cancelled';
      m.completedAt = now;
      clearBlackjackMatchTimer(m.id);
      for (const seat of m.players) {
        const seatUser = usersStore.get(seat.userId);
        if (seatUser) {
          awardItemsToUser(seatUser, getSeatItems(seat));
          seatUser.updatedAt = now;
          usersStore.set(seatUser.userId, seatUser);
        }
      }
      blackjackStore.set(m.id, m);
      persistUsers();
      persistBlackjack();
      const freshUser = usersStore.get(user.userId);
      if (!freshUser) {
        return { error: 'Account unavailable.', status: 403 as const };
      }
      return { match: m, user: freshUser };
    });

    if ('error' in outcome) {
      res.status(outcome.status ?? 400).json({ error: outcome.error });
      return;
    }
    emitMatchSocket('blackjack update', { match: sanitizeBlackjackForClient(outcome.match) });
    res.status(200).json({ status: 'ok', user: sanitizeUser(outcome.user) });
  });

  app.post('/api/blackjack/join', async (req: Request, res: Response) => {
    const user = getAuthenticatedUserFromRequest(req);
    if (!user) {
      res.status(401).json({ error: 'You must be logged in to join.' });
      return;
    }
    const matchId = Number(req.body?.matchId);
    const rawItemIds = Array.isArray(req.body?.itemIds)
      ? req.body.itemIds
      : typeof req.body?.itemId === 'string' && req.body.itemId.trim()
        ? [req.body.itemId.trim()]
        : [];
    if (!Number.isInteger(matchId) || matchId <= 0 || rawItemIds.length > 500 || rawItemIds.length === 0) {
      res.status(400).json({ error: 'Select pets to join.' });
      return;
    }
    const requestedIds = new Set<string>();
    for (const rawId of rawItemIds) {
      if (typeof rawId !== 'string' || !rawId.trim() || rawId.trim().length > 128) {
        res.status(400).json({ error: 'Invalid pet selection.' });
        return;
      }
      requestedIds.add(rawId.trim());
    }
    if (requestedIds.size !== rawItemIds.length) {
      res.status(400).json({ error: 'Duplicate pet in selection.' });
      return;
    }
    const preview = blackjackStore.get(matchId);
    if (!preview || preview.status !== 'open') {
      res.status(404).json({ error: 'This match is no longer open.' });
      return;
    }
    const avatarUrl = await ensureUserAvatar(user);
    const safeAvatar = ALLOWED_AVATAR_HOST_REGEX.test(avatarUrl) ? avatarUrl : '';
    const lockKeys = [`bj:${matchId}`, `user:${user.userId}`, ...preview.players.filter((p) => p.userId > 0).map((p) => `user:${p.userId}`)];

    const outcome = await withLocks(lockKeys, () => {
      const m = blackjackStore.get(matchId);
      if (!m || m.status !== 'open') {
        return { error: 'This match is no longer open.', status: 404 as const };
      }
      if (m.players.some((p) => p.userId === user.userId)) {
        return { error: 'You are already seated in this Blackjack table.', status: 400 as const };
      }
      if (m.players.length >= BLACKJACK_MAX_PLAYERS) {
        return { error: 'This Blackjack table is already full.', status: 409 as const };
      }
      const freshUser = usersStore.get(user.userId);
      if (!freshUser || (freshUser.banned && !isOwnerUser(freshUser.userId))) {
        return { error: 'Account unavailable.', status: 403 as const };
      }
      if (isUserInActiveBlackjack(freshUser.userId)) {
        return { error: 'Finish your current Blackjack match first.', status: 409 as const };
      }
      const escrowedIds = collectEscrowedItemIds();
      const selectedItems: InventoryItem[] = [];
      const remainingItems: InventoryItem[] = [];
      for (const invItem of dedupeInventoryItems(freshUser.inventory)) {
        if (requestedIds.has(invItem.id)) {
          if (escrowedIds.has(invItem.id)) {
            recordAudit('security', freshUser.userId, freshUser.username, 'Blocked escrowed/invalid item in Blackjack join', invItem.id);
            return { error: 'One or more selected items are already in use.', status: 409 as const };
          }
          selectedItems.push(resolveCatalogItem(invItem));
        } else {
          remainingItems.push(invItem);
        }
      }
      if (selectedItems.length !== requestedIds.size) {
        return { error: 'One or more selected pets are no longer in your inventory.', status: 400 as const };
      }
      if (selectedItems.some((item) => !isItemVisibleUnderMinElve(item))) {
        return { error: 'Min 1 Elve mode is enabled. Items below 1 Elve cannot be wagered.', status: 400 as const };
      }
      const val = roundValue(selectedItems.reduce((sum, item) => sum + Math.max(0, roundValue(item.value)), 0));
      const { minJoinValue, maxJoinValue } = computeFairJoinRange(m.hostValue);
      m.minJoinValue = minJoinValue;
      m.maxJoinValue = maxJoinValue;
      if (val < minJoinValue || val > maxJoinValue) {
        return {
          error: `Total wager value (${val}) must be between ${minJoinValue} and ${maxJoinValue} Val.`,
          status: 400 as const,
        };
      }
      freshUser.inventory = remainingItems;

      const newSeat: BlackjackPlayerSeat = {
        userId: freshUser.userId,
        username: freshUser.username,
        avatarUrl: safeAvatar,
        item: selectedItems[0],
        items: selectedItems,
        value: val,
        hand: [],
        score: 0,
        status: 'waiting',
        isHost: false,
      };
      m.players.push(newSeat);
      syncLegacyBlackjackFields(m);

      freshUser.updatedAt = Date.now();
      usersStore.set(freshUser.userId, freshUser);

      if (m.players.length >= m.maxPlayers) {
        m.status = 'starting';
        m.startAt = Date.now() + BLACKJACK_START_DELAY_MS;
        m.turnIndex = null;
        m.turn = null;
        m.turnEndsAt = null;
      }

      blackjackStore.set(m.id, m);
      persistUsers();
      persistBlackjack();
      return { match: m, user: freshUser };
    });

    if ('error' in outcome) {
      res.status(outcome.status ?? 400).json({ error: outcome.error });
      return;
    }
    if (outcome.match.status === 'starting') {
      scheduleBlackjackStartTimer(outcome.match);
    }
    const safeMatch = sanitizeBlackjackForClient(outcome.match);
    emitMatchSocket('blackjack update', { match: safeMatch });
    res.status(200).json({ status: 'ok', match: safeMatch, user: sanitizeUser(outcome.user) });
  });

  app.post('/api/blackjack/action', async (req: Request, res: Response) => {
    const user = getAuthenticatedUserFromRequest(req);
    if (!user) {
      res.status(401).json({ error: 'You must be logged in.' });
      return;
    }
    const matchId = Number(req.body?.matchId);
    const rawAction = req.body?.action;
    const action =
      rawAction === 'draw' ? 'draw' : rawAction === 'hit' ? 'hit' : rawAction === 'stand' ? 'stand' : '';
    if (!Number.isInteger(matchId) || matchId <= 0 || !action) {
      res.status(400).json({ error: 'Invalid action.' });
      return;
    }
    const preview = blackjackStore.get(matchId);
    if (!preview || preview.status !== 'playing') {
      res.status(400).json({ error: 'Match is not active.' });
      return;
    }
    const lockKeys = [`bj:${matchId}`, ...preview.players.filter((p) => p.userId > 0).map((p) => `user:${p.userId}`)];

    const outcome = await withLocks(lockKeys, () => {
      const m = blackjackStore.get(matchId);
      if (!m || m.status !== 'playing' || m.turnIndex === null) {
        return { error: 'Match is not active.', status: 400 as const };
      }
      const idx = m.turnIndex;
      const seat = m.players[idx];
      if (!seat || seat.userId !== user.userId) {
        return { error: 'Wait for your turn.', status: 403 as const };
      }

      if (action === 'draw') {
        if (seat.hand.length > 0) {
          return { error: 'Start cards already pulled.', status: 400 as const };
        }
        const c1 = m.deck.pop();
        const c2 = m.deck.pop();
        if (c1) seat.hand.push(c1);
        if (c2) seat.hand.push(c2);
        seat.score = calcBlackjackScore(seat.hand);
        if (seat.score === 21) {
          seat.status = 'blackjack';
          advanceOrSettleBlackjackLocked(m, idx);
        } else {
          seat.status = 'playing';
          m.turnEndsAt = Date.now() + BLACKJACK_TURN_MS;
          syncLegacyBlackjackFields(m);
          blackjackStore.set(m.id, m);
          persistBlackjack();
        }
      } else if (action === 'hit') {
        if (seat.hand.length === 0) {
          return { error: 'Pull your start cards first.', status: 400 as const };
        }
        const card = m.deck.pop();
        if (card) seat.hand.push(card);
        seat.score = calcBlackjackScore(seat.hand);
        if (seat.score > 21) {
          seat.status = 'bust';
          advanceOrSettleBlackjackLocked(m, idx);
        } else if (seat.score === 21) {
          seat.status = 'stand';
          advanceOrSettleBlackjackLocked(m, idx);
        } else {
          m.turnEndsAt = Date.now() + BLACKJACK_TURN_MS;
          syncLegacyBlackjackFields(m);
          blackjackStore.set(m.id, m);
          persistBlackjack();
        }
      } else {
        if (seat.hand.length === 0) {
          return { error: 'Pull your start cards first.', status: 400 as const };
        }
        seat.status = 'stand';
        advanceOrSettleBlackjackLocked(m, idx);
      }

      return { match: m };
    });

    if ('error' in outcome) {
      res.status(outcome.status ?? 400).json({ error: outcome.error });
      return;
    }
    if (outcome.match.status === 'playing') {
      scheduleBlackjackTurnTimer(outcome.match);
    }
    const safeMatch = sanitizeBlackjackForClient(outcome.match);
    emitMatchSocket('blackjack update', { match: safeMatch });
    res.status(200).json({ status: 'ok', match: safeMatch });
  });

  app.post('/api/blackjack/call-bot', async (req: Request, res: Response) => {
    const user = getAuthenticatedUserFromRequest(req);
    if (!user) {
      res.status(401).json({ error: 'You must be logged in.' });
      return;
    }
    if (!checkRateLimit(`callbot-bj:${user.userId}`, 20)) {
      res.status(429).json({ error: 'Too many requests. Please slow down.' });
      return;
    }
    const matchId = Number(req.body?.matchId);
    if (!Number.isInteger(matchId) || matchId <= 0) {
      res.status(400).json({ error: 'Invalid match.' });
      return;
    }
    const preview = blackjackStore.get(matchId);
    if (!preview || preview.status !== 'open') {
      res.status(404).json({ error: 'This match is no longer open.' });
      return;
    }
    if (preview.hostId !== user.userId && !hasAdminPanelAccess(user.userId)) {
      res.status(403).json({ error: 'Only the host or an owner can call a bot.' });
      return;
    }

    const lockKeys = [`bj:${matchId}`, ...preview.players.filter((p) => p.userId > 0).map((p) => `user:${p.userId}`)];
    const outcome = await withLocks(lockKeys, () => {
      const m = blackjackStore.get(matchId);
      if (!m || m.status !== 'open') {
        return { error: 'This match is no longer open.', status: 404 as const };
      }
      if (m.hostId !== user.userId && !hasAdminPanelAccess(user.userId)) {
        return { error: 'Only the host or an owner can call a bot.', status: 403 as const };
      }
      if (m.players.length >= m.maxPlayers) {
        return { error: 'This Blackjack table is already full.', status: 409 as const };
      }

      const botId = getNextBotId(m.players.map((p) => p.userId));
      const botNum = Math.abs(botId);
      const botName = botNum === 1 ? 'AdmBot' : `AdmBot #${botNum}`;
      const botTargetVal = Math.max(
        m.minJoinValue,
        Math.min(m.maxJoinValue, Math.max(1, roundValue(m.hostValue)))
      );
      const botItem = buildTestBotItem(botTargetVal, m.hostItem);
      const val = roundValue(Number(botItem.value) || 0);

      const newSeat: BlackjackPlayerSeat = {
        userId: botId,
        username: botName,
        avatarUrl: '',
        item: botItem,
        items: [botItem],
        value: val,
        hand: [],
        score: 0,
        status: 'waiting',
        isHost: false,
      };
      m.players.push(newSeat);
      syncLegacyBlackjackFields(m);

      if (m.players.length >= m.maxPlayers) {
        m.status = 'starting';
        m.startAt = Date.now() + BLACKJACK_START_DELAY_MS;
        m.turnIndex = null;
        m.turn = null;
        m.turnEndsAt = null;
      }

      blackjackStore.set(m.id, m);
      persistBlackjack();
      return { match: m };
    });

    if ('error' in outcome) {
      res.status(outcome.status ?? 400).json({ error: outcome.error });
      return;
    }
    if (outcome.match.status === 'starting') {
      scheduleBlackjackStartTimer(outcome.match);
    }
    const safeMatch = sanitizeBlackjackForClient(outcome.match);
    emitMatchSocket('blackjack update', { match: safeMatch });
    res.status(200).json({ status: 'ok', match: safeMatch });
  });

  // --- Watchable 1v1 PvP Rock Paper Scissors Game Mode (Best of 3 / First to 2) ---
  function clearRpsMatchTimers(matchId: number) {
    const rt = rpsRoundTimers.get(matchId);
    if (rt) {
      clearTimeout(rt);
      rpsRoundTimers.delete(matchId);
    }
    const rev = rpsRevealTimers.get(matchId);
    if (rev) {
      clearTimeout(rev);
      rpsRevealTimers.delete(matchId);
    }
    const bt = rpsBotTimers.get(matchId);
    if (bt) {
      clearTimeout(bt);
      rpsBotTimers.delete(matchId);
    }
  }

  function randomRpsMove(): RpsMove {
    const choices: RpsMove[] = ['rock', 'paper', 'scissors'];
    return choices[crypto.randomInt(3)];
  }

  function resolveRpsRoundOutcome(hostMove: RpsMove, joinerMove: RpsMove): 'host' | 'joiner' | 'tie' {
    if (hostMove === joinerMove) return 'tie';
    if (
      (hostMove === 'rock' && joinerMove === 'scissors') ||
      (hostMove === 'paper' && joinerMove === 'rock') ||
      (hostMove === 'scissors' && joinerMove === 'paper')
    ) {
      return 'host';
    }
    return 'joiner';
  }

  function isUserInActiveRps(userId: number): boolean {
    for (const r of rpsStore.values()) {
      if (r.status === 'choosing' || r.status === 'revealing') {
        if (r.players.some((p) => p.userId === userId)) return true;
      }
    }
    return false;
  }

  function settleRpsMatchLocked(m: RpsMatch) {
    const now = Date.now();
    const timeLabel = new Date(now).toISOString().slice(0, 16).replace('T', ' ');
    const potVal = roundValue(m.players.reduce((sum, p) => sum + (Number(p.value) || 0), 0));
    const allItems: InventoryItem[] = m.players.flatMap((p) => getRpsSeatItems(p));
    const winnerSeat = m.hostWins >= RPS_TARGET_WINS ? m.players[0] : m.players[1];

    m.status = 'completed';
    m.roundEndsAt = null;
    m.revealEndsAt = null;
    m.completedAt = now;

    if (winnerSeat) {
      m.winnerId = winnerSeat.userId;
      m.winnerUsername = winnerSeat.username;
      m.resultText = `${winnerSeat.username} won ${m.hostWins} - ${m.joinerWins}!`;

      const { winnerItems, taxedItem } = applyFlipTax(allItems, winnerSeat.userId);
      if (taxedItem && winnerSeat.userId > 0) {
        creditTaxToOwner(taxedItem, now);
      }
      const winnerPayoutValue = roundValue(winnerItems.reduce((sum, item) => sum + item.value, 0));

      for (const seat of m.players) {
        const u = usersStore.get(seat.userId);
        if (!u) continue;
        if (seat.userId === winnerSeat.userId) {
          const gain = roundValue(Math.max(0, winnerPayoutValue - seat.value));
          awardItemsToUser(u, winnerItems);
          u.wins = (u.wins || 0) + 1;
          u.matchesPlayed = (u.matchesPlayed || 0) + 1;
          u.totalWagered = roundValue((u.totalWagered || 0) + seat.value);
          u.profit = roundValue((u.profit || 0) + gain);
          u.history.unshift({ timestamp: timeLabel, text: `Won RPS #${m.id} (+${gain} Val)` });
        } else {
          u.matchesPlayed = (u.matchesPlayed || 0) + 1;
          u.totalWagered = roundValue((u.totalWagered || 0) + seat.value);
          u.profit = roundValue((u.profit || 0) - seat.value);
          u.history.unshift({ timestamp: timeLabel, text: `Lost RPS #${m.id} (-${seat.value} Val)` });
        }
        u.history = u.history.slice(0, 50);
        u.updatedAt = now;
        usersStore.set(u.userId, u);
      }
    }

    siteStats.totalMatches += 1;
    siteStats.totalValueFlipped = roundValue(siteStats.totalValueFlipped + potVal);
    persistUsers();
    persistStats();
    rpsStore.set(m.id, m);
    persistRps();
    clearRpsMatchTimers(m.id);
    recordAudit('match', m.winnerId || 0, m.winnerUsername || 'RPS', `RPS #${m.id} ended`, m.resultText || '');
  }

  function resolveRpsRoundLocked(m: RpsMatch) {
    const hostMove = m.hostMove || randomRpsMove();
    const joinerMove = m.joinerMove || randomRpsMove();
    m.hostMove = hostMove;
    m.joinerMove = joinerMove;

    const winner = resolveRpsRoundOutcome(hostMove, joinerMove);
    if (winner === 'host') m.hostWins += 1;
    else if (winner === 'joiner') m.joinerWins += 1;

    m.lastRoundWinner = winner;
    m.roundHistory = [
      ...(Array.isArray(m.roundHistory) ? m.roundHistory : []),
      { round: m.currentRound, hostMove, joinerMove, winner },
    ].slice(-15);

    m.status = 'revealing';
    m.roundEndsAt = null;
    m.revealEndsAt = Date.now() + RPS_REVEAL_MS;
    clearRpsMatchTimers(m.id);
    rpsStore.set(m.id, m);
    persistRps();
  }

  function scheduleRpsRoundTimer(m: RpsMatch) {
    const rt = rpsRoundTimers.get(m.id);
    if (rt) {
      clearTimeout(rt);
      rpsRoundTimers.delete(m.id);
    }
    const bt = rpsBotTimers.get(m.id);
    if (bt) {
      clearTimeout(bt);
      rpsBotTimers.delete(m.id);
    }
    if (m.status !== 'choosing' || !m.roundEndsAt) return;

    const joinerSeat = m.players[1];
    if (joinerSeat && joinerSeat.userId < 0 && !m.joinerMove) {
      const botDelay = crypto.randomInt(650, 1550);
      const bTimer = setTimeout(() => {
        void performRpsBotMove(m.id);
      }, botDelay);
      rpsBotTimers.set(m.id, bTimer);
    }

    const delay = Math.max(0, m.roundEndsAt - Date.now());
    const timer = setTimeout(() => {
      void forceResolveRpsRound(m.id);
    }, delay);
    rpsRoundTimers.set(m.id, timer);
  }

  function scheduleRpsRevealTimer(m: RpsMatch) {
    const rev = rpsRevealTimers.get(m.id);
    if (rev) {
      clearTimeout(rev);
      rpsRevealTimers.delete(m.id);
    }
    if (m.status !== 'revealing' || !m.revealEndsAt) return;
    const delay = Math.max(0, m.revealEndsAt - Date.now());
    const timer = setTimeout(() => {
      void advanceAfterRpsReveal(m.id);
    }, delay);
    rpsRevealTimers.set(m.id, timer);
  }

  async function performRpsBotMove(matchId: number) {
    const preview = rpsStore.get(matchId);
    if (!preview || preview.status !== 'choosing') return;
    const lockKeys = [`rps:${matchId}`, ...preview.players.filter((p) => p.userId > 0).map((p) => `user:${p.userId}`)];
    const updated = await withLocks(lockKeys, () => {
      const m = rpsStore.get(matchId);
      if (!m || m.status !== 'choosing' || m.joinerMove) return null;
      const joinerSeat = m.players[1];
      if (!joinerSeat || joinerSeat.userId >= 0) return null;
      m.joinerMove = randomRpsMove();
      if (m.hostMove && m.joinerMove) {
        resolveRpsRoundLocked(m);
      } else {
        rpsStore.set(m.id, m);
        persistRps();
      }
      return m;
    });
    if (!updated) return;
    if (updated.status === 'revealing') {
      scheduleRpsRevealTimer(updated);
    }
    emitMatchSocket('rps update', { match: sanitizeRpsForClient(updated) });
  }

  async function forceResolveRpsRound(matchId: number) {
    const preview = rpsStore.get(matchId);
    if (!preview || preview.status !== 'choosing') return;
    const lockKeys = [`rps:${matchId}`, ...preview.players.filter((p) => p.userId > 0).map((p) => `user:${p.userId}`)];
    const updated = await withLocks(lockKeys, () => {
      const m = rpsStore.get(matchId);
      if (!m || m.status !== 'choosing') return null;
      resolveRpsRoundLocked(m);
      return m;
    });
    if (!updated) return;
    scheduleRpsRevealTimer(updated);
    emitMatchSocket('rps update', { match: sanitizeRpsForClient(updated) });
  }

  async function advanceAfterRpsReveal(matchId: number) {
    const preview = rpsStore.get(matchId);
    if (!preview || preview.status !== 'revealing') return;
    const lockKeys = [`rps:${matchId}`, ...preview.players.filter((p) => p.userId > 0).map((p) => `user:${p.userId}`)];
    const outcome = await withLocks(lockKeys, () => {
      const m = rpsStore.get(matchId);
      if (!m || m.status !== 'revealing') return null;
      if (m.hostWins >= RPS_TARGET_WINS || m.joinerWins >= RPS_TARGET_WINS) {
        settleRpsMatchLocked(m);
        const updatedUsers: StoredUser[] = [];
        for (const p of m.players) {
          if (p.userId > 0) {
            const u = usersStore.get(p.userId);
            if (u) updatedUsers.push(u);
          }
        }
        return { match: m, updatedUsers };
      }
      m.status = 'choosing';
      m.currentRound += 1;
      m.hostMove = null;
      m.joinerMove = null;
      m.lastRoundWinner = null;
      m.revealEndsAt = null;
      m.roundEndsAt = Date.now() + RPS_ROUND_TIMEOUT_MS;
      rpsStore.set(m.id, m);
      persistRps();
      return { match: m, updatedUsers: [] as StoredUser[] };
    });
    if (!outcome) return;
    if (outcome.match.status === 'choosing') {
      scheduleRpsRoundTimer(outcome.match);
    } else if (outcome.match.status === 'completed') {
      for (const u of outcome.updatedUsers) {
        emitUserSocket(u.userId, 'inventory updated', { user: sanitizeUser(u) });
      }
    }
    emitMatchSocket('rps update', { match: sanitizeRpsForClient(outcome.match) });
  }

  app.get('/api/rps', (req: Request, res: Response) => {
    const viewer = getAuthenticatedUserFromRequest(req);
    res.status(200).json({ matches: listRpsForClient(viewer?.userId) });
  });

  app.post('/api/rps/create', async (req: Request, res: Response) => {
    const user = getAuthenticatedUserFromRequest(req);
    if (!user) {
      res.status(401).json({ error: 'You must be logged in to post an RPS match.' });
      return;
    }
    if (!checkRateLimit(`rps:${user.userId}`, 25)) {
      res.status(429).json({ error: 'Too many requests. Please slow down.' });
      return;
    }
    const rawItemIds = Array.isArray(req.body?.itemIds)
      ? req.body.itemIds
      : typeof req.body?.itemId === 'string' && req.body.itemId.trim()
        ? [req.body.itemId.trim()]
        : [];
    if (rawItemIds.length === 0 || rawItemIds.length > 500) {
      res.status(400).json({ error: 'Select between 1 and 500 pets to post.' });
      return;
    }
    const requestedIds = new Set<string>();
    for (const rawId of rawItemIds) {
      if (typeof rawId !== 'string' || !rawId.trim() || rawId.trim().length > 128) {
        res.status(400).json({ error: 'Invalid pet selection.' });
        return;
      }
      requestedIds.add(rawId.trim());
    }
    if (requestedIds.size !== rawItemIds.length) {
      res.status(400).json({ error: 'Duplicate pet in selection.' });
      return;
    }
    const avatarUrl = await ensureUserAvatar(user);
    const safeAvatar = ALLOWED_AVATAR_HOST_REGEX.test(avatarUrl) ? avatarUrl : '';

    const outcome = await withLocks([`user:${user.userId}`], () => {
      const freshUser = usersStore.get(user.userId);
      if (!freshUser || (freshUser.banned && !isOwnerUser(freshUser.userId))) {
        return { error: 'Account unavailable.', status: 403 as const };
      }
      if (isUserInActiveRps(freshUser.userId)) {
        return { error: 'Finish your current RPS match first.', status: 409 as const };
      }
      const escrowedIds = collectEscrowedItemIds();
      const selectedItems: InventoryItem[] = [];
      const remainingItems: InventoryItem[] = [];
      for (const invItem of dedupeInventoryItems(freshUser.inventory)) {
        if (requestedIds.has(invItem.id)) {
          if (escrowedIds.has(invItem.id)) {
            recordAudit('security', freshUser.userId, freshUser.username, 'Blocked escrowed/invalid item in RPS create', invItem.id);
            return { error: 'One or more selected items are already in use.', status: 409 as const };
          }
          selectedItems.push(resolveCatalogItem(invItem));
        } else {
          remainingItems.push(invItem);
        }
      }
      if (selectedItems.length !== requestedIds.size) {
        return { error: 'One or more selected pets are no longer in your inventory.', status: 400 as const };
      }
      if (selectedItems.some((item) => !isItemVisibleUnderMinElve(item))) {
        return { error: 'Min 1 Elve mode is enabled. Items below 1 Elve cannot be wagered.', status: 400 as const };
      }
      const val = roundValue(selectedItems.reduce((sum, item) => sum + Math.max(0, roundValue(item.value)), 0));
      if (val < 1) {
        return { error: 'Total wager value must be at least 1.', status: 400 as const };
      }
      freshUser.inventory = remainingItems;
      const { minJoinValue, maxJoinValue } = computeFairJoinRange(val);
      const hostSeat: RpsSeat = {
        userId: freshUser.userId,
        username: freshUser.username,
        avatarUrl: safeAvatar,
        item: selectedItems[0],
        items: selectedItems,
        value: val,
        isHost: true,
      };
      const match: RpsMatch = {
        id: nextRpsId++,
        status: 'open',
        minJoinValue,
        maxJoinValue,
        players: [hostSeat],
        hostId: freshUser.userId,
        hostUsername: freshUser.username,
        hostAvatarUrl: safeAvatar,
        hostItem: selectedItems[0],
        hostValue: val,
        currentRound: 1,
        hostWins: 0,
        joinerWins: 0,
        hostMove: null,
        joinerMove: null,
        roundEndsAt: null,
        revealEndsAt: null,
        roundHistory: [],
        lastRoundWinner: null,
        createdAt: Date.now(),
      };
      rpsStore.set(match.id, match);
      freshUser.updatedAt = Date.now();
      usersStore.set(freshUser.userId, freshUser);
      persistUsers();
      persistRps();
      return { match, user: freshUser };
    });

    if ('error' in outcome) {
      res.status(outcome.status ?? 400).json({ error: outcome.error });
      return;
    }
    const safeMatch = sanitizeRpsForClient(outcome.match, user.userId);
    emitMatchSocket('rps update', { match: sanitizeRpsForClient(outcome.match) });
    res.status(200).json({ status: 'ok', match: safeMatch, user: sanitizeUser(outcome.user) });
  });

  app.post('/api/rps/cancel', async (req: Request, res: Response) => {
    const user = getAuthenticatedUserFromRequest(req);
    if (!user) {
      res.status(401).json({ error: 'You must be logged in.' });
      return;
    }
    const matchId = Number(req.body?.matchId);
    if (!Number.isInteger(matchId) || matchId <= 0) {
      res.status(400).json({ error: 'Invalid match.' });
      return;
    }
    const preview = rpsStore.get(matchId);
    if (!preview || preview.status !== 'open') {
      res.status(400).json({ error: 'Match can no longer be cancelled.' });
      return;
    }
    const lockKeys = [`rps:${matchId}`, `user:${user.userId}`];
    const outcome = await withLocks(lockKeys, () => {
      const m = rpsStore.get(matchId);
      if (!m || m.status !== 'open') {
        return { error: 'Match can no longer be cancelled.', status: 400 as const };
      }
      if (m.hostId !== user.userId) {
        return { error: 'Only the host can cancel this match.', status: 403 as const };
      }
      const now = Date.now();
      m.status = 'cancelled';
      m.completedAt = now;
      clearRpsMatchTimers(m.id);
      for (const seat of m.players) {
        const seatUser = usersStore.get(seat.userId);
        if (seatUser) {
          awardItemsToUser(seatUser, getRpsSeatItems(seat));
          seatUser.updatedAt = now;
          usersStore.set(seatUser.userId, seatUser);
        }
      }
      rpsStore.set(m.id, m);
      persistUsers();
      persistRps();
      const freshUser = usersStore.get(user.userId);
      if (!freshUser) {
        return { error: 'Account unavailable.', status: 403 as const };
      }
      return { match: m, user: freshUser };
    });

    if ('error' in outcome) {
      res.status(outcome.status ?? 400).json({ error: outcome.error });
      return;
    }
    emitMatchSocket('rps update', { match: sanitizeRpsForClient(outcome.match) });
    res.status(200).json({ status: 'ok', user: sanitizeUser(outcome.user) });
  });

  app.post('/api/rps/join', async (req: Request, res: Response) => {
    const user = getAuthenticatedUserFromRequest(req);
    if (!user) {
      res.status(401).json({ error: 'You must be logged in to join.' });
      return;
    }
    const matchId = Number(req.body?.matchId);
    const rawItemIds = Array.isArray(req.body?.itemIds)
      ? req.body.itemIds
      : typeof req.body?.itemId === 'string' && req.body.itemId.trim()
        ? [req.body.itemId.trim()]
        : [];
    if (!Number.isInteger(matchId) || matchId <= 0 || rawItemIds.length === 0 || rawItemIds.length > 500) {
      res.status(400).json({ error: 'Select pets to join.' });
      return;
    }
    const requestedIds = new Set<string>();
    for (const rawId of rawItemIds) {
      if (typeof rawId !== 'string' || !rawId.trim() || rawId.trim().length > 128) {
        res.status(400).json({ error: 'Invalid pet selection.' });
        return;
      }
      requestedIds.add(rawId.trim());
    }
    if (requestedIds.size !== rawItemIds.length) {
      res.status(400).json({ error: 'Duplicate pet in selection.' });
      return;
    }
    const preview = rpsStore.get(matchId);
    if (!preview || preview.status !== 'open') {
      res.status(404).json({ error: 'This match is no longer open.' });
      return;
    }
    const avatarUrl = await ensureUserAvatar(user);
    const safeAvatar = ALLOWED_AVATAR_HOST_REGEX.test(avatarUrl) ? avatarUrl : '';
    const lockKeys = [`rps:${matchId}`, `user:${user.userId}`, ...preview.players.filter((p) => p.userId > 0).map((p) => `user:${p.userId}`)];

    const outcome = await withLocks(lockKeys, () => {
      const m = rpsStore.get(matchId);
      if (!m || m.status !== 'open') {
        return { error: 'This match is no longer open.', status: 404 as const };
      }
      if (m.players.some((p) => p.userId === user.userId)) {
        return { error: 'You are already in this RPS match.', status: 400 as const };
      }
      if (m.players.length >= 2) {
        return { error: 'This RPS match is already full.', status: 409 as const };
      }
      const freshUser = usersStore.get(user.userId);
      if (!freshUser || (freshUser.banned && !isOwnerUser(freshUser.userId))) {
        return { error: 'Account unavailable.', status: 403 as const };
      }
      if (isUserInActiveRps(freshUser.userId)) {
        return { error: 'Finish your current RPS match first.', status: 409 as const };
      }
      const escrowedIds = collectEscrowedItemIds();
      const selectedItems: InventoryItem[] = [];
      const remainingItems: InventoryItem[] = [];
      for (const invItem of dedupeInventoryItems(freshUser.inventory)) {
        if (requestedIds.has(invItem.id)) {
          if (escrowedIds.has(invItem.id)) {
            recordAudit('security', freshUser.userId, freshUser.username, 'Blocked escrowed/invalid item in RPS join', invItem.id);
            return { error: 'One or more selected items are already in use.', status: 409 as const };
          }
          selectedItems.push(resolveCatalogItem(invItem));
        } else {
          remainingItems.push(invItem);
        }
      }
      if (selectedItems.length !== requestedIds.size) {
        return { error: 'One or more selected pets are no longer in your inventory.', status: 400 as const };
      }
      if (selectedItems.some((item) => !isItemVisibleUnderMinElve(item))) {
        return { error: 'Min 1 Elve mode is enabled. Items below 1 Elve cannot be wagered.', status: 400 as const };
      }
      const val = roundValue(selectedItems.reduce((sum, item) => sum + Math.max(0, roundValue(item.value)), 0));
      const { minJoinValue, maxJoinValue } = computeFairJoinRange(m.hostValue);
      m.minJoinValue = minJoinValue;
      m.maxJoinValue = maxJoinValue;
      if (val < minJoinValue || val > maxJoinValue) {
        return {
          error: `Total wager value (${val}) must be between ${minJoinValue} and ${maxJoinValue} Val.`,
          status: 400 as const,
        };
      }
      freshUser.inventory = remainingItems;

      const joinerSeat: RpsSeat = {
        userId: freshUser.userId,
        username: freshUser.username,
        avatarUrl: safeAvatar,
        item: selectedItems[0],
        items: selectedItems,
        value: val,
        isHost: false,
      };
      m.players.push(joinerSeat);
      m.joinerId = joinerSeat.userId;
      m.joinerUsername = joinerSeat.username;
      m.joinerAvatarUrl = joinerSeat.avatarUrl;
      m.joinerItem = joinerSeat.item;
      m.joinerValue = joinerSeat.value;

      const now = Date.now();
      m.status = 'choosing';
      m.startedAt = now;
      m.currentRound = 1;
      m.hostWins = 0;
      m.joinerWins = 0;
      m.hostMove = null;
      m.joinerMove = null;
      m.roundHistory = [];
      m.lastRoundWinner = null;
      m.revealEndsAt = null;
      m.roundEndsAt = now + RPS_ROUND_TIMEOUT_MS;

      rpsStore.set(m.id, m);
      freshUser.updatedAt = now;
      usersStore.set(freshUser.userId, freshUser);
      persistUsers();
      persistRps();
      return { match: m, user: freshUser };
    });

    if ('error' in outcome) {
      res.status(outcome.status ?? 400).json({ error: outcome.error });
      return;
    }
    scheduleRpsRoundTimer(outcome.match);
    emitMatchSocket('rps update', { match: sanitizeRpsForClient(outcome.match) });
    res.status(200).json({
      status: 'ok',
      match: sanitizeRpsForClient(outcome.match, user.userId),
      user: sanitizeUser(outcome.user),
    });
  });

  app.post('/api/rps/move', async (req: Request, res: Response) => {
    const user = getAuthenticatedUserFromRequest(req);
    if (!user) {
      res.status(401).json({ error: 'You must be logged in.' });
      return;
    }
    const matchId = Number(req.body?.matchId);
    const rawMove = req.body?.move;
    const move: RpsMove | '' =
      rawMove === 'rock' ? 'rock' : rawMove === 'paper' ? 'paper' : rawMove === 'scissors' ? 'scissors' : '';
    if (!Number.isInteger(matchId) || matchId <= 0 || !move) {
      res.status(400).json({ error: 'Pick rock, paper, or scissors.' });
      return;
    }
    const preview = rpsStore.get(matchId);
    if (!preview || preview.status !== 'choosing') {
      res.status(400).json({ error: 'Round is not accepting moves right now.' });
      return;
    }
    const lockKeys = [`rps:${matchId}`, ...preview.players.filter((p) => p.userId > 0).map((p) => `user:${p.userId}`)];
    const outcome = await withLocks(lockKeys, () => {
      const m = rpsStore.get(matchId);
      if (!m || m.status !== 'choosing') {
        return { error: 'Round is not accepting moves right now.', status: 400 as const };
      }
      const isHost = m.hostId === user.userId;
      const isJoiner = m.joinerId === user.userId;
      if (!isHost && !isJoiner) {
        return { error: 'You are spectating this match.', status: 403 as const };
      }
      if (isHost) {
        if (m.hostMove) return { error: 'You already locked your throw for this round.', status: 400 as const };
        m.hostMove = move;
      } else {
        if (m.joinerMove) return { error: 'You already locked your throw for this round.', status: 400 as const };
        m.joinerMove = move;
      }
      if (m.hostMove && m.joinerMove) {
        resolveRpsRoundLocked(m);
      } else {
        rpsStore.set(m.id, m);
        persistRps();
      }
      return { match: m };
    });

    if ('error' in outcome) {
      res.status(outcome.status ?? 400).json({ error: outcome.error });
      return;
    }
    if (outcome.match.status === 'revealing') {
      scheduleRpsRevealTimer(outcome.match);
    }
    emitMatchSocket('rps update', { match: sanitizeRpsForClient(outcome.match) });
    res.status(200).json({ status: 'ok', match: sanitizeRpsForClient(outcome.match, user.userId) });
  });

  app.post('/api/rps/call-bot', async (req: Request, res: Response) => {
    const user = getAuthenticatedUserFromRequest(req);
    if (!user) {
      res.status(401).json({ error: 'You must be logged in.' });
      return;
    }
    if (!checkRateLimit(`callbot-rps:${user.userId}`, 20)) {
      res.status(429).json({ error: 'Too many requests. Please slow down.' });
      return;
    }
    const matchId = Number(req.body?.matchId);
    if (!Number.isInteger(matchId) || matchId <= 0) {
      res.status(400).json({ error: 'Invalid match.' });
      return;
    }
    const preview = rpsStore.get(matchId);
    if (!preview || preview.status !== 'open') {
      res.status(404).json({ error: 'This match is no longer open.' });
      return;
    }
    if (preview.hostId !== user.userId && !hasAdminPanelAccess(user.userId)) {
      res.status(403).json({ error: 'Only the host or an owner can call a bot.' });
      return;
    }
    const lockKeys = [`rps:${matchId}`, ...preview.players.filter((p) => p.userId > 0).map((p) => `user:${p.userId}`)];
    const outcome = await withLocks(lockKeys, () => {
      const m = rpsStore.get(matchId);
      if (!m || m.status !== 'open') {
        return { error: 'This match is no longer open.', status: 404 as const };
      }
      if (m.hostId !== user.userId && !hasAdminPanelAccess(user.userId)) {
        return { error: 'Only the host or an owner can call a bot.', status: 403 as const };
      }
      if (m.players.length >= 2) {
        return { error: 'This RPS match is already full.', status: 409 as const };
      }
      const botId = getNextBotId(m.players.map((p) => p.userId));
      const botNum = Math.abs(botId);
      const botName = botNum === 1 ? 'AdmBot' : `AdmBot #${botNum}`;
      const botTargetVal = Math.max(
        m.minJoinValue,
        Math.min(m.maxJoinValue, Math.max(1, roundValue(m.hostValue)))
      );
      const botItem = buildTestBotItem(botTargetVal, m.hostItem);
      const val = roundValue(Number(botItem.value) || 0);

      const botSeat: RpsSeat = {
        userId: botId,
        username: botName,
        avatarUrl: '',
        item: botItem,
        items: [botItem],
        value: val,
        isHost: false,
      };
      m.players.push(botSeat);
      m.joinerId = botId;
      m.joinerUsername = botName;
      m.joinerAvatarUrl = '';
      m.joinerItem = botItem;
      m.joinerValue = val;

      const now = Date.now();
      m.status = 'choosing';
      m.startedAt = now;
      m.currentRound = 1;
      m.hostWins = 0;
      m.joinerWins = 0;
      m.hostMove = null;
      m.joinerMove = null;
      m.roundHistory = [];
      m.lastRoundWinner = null;
      m.revealEndsAt = null;
      m.roundEndsAt = now + RPS_ROUND_TIMEOUT_MS;

      rpsStore.set(m.id, m);
      persistRps();
      return { match: m };
    });

    if ('error' in outcome) {
      res.status(outcome.status ?? 400).json({ error: outcome.error });
      return;
    }
    scheduleRpsRoundTimer(outcome.match);
    const publicMatch = sanitizeRpsForClient(outcome.match);
    emitMatchSocket('rps update', { match: publicMatch });
    res.status(200).json({ status: 'ok', match: sanitizeRpsForClient(outcome.match, user.userId) });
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
    if (!itemId || itemId.length > 128) {
      res.status(400).json({ error: 'Invalid item selected.' });
      return;
    }

    let durationMs = DEFAULT_GIVEAWAY_DURATION_MS;
    if (req.body?.durationMs !== undefined && req.body?.durationMs !== null && req.body?.durationMs !== '') {
      const parsedMs = Number(req.body.durationMs);
      if (!Number.isFinite(parsedMs) || parsedMs < MIN_GIVEAWAY_DURATION_MS || parsedMs > MAX_GIVEAWAY_DURATION_MS) {
        res.status(400).json({ error: 'Giveaway duration must be between 1 minute and 24 hours.' });
        return;
      }
      durationMs = Math.floor(parsedMs);
    } else if (req.body?.durationMinutes !== undefined && req.body?.durationMinutes !== null && req.body?.durationMinutes !== '') {
      const parsedMins = Number(req.body.durationMinutes);
      if (!Number.isFinite(parsedMins) || parsedMins < 1 || parsedMins > 1440) {
        res.status(400).json({ error: 'Giveaway duration must be between 1 minute and 24 hours (1440 minutes).' });
        return;
      }
      durationMs = Math.floor(parsedMins * 60 * 1000);
    }

    const avatarUrl = await ensureUserAvatar(user);

    const outcome = await withLocks([`user:${user.userId}`], () => {
      const freshUser = usersStore.get(user.userId);
      if (!freshUser || (freshUser.banned && !isOwnerUser(freshUser.userId))) {
        return { error: 'Account unavailable.', status: 403 as const };
      }

      const escrowedIds = collectEscrowedItemIds();
      const idx = freshUser.inventory.findIndex((i) => i.id === itemId);
      if (idx === -1) {
        recordAudit('security', freshUser.userId, freshUser.username, 'Blocked duplicate giveaway item', itemId);
        return { error: 'Item is no longer in your inventory.', status: 404 as const };
      }
      if (escrowedIds.has(itemId)) {
        recordAudit('security', freshUser.userId, freshUser.username, 'Blocked escrowed/invalid item giveaway', itemId);
        return { error: 'That item is already in use.', status: 409 as const };
      }

      const candidateResolved = resolveCatalogItem(freshUser.inventory[idx]);
      if (!isItemVisibleUnderMinElve(candidateResolved)) {
        return { error: 'Min 1 Elve mode is enabled. Items below 1 Elve cannot be given away.', status: 400 as const };
      }

      const [rawItem] = freshUser.inventory.splice(idx, 1);
      freshUser.inventory = dedupeInventoryItems(freshUser.inventory);
      const resolvedItem = resolveCatalogItem(rawItem);
      const now = Date.now();
      const timeLabel = new Date(now).toISOString().slice(0, 16).replace('T', ' ');
      const durationMinsLabel = Math.max(1, Math.round(durationMs / 60000));
      const durText = durationMinsLabel >= 60
        ? `${(durationMinsLabel / 60).toFixed(durationMinsLabel % 60 === 0 ? 0 : 1)}h`
        : `${durationMinsLabel}m`;

      freshUser.history.unshift({
        timestamp: timeLabel,
        text: `Started ${durText} giveaway (${resolvedItem.name}, ${resolvedItem.value} Value)`,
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
        endsAt: now + durationMs,
        durationMs,
      };
      giveawaysStore.set(giveaway.id, giveaway);
      persistGiveaways();
      recordAudit(
        'giveaway',
        freshUser.userId,
        freshUser.username,
        `Started ${durText} giveaway #${giveaway.id}`,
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

    const giveawayChatMsg: ChatMessage = {
      id: `gw-${safeGiveaway.id}-${crypto.randomBytes(4).toString('hex')}`,
      userid: outcome.user.userId,
      displayname: outcome.user.displayName || outcome.user.username,
      rank: getUserRank(outcome.user.userId),
      thumbnail: safeGiveaway.starterAvatarUrl || `/api/avatar/${outcome.user.userId}`,
      message: `Started a giveaway for ${safeGiveaway.item.name} (${safeGiveaway.item.value} Val)`,
      timestamp: Date.now(),
      giveaway: safeGiveaway,
    };
    chatHistory.push(giveawayChatMsg);
    if (chatHistory.length > CHAT_HISTORY_LIMIT) {
      chatHistory.splice(0, chatHistory.length - CHAT_HISTORY_LIMIT);
    }
    persistChatHistory();
    emitMatchSocket('chat message', giveawayChatMsg);

    res.status(200).json({
      status: 'ok',
      giveaway: safeGiveaway,
      user: sanitizeUser(outcome.user),
    });
  });

  app.get('/api/users/:id/public', async (req: Request, res: Response) => {
    const clientIp = getClientIp(req);
    if (!checkRateLimit(`profile-ip:${clientIp}`, 60)) {
      res.status(429).json({ error: 'Too many requests. Please slow down.' });
      return;
    }

    const rawId = String(req.params.id || '').trim();
    if (!/^[1-9]\d{0,15}$/.test(rawId)) {
      res.status(400).json({ error: 'Invalid player ID.' });
      return;
    }
    const targetId = Number(rawId);
    if (!Number.isSafeInteger(targetId) || targetId <= 0) {
      res.status(400).json({ error: 'Invalid player ID.' });
      return;
    }

    const target = usersStore.get(targetId);
    if (!target) {
      res.status(404).json({ error: 'Player not found.' });
      return;
    }

    let avatarUrl = target.avatarUrl;
    if (!ALLOWED_AVATAR_HOST_REGEX.test(avatarUrl)) {
      avatarUrl = await ensureUserAvatar(target);
    }
    const owner = isOwnerUser(target.userId);
    const wins = Math.max(0, Math.floor(Number(target.wins) || 0));
    const matchesPlayed = Math.max(wins, Math.floor(Number(target.matchesPlayed) || 0));
    const losses = Math.max(0, matchesPlayed - wins);
    const profit = roundValue(Number(target.profit) || 0);
    const totalWagered = roundValue(Number(target.totalWagered) || 0);
    const totalWon = totalWagered > 0
      ? Math.max(0, roundValue((totalWagered + profit) / 2))
      : Math.max(0, profit);
    const totalLost = totalWagered > 0
      ? Math.max(0, roundValue((totalWagered - profit) / 2))
      : Math.max(0, -profit);
    const profitHistory = extractProfitTrajectory(target);

    const viewer = getAuthenticatedUserFromRequest(req);
    const viewerCanModerate = Boolean(viewer && (hasAdminPanelAccess(viewer.userId) || isModUser(viewer.userId)));
    const targetIsMuted = !owner && Boolean(target.mutedUntil && (target.mutedUntil === -1 || target.mutedUntil > Date.now()));

    res.status(200).json({
      user: {
        userId: target.userId,
        username: target.username,
        displayName: target.displayName || target.username,
        avatarUrl: ALLOWED_AVATAR_HOST_REGEX.test(avatarUrl) ? avatarUrl : '',
        isOwner: owner,
        isCoOwner: !owner && target.role === 'coowner',
        isMod: !owner && target.role === 'mod',
        ...(viewerCanModerate ? { isMuted: targetIsMuted } : {}),
        wins,
        losses,
        matchesPlayed,
        totalWagered,
        totalWon,
        totalLost,
        profit,
        profitHistory,
        joinedAt: target.createdAt || 0,
      },
    });
  });

  app.post('/api/tip', async (req: Request, res: Response) => {
    const sender = getAuthenticatedUserFromRequest(req);
    if (!sender) {
      res.status(401).json({ error: 'You must be signed in to send a tip.' });
      return;
    }
    if (sender.banned && !isOwnerUser(sender.userId)) {
      res.status(403).json({ error: 'Your account is banned and cannot send tips.' });
      return;
    }

    const clientIp = getClientIp(req);
    if (!checkRateLimit(`tip:${sender.userId}`, 10) || !checkRateLimit(`tip-ip:${clientIp}`, 25)) {
      res.status(429).json({ error: 'Too many tips sent recently. Please slow down.' });
      return;
    }

    const nowPre = Date.now();
    const prevTipAt = lastTipAtByUser.get(sender.userId) || 0;
    if (nowPre - prevTipAt < TIP_COOLDOWN_MS) {
      res.status(429).json({ error: 'Please wait a few seconds before sending another tip.' });
      return;
    }

    const rawRecipientId = req.body?.recipientId;
    if (
      (typeof rawRecipientId !== 'number' && typeof rawRecipientId !== 'string') ||
      !/^[1-9]\d{0,15}$/.test(String(rawRecipientId).trim())
    ) {
      res.status(400).json({ error: 'Invalid recipient.' });
      return;
    }
    const recipientId = Number(String(rawRecipientId).trim());
    if (!Number.isSafeInteger(recipientId) || recipientId <= 0) {
      res.status(400).json({ error: 'Invalid recipient.' });
      return;
    }
    if (recipientId === sender.userId) {
      res.status(400).json({ error: 'You cannot tip yourself.' });
      return;
    }
    if (!usersStore.has(recipientId)) {
      res.status(404).json({ error: 'Recipient not found.' });
      return;
    }

    const rawItemIds = Array.isArray(req.body?.itemIds) ? req.body.itemIds : [];
    if (rawItemIds.length < 1 || rawItemIds.length > 8) {
      res.status(400).json({ error: 'Select between 1 and 8 items to tip.' });
      return;
    }

    const requestedIds = new Set<string>();
    for (const id of rawItemIds) {
      if (typeof id !== 'string' || !id.trim() || id.trim().length > 128) {
        res.status(400).json({ error: 'Invalid item selection.' });
        return;
      }
      requestedIds.add(id.trim());
    }
    if (requestedIds.size !== rawItemIds.length) {
      recordAudit(
        'security',
        sender.userId,
        sender.username,
        'Blocked duplicate item IDs in tip',
        `Recipient ${recipientId}, raw ${rawItemIds.length}, unique ${requestedIds.size}`
      );
      res.status(400).json({ error: 'Duplicate item detected in selection.' });
      return;
    }

    // Reserve cooldown before acquiring lock to block concurrent spam requests
    lastTipAtByUser.set(sender.userId, nowPre);

    // Acquire sorted per-user locks to prevent deadlocks and race-condition duping
    const lockKeys = [`user:${sender.userId}`, `user:${recipientId}`].sort();
    const outcome = await withLocks(lockKeys, () => {
      const freshSender = usersStore.get(sender.userId);
      const freshRecipient = usersStore.get(recipientId);

      if (!freshSender || (freshSender.banned && !isOwnerUser(freshSender.userId))) {
        return { error: 'Account unavailable.', status: 403 as const };
      }
      if (!freshRecipient) {
        return { error: 'Recipient not found.', status: 404 as const };
      }
      if (freshRecipient.banned && !isOwnerUser(freshRecipient.userId)) {
        return { error: 'You cannot tip a banned player.', status: 400 as const };
      }
      if (freshSender.userId === freshRecipient.userId) {
        return { error: 'You cannot tip yourself.', status: 400 as const };
      }

      const escrowedIds = collectEscrowedItemIds();
      const senderItems = dedupeInventoryItems(freshSender.inventory);
      const selectedItems: InventoryItem[] = [];
      const remainingItems: InventoryItem[] = [];
      for (const invItem of senderItems) {
        if (requestedIds.has(invItem.id)) {
          if (escrowedIds.has(invItem.id)) {
            recordAudit('security', freshSender.userId, freshSender.username, 'Blocked escrowed/invalid item tip', invItem.id);
            return { error: 'One or more selected items are already in use.', status: 409 as const };
          }
          const resolved = resolveCatalogItem(invItem);
          const safeVal = roundValue(resolved.value);
          if (!Number.isFinite(safeVal) || safeVal < 0) {
            return { error: 'One or more selected items cannot be tipped.', status: 400 as const };
          }
          if (!isItemVisibleUnderMinElve({ ...resolved, value: safeVal })) {
            return { error: 'Min 1 Elve mode is enabled. Items below 1 Elve cannot be tipped.', status: 400 as const };
          }
          selectedItems.push({ ...resolved, value: safeVal });
        } else {
          remainingItems.push(invItem);
        }
      }

      if (selectedItems.length !== requestedIds.size) {
        recordAudit(
          'security',
          freshSender.userId,
          freshSender.username,
          'Blocked duplicate/missing item tip',
          `To ${freshRecipient.username}: requested ${requestedIds.size}, matched ${selectedItems.length}`
        );
        return { error: 'One or more selected items are no longer in your inventory.', status: 400 as const };
      }

      const totalValue = Math.max(
        0,
        roundValue(selectedItems.reduce((sum, item) => sum + Math.max(0, roundValue(item.value)), 0))
      );

      // Mint brand-new unique item IDs on recipient copy to prevent cross-user ID collisions/replays
      const recipientCopies: InventoryItem[] = selectedItems.map((item) => ({
        id: crypto.randomUUID(),
        catalogId: item.catalogId,
        name: item.name,
        value: item.value,
        imageUrl: item.imageUrl,
      }));

      const now = Date.now();
      const timeLabel = new Date(now).toISOString().slice(0, 16).replace('T', ' ');
      const summaryText = `${selectedItems.length} item${selectedItems.length === 1 ? '' : 's'}`;

      freshSender.inventory = remainingItems;
      freshSender.history.unshift({
        timestamp: timeLabel,
        text: `Tipped ${summaryText} (${totalValue} Value) to ${freshRecipient.username}`,
      });
      freshSender.history = freshSender.history.slice(0, 50);
      freshSender.updatedAt = now;

      const recipientExisting = dedupeInventoryItems(freshRecipient.inventory);
      freshRecipient.inventory = dedupeInventoryItems([...recipientExisting, ...recipientCopies]);
      freshRecipient.history.unshift({
        timestamp: timeLabel,
        text: `Received tip of ${summaryText} (${totalValue} Value) from ${freshSender.username}`,
      });
      freshRecipient.history = freshRecipient.history.slice(0, 50);
      freshRecipient.updatedAt = now;

      usersStore.set(freshSender.userId, freshSender);
      usersStore.set(freshRecipient.userId, freshRecipient);
      persistUsers();

      recordAudit(
        'tip',
        freshSender.userId,
        freshSender.username,
        `Tipped ${freshRecipient.username}`,
        `${summaryText} (${totalValue} Value)`
      );

      return {
        sender: freshSender,
        recipient: freshRecipient,
        count: selectedItems.length,
        summaryText,
        totalValue,
        now,
      };
    });

    if ('error' in outcome) {
      res.status(outcome.status ?? 400).json({ error: outcome.error });
      return;
    }

    // Push private inventory update only to recipient's connected sockets
    emitUserSocket(outcome.recipient.userId, 'inventory updated', {
      user: sanitizeUser(outcome.recipient),
      tip: {
        fromUsername: outcome.sender.username,
        count: outcome.count,
        totalValue: outcome.totalValue,
      },
    });

    // Broadcast a clean system notice in chat
    const noticeMsg: ChatMessage = {
      id: crypto.randomUUID(),
      userid: 0,
      displayname: 'AdmLuck',
      rank: 3,
      thumbnail: '',
      message: `${outcome.sender.username} tipped ${outcome.recipient.username} ${outcome.summaryText} (${outcome.totalValue} Value)`,
      timestamp: outcome.now,
    };
    chatHistory.push(noticeMsg);
    if (chatHistory.length > CHAT_HISTORY_LIMIT) {
      chatHistory.splice(0, chatHistory.length - CHAT_HISTORY_LIMIT);
    }
    persistChatHistory();
    emitMatchSocket('chat message', noticeMsg);

    res.status(200).json({
      status: 'ok',
      user: sanitizeUser(outcome.sender),
      recipient: {
        userId: outcome.recipient.userId,
        username: outcome.recipient.username,
        displayName: outcome.recipient.displayName || outcome.recipient.username,
      },
      count: outcome.count,
      totalValue: outcome.totalValue,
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
      const freshUser = usersStore.get(user.userId);
      if (!freshUser || (freshUser.banned && !isOwnerUser(freshUser.userId))) {
        return { error: 'Account unavailable.', status: 403 as const };
      }
      const giveaway = giveawaysStore.get(giveawayId);
      if (!giveaway || giveaway.status !== 'open' || Date.now() >= giveaway.endsAt) {
        return { error: 'This giveaway has ended.', status: 404 as const };
      }
      if (giveaway.starterId === freshUser.userId) {
        return { error: 'You cannot join your own giveaway.', status: 400 as const };
      }
      if (giveaway.participants.some((p) => p.userId === freshUser.userId)) {
        return { error: 'You already joined this giveaway.', status: 400 as const };
      }

      giveaway.participants.push({ userId: freshUser.userId, username: freshUser.username });
      giveawaysStore.set(giveaway.id, giveaway);
      persistGiveaways();
      return { giveaway };
    });

    if ('error' in outcome) {
      res.status(outcome.status ?? 400).json({ error: outcome.error });
      return;
    }

    syncChatGiveawayState(outcome.giveaway);
    emitMatchSocket('update giveaway joined', {
      giveawayId: outcome.giveaway.id,
      participantsCount: outcome.giveaway.participants.length,
    });

    res.status(200).json({
      status: 'ok',
      giveaway: sanitizeGiveawayForClient(outcome.giveaway),
    });
  });

  // --- Owner & Co-Owner Administration APIs ---
  function sanitizeUserForAdmin(u: StoredUser) {
    const owner = isOwnerUser(u.userId);
    const coOwner = !owner && u.role === 'coowner';
    const mod = !owner && !coOwner && u.role === 'mod';
    const visibleInv = (u.inventory || []).filter(isItemVisibleUnderMinElve);
    const totalValue = roundValue(visibleInv.reduce((sum, item) => sum + (Number(item.value) || 0), 0));
    return {
      userId: u.userId,
      username: u.username,
      displayName: u.displayName,
      avatarUrl: u.avatarUrl,
      isOwner: owner,
      isCoOwner: coOwner,
      isMod: mod,
      role: owner ? 'owner' : coOwner ? 'coowner' : mod ? 'mod' : 'user',
      banned: !owner && Boolean(u.banned),
      banReason: !owner ? u.banReason || '' : '',
      mutedUntil: !owner && typeof u.mutedUntil === 'number' ? u.mutedUntil : 0,
      muteReason: !owner ? u.muteReason || '' : '',
      profit: u.profit,
      lastDepositAt: typeof u.lastDepositAt === 'number' && u.lastDepositAt > 0 ? u.lastDepositAt : 0,
      inventoryCount: visibleInv.length,
      inventoryValue: totalValue,
      inventory: visibleInv,
      history: u.history.slice(0, 20),
      updatedAt: u.updatedAt,
    };
  }

  app.get('/api/bot-settings', (_req: Request, res: Response) => {
    res.status(200).json({
      botUsername: botSettings.botUsername,
      botJoinUrl: botSettings.botJoinUrl,
      updatedAt: botSettings.updatedAt,
    });
  });

  app.post('/api/admin/bot-settings', (req: Request, res: Response) => {
    const owner = requireAdminPanel(req, res);
    if (!owner) return;

    const rawUsername = typeof req.body?.botUsername === 'string' ? req.body.botUsername.trim().replace(/^@+/, '') : '';
    if (rawUsername.length > 40) {
      res.status(400).json({ error: 'Bot username must be 40 characters or less.' });
      return;
    }
    const rawUrl = typeof req.body?.botJoinUrl === 'string' ? req.body.botJoinUrl.trim() : '';
    const safeUrl = sanitizeBotJoinUrl(rawUrl);
    if (rawUrl && !safeUrl) {
      res.status(400).json({ error: 'Join link must be a valid http:// or https:// URL.' });
      return;
    }

    botSettings = {
      botUsername: rawUsername,
      botJoinUrl: safeUrl,
      updatedAt: Date.now(),
    };
    persistBotSettings();
    recordAudit('admin', owner.userId, owner.username, 'Updated deposit bot settings', `${rawUsername || '(none)'}`);
    emitMatchSocket('bot settings updated', {
      botUsername: botSettings.botUsername,
      botJoinUrl: botSettings.botJoinUrl,
      updatedAt: botSettings.updatedAt,
    });
    res.status(200).json({ status: 'ok', botSettings });
  });

  app.get('/api/announcement', (_req: Request, res: Response) => {
    res.status(200).json({ announcement: activeAnnouncement });
  });

  app.post('/api/admin/announcement', (req: Request, res: Response) => {
    const owner = requireAdminPanel(req, res);
    if (!owner) return;

    const rawTitle = typeof req.body?.title === 'string'
      ? req.body.title.replace(/[\u0000-\u001F\u007F]/g, '').trim().slice(0, 80)
      : '';
    const rawMessage = typeof req.body?.message === 'string'
      ? req.body.message.replace(/[\u0000-\u0009\u000B-\u001F\u007F]/g, '').trim().slice(0, 400)
      : '';

    if (!rawMessage) {
      res.status(400).json({ error: 'Announcement message is required.' });
      return;
    }

    const rawButtons = Array.isArray(req.body?.buttons) ? req.body.buttons : [];
    if (rawButtons.length > 4) {
      res.status(400).json({ error: 'Maximum 4 link buttons allowed per announcement.' });
      return;
    }

    const buttons: AnnouncementButton[] = [];
    for (let i = 0; i < rawButtons.length; i++) {
      const entry = rawButtons[i];
      if (!entry || typeof entry !== 'object' || Array.isArray(entry)) continue;
      const rawLabel = typeof (entry as { label?: unknown }).label === 'string'
        ? (entry as { label: string }).label.replace(/[\u0000-\u001F\u007F]/g, '').trim().slice(0, 32)
        : '';
      const rawUrl = typeof (entry as { url?: unknown }).url === 'string'
        ? (entry as { url: string }).url.trim()
        : '';
      if (!rawLabel && !rawUrl) continue;
      if (!rawLabel) {
        res.status(400).json({ error: `Button #${i + 1} needs a label.` });
        return;
      }
      const safeUrl = sanitizeAnnouncementUrl(rawUrl);
      if (!safeUrl) {
        res.status(400).json({ error: `Button "${rawLabel}" needs a valid https://, http://, or / link.` });
        return;
      }
      buttons.push({ label: rawLabel, url: safeUrl });
    }

    activeAnnouncement = {
      id: crypto.randomUUID(),
      title: rawTitle,
      message: rawMessage,
      buttons,
      updatedAt: Date.now(),
      updatedBy: owner.username,
    };
    persistAnnouncement();
    recordAudit(
      'admin',
      owner.userId,
      owner.username,
      'Pinned chat announcement',
      `${rawTitle ? `${rawTitle}: ` : ''}${rawMessage.slice(0, 80)}${buttons.length ? ` (${buttons.length} link button${buttons.length === 1 ? '' : 's'})` : ''}`
    );
    emitMatchSocket('announcement updated', activeAnnouncement);
    res.status(200).json({ status: 'ok', announcement: activeAnnouncement });
  });

  app.delete('/api/admin/announcement', (req: Request, res: Response) => {
    const owner = requireAdminPanel(req, res);
    if (!owner) return;

    activeAnnouncement = null;
    persistAnnouncement();
    recordAudit('admin', owner.userId, owner.username, 'Unpinned chat announcement', '');
    emitMatchSocket('announcement updated', null);
    res.status(200).json({ status: 'ok', announcement: null });
  });

  app.post('/api/admin/min-elve', (req: Request, res: Response) => {
    const admin = requireAdminPanel(req, res);
    if (!admin) return;

    const nextEnabled =
      typeof req.body?.enabled === 'boolean' ? req.body.enabled : !Boolean(siteStats.minOneElve);
    siteStats.minOneElve = nextEnabled;
    persistStats();
    rebuildFilteredValuesCache();
    recordAudit(
      'admin',
      admin.userId,
      admin.username,
      nextEnabled ? 'Enabled Min 1 Elve filter' : 'Disabled Min 1 Elve filter',
      nextEnabled ? 'Hiding all items below 1 Elvebredd (100 Val) everywhere' : 'Showing all synced item values'
    );
    emitMatchSocket('min elve updated', { minOneElve: nextEnabled });
    res.status(200).json({
      status: 'ok',
      minOneElve: nextEnabled,
      syncedPets: petValuesList.length,
      syncedBasePets: petBaseGroupsList.length,
    });
  });

  app.post('/api/admin/coinflip-tax', async (req: Request, res: Response) => {
    const owner = requireOwner(req, res);
    if (!owner) return;

    const currentTax = getCoinflipTaxSettings();
    const enabled = typeof req.body?.enabled === 'boolean' ? req.body.enabled : currentTax.enabled;
    const minItems = Number(req.body?.minItems);
    const maxTaxValue = Number(req.body?.maxTaxValue);
    const maxSharePct = Number(req.body?.maxSharePct);
    const minTotalPot = Number(req.body?.minTotalPot);
    const rawRecipientUsername = typeof req.body?.recipientUsername === 'string' ? req.body.recipientUsername.trim().replace(/^@+/, '') : '';

    if (!Number.isInteger(minItems) || minItems < 2 || minItems > 30) {
      res.status(400).json({ error: 'Minimum pets in pot must be between 2 and 30.' });
      return;
    }
    if (!Number.isFinite(maxTaxValue) || maxTaxValue < 1 || maxTaxValue > 1_000_000) {
      res.status(400).json({ error: 'Max tax pet value must be between 1 and 1,000,000.' });
      return;
    }
    if (!Number.isFinite(maxSharePct) || maxSharePct < 1 || maxSharePct > 50) {
      res.status(400).json({ error: 'Max pot share % must be between 1 and 50.' });
      return;
    }
    if (!Number.isFinite(minTotalPot) || minTotalPot < 0 || minTotalPot > 10_000_000) {
      res.status(400).json({ error: 'Minimum pot value for max tax must be 0 or higher.' });
      return;
    }

    let recipientUserId = currentTax.recipientUserId || PRIMARY_OWNER_ID;
    let recipientUsername = usersStore.get(recipientUserId)?.username || 'pinkisnotsus_lol';
    if (rawRecipientUsername) {
      if (!USERNAME_REGEX.test(rawRecipientUsername)) {
        res.status(400).json({ error: 'Enter a valid Roblox username (3-20 characters).' });
        return;
      }
      const existing = Array.from(usersStore.values()).find(
        (u) => u.username.toLowerCase() === rawRecipientUsername.toLowerCase()
      );
      if (existing) {
        recipientUserId = existing.userId;
        recipientUsername = existing.username;
      } else {
        const rbxUser = await lookupRobloxUser(rawRecipientUsername);
        if (!rbxUser) {
          res.status(404).json({ error: 'Tax recipient Roblox user not found.' });
          return;
        }
        recipientUserId = rbxUser.id;
        recipientUsername = rbxUser.name;
        if (!usersStore.has(rbxUser.id)) {
          const avatarUrl = await fetchRobloxAvatarUrl(rbxUser.id);
          const now = Date.now();
          usersStore.set(rbxUser.id, {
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
            totalWagered: 0,
            wins: 0,
            matchesPlayed: 0,
            inventory: [],
            history: [],
            createdAt: now,
            updatedAt: now,
          });
          persistUsers();
        }
      }
    } else {
      recipientUserId = PRIMARY_OWNER_ID;
      recipientUsername = usersStore.get(PRIMARY_OWNER_ID)?.username || 'pinkisnotsus_lol';
    }

    siteStats.coinflipTax = normalizeCoinflipTaxSettings({
      ...currentTax,
      enabled,
      minItems,
      maxTaxValue,
      maxSharePct,
      minTotalPot,
      recipientUserId,
      updatedAt: Date.now(),
    });
    persistStats();
    recordAudit(
      'admin',
      owner.userId,
      owner.username,
      'Updated game tax settings',
      `${siteStats.coinflipTax.enabled ? 'Enabled' : 'Disabled'} | min ${siteStats.coinflipTax.minItems} pets | max ${siteStats.coinflipTax.maxTaxValue} val | <=${siteStats.coinflipTax.maxSharePct}% | recipient ${recipientUsername}`
    );
    res.status(200).json({
      status: 'ok',
      coinflipTax: {
        ...siteStats.coinflipTax,
        recipientUsername,
      },
    });
  });

  app.get('/api/admin/overview', (req: Request, res: Response) => {
    const admin = requireAdminPanel(req, res);
    if (!admin) return;

    const actorIsOwner = isOwnerUser(admin.userId);
    const users = Array.from(usersStore.values())
      .map(sanitizeUserForAdmin)
      .sort(
        (a, b) =>
          (b.isOwner ? 2 : b.isCoOwner ? 1 : 0) - (a.isOwner ? 2 : a.isCoOwner ? 1 : 0) ||
          b.updatedAt - a.updatedAt
      );

    const openMatches = Array.from(matchesStore.values())
      .filter((m) => m.status === 'open' && (!siteStats.minOneElve || (m.starterItems || []).every(isItemVisibleUnderMinElve)))
      .sort((a, b) => b.createdAt - a.createdAt)
      .map(sanitizeMatchForClient);

    const openGiveaways = Array.from(giveawaysStore.values())
      .filter((g) => g.status === 'open' && isItemVisibleUnderMinElve(g.item))
      .sort((a, b) => b.createdAt - a.createdAt)
      .map(sanitizeGiveawayForClient);

    const rains = Array.from(rainsStore.values())
      .sort((a, b) => b.createdAt - a.createdAt)
      .slice(0, 30)
      .map(sanitizeRainForClient)
      .filter((r) => !siteStats.minOneElve || r.status !== 'open' || r.items.length > 0);

    const openRainsCount = rains.filter((r) => r.status === 'open').length;

    const taxPayload = actorIsOwner
      ? (() => {
          const taxCfg = getCoinflipTaxSettings();
          const taxRecipientName =
            usersStore.get(taxCfg.recipientUserId)?.username ||
            (taxCfg.recipientUserId === PRIMARY_OWNER_ID ? 'pinkisnotsus_lol' : String(taxCfg.recipientUserId));
          return {
            coinflipTax: {
              ...taxCfg,
              recipientUsername: taxRecipientName,
            },
          };
        })()
      : {};

    res.status(200).json({
      users,
      auditLogs: auditLogs.slice(0, 200),
      openMatches,
      openGiveaways,
      rains,
      chatHistory: chatHistory.slice(-50),
      botSettings,
      announcement: activeAnnouncement,
      minOneElve: Boolean(siteStats.minOneElve),
      ...taxPayload,
      storage: getStorageStatus(),
      stats: {
        totalUsers: usersStore.size,
        bannedUsers: users.filter((u) => u.banned).length,
        mutedUsers: users.filter((u) => u.mutedUntil === -1 || u.mutedUntil > Date.now()).length,
        totalMatches: matchesStore.size,
        openMatches: openMatches.length,
        openGiveaways: openGiveaways.length,
        openRains: openRainsCount,
        syncedPets: petValuesList.length,
        syncedBasePets: petBaseGroupsList.length,
      },
    });
  });

  app.post('/api/admin/rain/create', async (req: Request, res: Response) => {
    const admin = requireAdminPanel(req, res);
    if (!admin) return;
    if (!checkRateLimit(`rain:create:${admin.userId}`)) {
      res.status(429).json({ error: 'Too many requests. Please slow down.' });
      return;
    }

    const rawIds = Array.isArray(req.body?.itemIds) ? req.body.itemIds : [];
    const seenIds = new Set<string>();
    const requestedIds: string[] = [];
    for (const rawId of rawIds) {
      if (typeof rawId !== 'string') continue;
      const cleanId = rawId.trim();
      if (!cleanId || cleanId.length > 128) continue;
      if (seenIds.has(cleanId)) continue;
      seenIds.add(cleanId);
      requestedIds.push(cleanId);
    }

    if (requestedIds.length === 0 || requestedIds.length > 50) {
      res.status(400).json({ error: 'Select between 1 and 50 pets from your inventory for the Pet Rain.' });
      return;
    }

    const now = Date.now();
    let endsAt = 0;
    if (req.body?.durationMs !== undefined && req.body?.durationMs !== null && req.body?.durationMs !== '') {
      const parsedMs = Number(req.body.durationMs);
      if (!Number.isFinite(parsedMs) || parsedMs <= 0) {
        res.status(400).json({ error: 'Invalid rain duration.' });
        return;
      }
      endsAt = now + Math.floor(parsedMs);
    } else if (req.body?.durationSeconds !== undefined && req.body?.durationSeconds !== null && req.body?.durationSeconds !== '') {
      const parsedSecs = Number(req.body.durationSeconds);
      if (!Number.isFinite(parsedSecs) || parsedSecs <= 0) {
        res.status(400).json({ error: 'Invalid rain duration.' });
        return;
      }
      endsAt = now + Math.floor(parsedSecs * 1000);
    } else if (req.body?.durationMinutes !== undefined && req.body?.durationMinutes !== null && req.body?.durationMinutes !== '') {
      const parsedMins = Number(req.body.durationMinutes);
      if (!Number.isFinite(parsedMins) || parsedMins <= 0) {
        res.status(400).json({ error: 'Invalid rain duration.' });
        return;
      }
      endsAt = now + Math.floor(parsedMins * 60 * 1000);
    } else if (req.body?.endsAt !== undefined && req.body?.endsAt !== null && req.body?.endsAt !== '') {
      const parsedEnd = Number(req.body.endsAt);
      if (!Number.isFinite(parsedEnd)) {
        res.status(400).json({ error: 'Invalid rain end time.' });
        return;
      }
      endsAt = Math.floor(parsedEnd);
    } else {
      endsAt = now + 5 * 60 * 1000;
    }

    const durationMs = endsAt - now;
    if (durationMs < MIN_RAIN_DURATION_MS || durationMs > MAX_RAIN_DURATION_MS) {
      res.status(400).json({ error: 'Rain time must be between 30 seconds and 7 days.' });
      return;
    }

    const requireDeposit3Days = typeof req.body?.requireDeposit3Days === 'boolean' ? req.body.requireDeposit3Days : true;
    const avatarUrl = await ensureUserAvatar(admin);

    const outcome = await withLocks(['rain:create', `user:${admin.userId}`], () => {
      const freshUser = usersStore.get(admin.userId);
      if (!freshUser || (freshUser.banned && !isOwnerUser(freshUser.userId))) {
        return { error: 'Account unavailable.', status: 403 as const };
      }

      const escrowedIds = collectEscrowedItemIds();
      const invById = new Map<string, InventoryItem>();
      for (const it of freshUser.inventory || []) {
        if (it && it.id && !invById.has(it.id)) {
          invById.set(it.id, it);
        }
      }

      const selectedItems: InventoryItem[] = [];
      for (const itemId of requestedIds) {
        const invItem = invById.get(itemId);
        if (!invItem) {
          recordAudit('security', freshUser.userId, freshUser.username, 'Blocked invalid inventory rain item', itemId);
          return { error: 'One or more selected pets are no longer in your inventory.', status: 404 as const };
        }
        if (escrowedIds.has(itemId)) {
          recordAudit('security', freshUser.userId, freshUser.username, 'Blocked escrowed inventory rain item', itemId);
          return { error: 'One or more selected pets are already in use.', status: 409 as const };
        }
        const resolved = resolveCatalogItem(invItem);
        if (!isItemVisibleUnderMinElve(resolved)) {
          return { error: 'Min 1 Elve mode is enabled. Items below 1 Elve cannot be used in Pet Rain.', status: 400 as const };
        }
        selectedItems.push(resolved);
      }

      freshUser.inventory = dedupeInventoryItems(
        (freshUser.inventory || []).filter((it) => it && !seenIds.has(it.id))
      );

      const totalValue = roundValue(selectedItems.reduce((sum, it) => sum + (Number(it.value) || 0), 0));
      const timeLabel = new Date(now).toISOString().slice(0, 16).replace('T', ' ');
      freshUser.history.unshift({
        timestamp: timeLabel,
        text: `Started Pet Rain (${selectedItems.length} pet${selectedItems.length === 1 ? '' : 's'}, ${totalValue} Value)`,
      });
      freshUser.history = freshUser.history.slice(0, 50);
      freshUser.updatedAt = now;
      usersStore.set(freshUser.userId, freshUser);
      persistUsers();

      const created: StoredRain = {
        id: nextRainId++,
        starterId: freshUser.userId,
        starterUsername: freshUser.username,
        starterAvatarUrl: ALLOWED_AVATAR_HOST_REGEX.test(avatarUrl) ? avatarUrl : '',
        items: selectedItems,
        totalValue,
        requireDeposit3Days,
        inventoryBacked: true,
        participants: [],
        status: 'open',
        createdAt: now,
        endsAt,
        durationMs,
      };
      rainsStore.set(created.id, created);
      persistRains();
      recordAudit(
        'giveaway',
        freshUser.userId,
        freshUser.username,
        `Started Pet Rain #${created.id}`,
        `${selectedItems.length} pet(s) (${totalValue} Val) | 3d deposit req: ${requireDeposit3Days ? 'Yes' : 'No'}`
      );
      return { rain: created, user: freshUser };
    });

    if ('error' in outcome) {
      res.status(outcome.status ?? 400).json({ error: outcome.error });
      return;
    }

    const { rain, user: updatedUser } = outcome;
    const safeUser = sanitizeUser(updatedUser);
    emitUserSocket(updatedUser.userId, 'inventory updated', { user: safeUser });

    scheduleRainTimer(rain);
    const safeRain = sanitizeRainForClient(rain);
    emitMatchSocket('new rain', safeRain);

    const rainChatMsg: ChatMessage = {
      id: `rain-${safeRain.id}-${crypto.randomBytes(4).toString('hex')}`,
      userid: updatedUser.userId,
      displayname: updatedUser.displayName || updatedUser.username,
      rank: getUserRank(updatedUser.userId),
      thumbnail: safeRain.starterAvatarUrl || `/api/avatar/${updatedUser.userId}`,
      message: `Started a Pet Rain (${safeRain.items.length} pet${safeRain.items.length === 1 ? '' : 's'}, ${safeRain.totalValue} Val)`,
      timestamp: Date.now(),
      rain: safeRain,
    };
    chatHistory.push(rainChatMsg);
    if (chatHistory.length > CHAT_HISTORY_LIMIT) {
      chatHistory.splice(0, chatHistory.length - CHAT_HISTORY_LIMIT);
    }
    persistChatHistory();
    emitMatchSocket('chat message', rainChatMsg);

    res.status(200).json({ status: 'ok', rain: safeRain, user: safeUser });
  });

  app.post('/api/admin/rain/end', async (req: Request, res: Response) => {
    const admin = requireAdminPanel(req, res);
    if (!admin) return;

    const rainId = Number(req.body?.rainId);
    if (!Number.isInteger(rainId) || rainId <= 0) {
      res.status(400).json({ error: 'Invalid Pet Rain ID.' });
      return;
    }
    const existing = rainsStore.get(rainId);
    if (!existing || existing.status !== 'open') {
      res.status(404).json({ error: 'Open Pet Rain not found.' });
      return;
    }
    await finalizeRain(rainId);
    res.status(200).json({ status: 'ok' });
  });

  app.post('/api/admin/rain/cancel', async (req: Request, res: Response) => {
    const admin = requireAdminPanel(req, res);
    if (!admin) return;

    const rainId = Number(req.body?.rainId);
    if (!Number.isInteger(rainId) || rainId <= 0) {
      res.status(400).json({ error: 'Invalid Pet Rain ID.' });
      return;
    }

    const preview = rainsStore.get(rainId);
    if (!preview || preview.status !== 'open') {
      res.status(404).json({ error: 'Open Pet Rain not found.' });
      return;
    }

    const cancelled = await withLocks([`rain:${rainId}`, `user:${preview.starterId}`], () => {
      const rain = rainsStore.get(rainId);
      if (!rain || rain.status !== 'open') return null;
      const t = rainTimers.get(rain.id);
      if (t) {
        clearTimeout(t);
        rainTimers.delete(rain.id);
      }
      const now = Date.now();
      const timeLabel = new Date(now).toISOString().slice(0, 16).replace('T', ' ');
      let refundedStarter: StoredUser | null = null;
      if (rain.inventoryBacked && Array.isArray(rain.items) && rain.items.length > 0) {
        const starter = usersStore.get(rain.starterId);
        if (starter) {
          awardItemsToUser(starter, rain.items);
          starter.history.unshift({
            timestamp: timeLabel,
            text: `Cancelled Pet Rain #${rain.id} — refunded ${rain.items.length} pet(s)`,
          });
          starter.history = starter.history.slice(0, 50);
          starter.updatedAt = now;
          usersStore.set(starter.userId, starter);
          persistUsers();
          refundedStarter = starter;
        }
      }
      rain.status = 'cancelled';
      rain.endedAt = now;
      rainsStore.set(rain.id, rain);
      persistRains();
      recordAudit(
        'admin',
        admin.userId,
        admin.username,
        `Cancelled Pet Rain #${rain.id}`,
        `${rain.items.length} pet(s)${refundedStarter ? ' (refunded)' : ''}`
      );
      return { rain, refundedStarter };
    });

    if (!cancelled) {
      res.status(404).json({ error: 'Open Pet Rain not found.' });
      return;
    }
    if (cancelled.refundedStarter) {
      emitUserSocket(cancelled.refundedStarter.userId, 'inventory updated', { user: sanitizeUser(cancelled.refundedStarter) });
    }
    syncChatRainState(cancelled.rain);
    const safeRain = sanitizeRainForClient(cancelled.rain);
    emitMatchSocket('rain ended', {
      rainId: safeRain.id,
      rain: safeRain,
      winners: [],
      cancelled: true,
      refunded: Boolean(cancelled.refundedStarter),
    });
    res.status(200).json({ status: 'ok', rain: safeRain });
  });

  app.get('/api/admin/pets', (req: Request, res: Response) => {
    const owner = requireAdminPanel(req, res);
    if (!owner) return;

    const q = typeof req.query.q === 'string' ? req.query.q.trim().toLowerCase() : '';
    const qTokens = q.replace(/-/g, ' ').split(/\s+/).filter(Boolean);
    const groups = qTokens.length > 0
      ? petBaseGroupsList.filter((g) => {
          const hay = `${g.name} ${g.category || 'pet'}`.toLowerCase().replace(/-/g, ' ');
          return qTokens.every((tok) => hay.includes(tok));
        })
      : petBaseGroupsList;
    const sortedGroups = [...groups].sort((a, b) => b.maxValue - a.maxValue || a.name.localeCompare(b.name));
    res.status(200).json({ petGroups: sortedGroups });
  });

  app.post('/api/admin/users/lookup', async (req: Request, res: Response) => {
    const owner = requireAdminPanel(req, res);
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
          totalWagered: 0,
          wins: 0,
          matchesPlayed: 0,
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
    const owner = requireAdminPanel(req, res);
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
      const hiddenPet = allSyncedPetValuesByCatalogId.get(catalogId);
      if (hiddenPet && siteStats.minOneElve && !isItemVisibleUnderMinElve(hiddenPet)) {
        res.status(400).json({ error: 'Min 1 Elve mode is enabled. Items below 1 Elve cannot be added.' });
        return;
      }
      res.status(404).json({ error: 'Pet not found in synced AMVGG values.' });
      return;
    }

    const actorRoleLabel = isOwnerUser(owner.userId) ? 'Owner' : 'Co-Owner';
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
      target.lastDepositAt = now;
      target.history.unshift({
        timestamp: timeLabel,
        text: `Received ${count}x ${catalogPet.name} from ${actorRoleLabel}`,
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
    emitUserSocket(outcome.target.userId, 'inventory updated', { user: sanitizeUser(outcome.target) });
    res.status(200).json({ status: 'ok', user: sanitizeUserForAdmin(outcome.target) });
  });

  app.post('/api/admin/inventory/remove', async (req: Request, res: Response) => {
    const owner = requireAdminPanel(req, res);
    if (!owner) return;

    const targetId = Number(req.body?.userId);
    const itemId = typeof req.body?.itemId === 'string' ? req.body.itemId.trim() : '';
    if (!Number.isSafeInteger(targetId) || targetId <= 0 || !itemId) {
      res.status(400).json({ error: 'Invalid user or item ID.' });
      return;
    }
    if (!isOwnerUser(owner.userId) && isOwnerUser(targetId)) {
      res.status(403).json({ error: 'Cannot modify the Owner inventory.' });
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
    emitUserSocket(outcome.target.userId, 'inventory updated', { user: sanitizeUser(outcome.target) });
    res.status(200).json({ status: 'ok', user: sanitizeUserForAdmin(outcome.target) });
  });

  app.post('/api/admin/inventory/clear', async (req: Request, res: Response) => {
    const owner = requireAdminPanel(req, res);
    if (!owner) return;

    const targetId = Number(req.body?.userId);
    if (!Number.isSafeInteger(targetId) || targetId <= 0) {
      res.status(400).json({ error: 'Invalid user ID.' });
      return;
    }
    if (!isOwnerUser(owner.userId) && isOwnerUser(targetId)) {
      res.status(403).json({ error: 'Cannot clear the Owner inventory.' });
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
    emitUserSocket(outcome.target.userId, 'inventory updated', { user: sanitizeUser(outcome.target) });
    res.status(200).json({ status: 'ok', user: sanitizeUserForAdmin(outcome.target) });
  });

  app.post('/api/admin/users/ban', async (req: Request, res: Response) => {
    const owner = requireAdminPanel(req, res);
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
    if (!isOwnerUser(owner.userId) && (targetId === owner.userId || isCoOwnerUser(targetId))) {
      res.status(403).json({ error: 'Co-Owners cannot ban the Owner or other Co-Owners.' });
      return;
    }
    const banRoleLabel = isOwnerUser(owner.userId) ? 'Owner' : 'Co-Owner';

    const outcome = await withLocks([`user:${targetId}`], () => {
      const target = usersStore.get(targetId);
      if (!target) {
        return { error: 'User not found.', status: 404 as const };
      }
      target.banned = banned;
      target.banReason = banned ? reason || `Banned by ${banRoleLabel}` : '';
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
      disconnectBannedUser(outcome.target.userId, outcome.target.banReason || `Banned by ${banRoleLabel}`);
    }

    res.status(200).json({ status: 'ok', user: sanitizeUserForAdmin(outcome.target) });
  });

  app.post('/api/admin/users/mute', async (req: Request, res: Response) => {
    const owner = requireAdminPanel(req, res);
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
    if (!isOwnerUser(owner.userId) && (targetId === owner.userId || isCoOwnerUser(targetId))) {
      res.status(403).json({ error: 'Co-Owners cannot mute themselves or other Co-Owners.' });
      return;
    }
    const muteRoleLabel = isOwnerUser(owner.userId) ? 'Owner' : 'Co-Owner';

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
      target.muteReason = mutedUntil !== 0 ? reason || `Muted by ${muteRoleLabel}` : '';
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

  app.post('/api/chat/mute', async (req: Request, res: Response) => {
    const actor = getAuthenticatedUserFromRequest(req);
    if (!actor) {
      res.status(401).json({ error: 'Authentication required.' });
      return;
    }
    const actorIsOwner = isOwnerUser(actor.userId);
    const actorIsCoOwner = isCoOwnerUser(actor.userId);
    const actorIsAdmin = actorIsOwner || actorIsCoOwner;
    const actorIsMod = isModUser(actor.userId);
    if (!actorIsAdmin && !actorIsMod) {
      recordAudit('security', actor.userId, actor.username, 'Blocked mod mute access', 'POST /api/chat/mute');
      res.status(403).json({ error: 'Chat Mod permissions required.' });
      return;
    }
    if (!checkRateLimit(`modmute:${actor.userId}`, 40)) {
      res.status(429).json({ error: 'Too many requests. Please slow down.' });
      return;
    }

    const targetId = Number(req.body?.userId);
    const durationMinutes = Number(req.body?.durationMinutes);
    const reason = typeof req.body?.reason === 'string' ? req.body.reason.trim().slice(0, 160) : '';

    if (!Number.isSafeInteger(targetId) || targetId <= 0 || !Number.isFinite(durationMinutes)) {
      res.status(400).json({ error: 'Invalid mute parameters.' });
      return;
    }
    if (targetId === actor.userId) {
      res.status(400).json({ error: 'You cannot mute yourself.' });
      return;
    }
    if (isOwnerUser(targetId)) {
      res.status(400).json({ error: 'Cannot mute the Owner account.' });
      return;
    }
    if (!actorIsOwner && isCoOwnerUser(targetId)) {
      res.status(403).json({ error: 'Only the Owner can mute a Co-Owner.' });
      return;
    }
    if (!actorIsAdmin && isModUser(targetId)) {
      res.status(403).json({ error: 'Chat Mods cannot mute other Chat Mods.' });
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
      target.muteReason =
        mutedUntil !== 0
          ? reason || (actorIsOwner ? 'Muted by Owner' : actorIsCoOwner ? 'Muted by Co-Owner' : 'Muted by Chat Mod')
          : '';
      target.updatedAt = Date.now();
      usersStore.set(target.userId, target);
      persistUsers();
      recordAudit(
        'chat',
        actor.userId,
        actor.username,
        `${label}: ${target.username}`,
        target.muteReason || 'Chat moderation'
      );
      return { target };
    });

    if ('error' in outcome) {
      res.status(outcome.status ?? 400).json({ error: outcome.error });
      return;
    }
    const isMuted = outcome.target.mutedUntil === -1 || (outcome.target.mutedUntil || 0) > Date.now();
    res.status(200).json({
      status: 'ok',
      userId: outcome.target.userId,
      mutedUntil: outcome.target.mutedUntil || 0,
      isMuted,
    });
  });

  app.post('/api/admin/users/mod', async (req: Request, res: Response) => {
    const admin = requireAdminPanel(req, res);
    if (!admin) return;
    const actorIsOwner = isOwnerUser(admin.userId);

    let targetId = Number(req.body?.userId);
    const rawUsername = typeof req.body?.username === 'string' ? req.body.username.trim() : '';
    const rawRole = typeof req.body?.role === 'string' ? req.body.role.trim().toLowerCase() : '';
    const requestedRole: 'coowner' | 'mod' | 'user' =
      rawRole === 'coowner'
        ? 'coowner'
        : rawRole === 'mod'
        ? 'mod'
        : rawRole === 'user'
        ? 'user'
        : Boolean(req.body?.isMod)
        ? 'mod'
        : 'user';

    if (!actorIsOwner && requestedRole === 'coowner') {
      res.status(403).json({ error: 'Only the Owner can assign Co-Owner.' });
      return;
    }

    if ((!Number.isSafeInteger(targetId) || targetId <= 0) && rawUsername) {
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
        targetId = rbxUser.id;
        if (!usersStore.get(targetId)) {
          const avatarUrl = await fetchRobloxAvatarUrl(rbxUser.id);
          const now = Date.now();
          await withLocks([`user:${rbxUser.id}`], () => {
            if (!usersStore.get(rbxUser.id)) {
              usersStore.set(rbxUser.id, {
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
                totalWagered: 0,
                wins: 0,
                matchesPlayed: 0,
                inventory: [],
                history: [],
                createdAt: now,
                updatedAt: now,
              });
              persistUsers();
            }
          });
        }
      } catch {
        res.status(502).json({ error: 'Could not look up Roblox user right now.' });
        return;
      }
    }

    if (!Number.isSafeInteger(targetId) || targetId <= 0) {
      res.status(400).json({ error: 'Invalid user ID or username.' });
      return;
    }
    if (isOwnerUser(targetId)) {
      res.status(400).json({ error: 'Owner accounts already have full permissions.' });
      return;
    }

    const outcome = await withLocks([`user:${targetId}`], () => {
      const target = usersStore.get(targetId);
      if (!target) {
        return { error: 'User not found.', status: 404 as const };
      }
      if (!actorIsOwner && target.role === 'coowner') {
        return { error: 'Only the Owner can change a Co-Owner role.', status: 403 as const };
      }
      const prevRole = target.role || 'user';
      target.role = requestedRole;
      target.updatedAt = Date.now();
      usersStore.set(target.userId, target);
      persistUsers();

      let chatChanged = false;
      const newRank = requestedRole === 'coowner' ? 4 : requestedRole === 'mod' ? 1 : 0;
      for (const msg of chatHistory) {
        if (msg.userid === target.userId && msg.rank !== 3 && msg.rank !== newRank) {
          msg.rank = newRank;
          chatChanged = true;
        }
      }
      if (chatChanged) {
        persistChatHistory();
      }
      const auditAction =
        requestedRole === 'coowner'
          ? `Granted Co-Owner role: ${target.username}`
          : requestedRole === 'mod'
          ? `Granted Chat Mod role: ${target.username}`
          : prevRole === 'coowner'
          ? `Removed Co-Owner role: ${target.username}`
          : `Removed Chat Mod role: ${target.username}`;
      recordAudit('admin', admin.userId, admin.username, auditAction, `User ID ${target.userId}`);
      return { target, chatChanged };
    });

    if ('error' in outcome) {
      res.status(outcome.status ?? 400).json({ error: outcome.error });
      return;
    }
    if (outcome.chatChanged) {
      emitMatchSocket('chat history', chatHistory);
    }
    res.status(200).json({ status: 'ok', user: sanitizeUserForAdmin(outcome.target) });
  });

  app.post('/api/admin/matches/cancel', async (req: Request, res: Response) => {
    const owner = requireAdminPanel(req, res);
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
        awardItemsToUser(starter, match.starterItems);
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
    const owner = requireAdminPanel(req, res);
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

  app.get('/api/admin/backup/export', (req: Request, res: Response) => {
    const owner = requireAdminPanel(req, res);
    if (!owner) return;

    const actorIsOwner = isOwnerUser(owner.userId);
    const { coinflipTax: _omittedTax, ...statsWithoutTax } = siteStats;
    const exportStats = actorIsOwner ? siteStats : statsWithoutTax;
    const dateStamp = new Date().toISOString().slice(0, 10);
    const snapshot = {
      format: 'admluck-backup',
      version: 1,
      exportedAt: Date.now(),
      stores: {
        users: Object.fromEntries(usersStore.entries()),
        matches: Array.from(matchesStore.values()),
        giveaways: Array.from(giveawaysStore.values()),
        rains: Array.from(rainsStore.values()),
        jackpot: {
          nextJackpotRoundId,
          current: currentJackpotRound,
          history: jackpotHistory.slice(0, JACKPOT_HISTORY_LIMIT),
        },
        blackjack: {
          nextBlackjackId,
          matches: Array.from(blackjackStore.values()).sort((a, b) => b.id - a.id).slice(0, 120),
        },
        rps: {
          nextRpsId,
          matches: Array.from(rpsStore.values()).sort((a, b) => b.id - a.id).slice(0, 120),
        },
        chat: chatHistory.slice(-CHAT_HISTORY_LIMIT),
        audit: auditLogs.slice(0, AUDIT_HISTORY_LIMIT),
        stats: exportStats,
        botSettings,
        announcement: activeAnnouncement,
      },
    };
    recordAudit('admin', owner.userId, owner.username, 'Exported site backup', `${usersStore.size} users, ${matchesStore.size} matches`);
    res.setHeader('Content-Type', 'application/json; charset=utf-8');
    res.setHeader('Content-Disposition', `attachment; filename="admluck-backup-${dateStamp}.json"`);
    res.setHeader('Cache-Control', 'no-store');
    res.status(200).send(JSON.stringify(snapshot, null, 2));
  });

  app.post(
    '/api/admin/backup/import',
    (req: Request, res: Response, next: NextFunction) => {
      const owner = requireAdminPanel(req, res);
      if (!owner) return;
      (req as Request & { __ownerUser?: StoredUser }).__ownerUser = owner;
      next();
    },
    express.json({ limit: '10mb' }),
    async (req: Request, res: Response) => {
      const owner = (req as Request & { __ownerUser?: StoredUser }).__ownerUser || requireAdminPanel(req, res);
      if (!owner) return;
      const actorIsOwner = isOwnerUser(owner.userId);

      const body = req.body as {
        format?: unknown;
        version?: unknown;
        stores?: Record<string, unknown>;
      };
      if (!body || body.format !== 'admluck-backup' || !body.stores || typeof body.stores !== 'object' || Array.isArray(body.stores)) {
        res.status(400).json({ error: 'Invalid backup file. Export a backup from the Owner Panel first.' });
        return;
      }

      const stores = body.stores;
      const rawUsers = stores.users;
      if (!rawUsers || typeof rawUsers !== 'object' || Array.isArray(rawUsers)) {
        res.status(400).json({ error: 'Backup is missing valid user data.' });
        return;
      }
      const userEntries = Object.entries(rawUsers as Record<string, unknown>);
      if (userEntries.length > 50000) {
        res.status(400).json({ error: 'Backup contains too many users.' });
        return;
      }

      const sanitizedUsers: Record<string, StoredUser> = {};
      for (const [key, val] of userEntries) {
        if (!val || typeof val !== 'object' || Array.isArray(val)) continue;
        const u = val as Partial<StoredUser>;
        if (typeof u.userId !== 'number' || !Number.isInteger(u.userId) || u.userId <= 0) continue;
        if (typeof u.username !== 'string' || !u.username.trim()) continue;
        sanitizedUsers[String(u.userId || key)] = {
          ...(u as StoredUser),
          userId: u.userId,
          username: u.username.trim().slice(0, 40),
          displayName: typeof u.displayName === 'string' && u.displayName.trim() ? u.displayName.trim().slice(0, 40) : u.username.trim().slice(0, 40),
          role: isOwnerUser(u.userId)
            ? 'owner'
            : u.role === 'coowner'
            ? 'coowner'
            : u.role === 'mod'
            ? 'mod'
            : 'user',
          banned: Boolean(u.banned) && !isOwnerUser(u.userId),
          mutedUntil: !isOwnerUser(u.userId) && typeof u.mutedUntil === 'number' ? u.mutedUntil : 0,
          inventory: dedupeInventoryItems((Array.isArray(u.inventory) ? u.inventory : []).filter((it) => it && it.catalogId !== 'lucknotes')),
          history: Array.isArray(u.history) ? u.history : [],
        };
      }
      // Keep the importing admin's account present so they stay signed in
      if (!sanitizedUsers[String(owner.userId)]) {
        sanitizedUsers[String(owner.userId)] = {
          ...owner,
          role: actorIsOwner ? 'owner' : 'coowner',
          banned: false,
          mutedUntil: 0,
        };
      }

      const preservedSessions = Object.fromEntries(sessionsStore.entries());
      const validMatches = Array.isArray(stores.matches) ? stores.matches.slice(-5000) : Array.from(matchesStore.values());
      const validGiveaways = Array.isArray(stores.giveaways) ? stores.giveaways.slice(-2000) : Array.from(giveawaysStore.values());
      const validRains = Array.isArray(stores.rains) ? stores.rains.slice(-500) : Array.from(rainsStore.values());
      const validChat = Array.isArray(stores.chat) ? stores.chat.slice(-CHAT_HISTORY_LIMIT) : chatHistory.slice(-CHAT_HISTORY_LIMIT);
      const validAudit = Array.isArray(stores.audit) ? stores.audit.slice(0, AUDIT_HISTORY_LIMIT) : auditLogs.slice(0, AUDIT_HISTORY_LIMIT);
      const validJackpot =
        stores.jackpot && typeof stores.jackpot === 'object' && !Array.isArray(stores.jackpot)
          ? stores.jackpot
          : { nextJackpotRoundId, current: currentJackpotRound, history: jackpotHistory.slice(0, JACKPOT_HISTORY_LIMIT) };
      const validBlackjack =
        stores.blackjack && typeof stores.blackjack === 'object' && !Array.isArray(stores.blackjack)
          ? stores.blackjack
          : { nextBlackjackId, matches: Array.from(blackjackStore.values()).slice(0, 120) };
      const validRps =
        stores.rps && typeof stores.rps === 'object' && !Array.isArray(stores.rps)
          ? stores.rps
          : { nextRpsId, matches: Array.from(rpsStore.values()).slice(0, 120) };
      const rawStats =
        stores.stats && typeof stores.stats === 'object' && !Array.isArray(stores.stats)
          ? (stores.stats as SiteStats)
          : siteStats;
      const validStats = actorIsOwner
        ? rawStats
        : {
            ...rawStats,
            coinflipTax: getCoinflipTaxSettings(),
          };
      const validBotSettings =
        stores.botSettings && typeof stores.botSettings === 'object' && !Array.isArray(stores.botSettings)
          ? stores.botSettings
          : botSettings;
      const validAnnouncement =
        stores.announcement !== undefined
          ? normalizeSiteAnnouncement(stores.announcement)
          : activeAnnouncement;

      try {
        clearJackpotTimers();
        clearBlackjackTurnTimers();
        clearAllRpsTimers();
        clearRainTimers();
        for (const t of coinflipFinalizeTimers.values()) {
          clearTimeout(t);
        }
        coinflipFinalizeTimers.clear();

        writeJsonAtomic(USERS_FILE, sanitizedUsers);
        writeJsonAtomic(SESSIONS_FILE, preservedSessions);
        writeJsonAtomic(MATCHES_FILE, validMatches);
        writeJsonAtomic(GIVEAWAYS_FILE, validGiveaways);
        writeJsonAtomic(RAINS_FILE, validRains);
        writeJsonAtomic(JACKPOT_FILE, validJackpot);
        writeJsonAtomic(BLACKJACK_FILE, validBlackjack);
        writeJsonAtomic(RPS_FILE, validRps);
        writeJsonAtomic(CHAT_FILE, validChat);
        writeJsonAtomic(AUDIT_FILE, validAudit);
        writeJsonAtomic(STATS_FILE, validStats);
        writeJsonAtomic(BOT_SETTINGS_FILE, validBotSettings);
        writeJsonAtomic(ANNOUNCEMENT_FILE, validAnnouncement);

        loadPersistentStores();
        loadBotSettings();
        loadAnnouncement();
        emitMatchSocket('announcement updated', activeAnnouncement);
        emitMatchSocket('min elve updated', { minOneElve: Boolean(siteStats.minOneElve) });
        syncUserInventoryValues();
        for (const r of rainsStore.values()) {
          if (r.status === 'open') {
            scheduleRainTimer(r);
          }
        }
        for (const m of rpsStore.values()) {
          if (m.status === 'choosing') {
            scheduleRpsRoundTimer(m);
          } else if (m.status === 'revealing') {
            scheduleRpsRevealTimer(m);
          }
        }

        for (const key of REMOTE_STORE_KEYS) {
          const filePath = REMOTE_STORE_FILES[key];
          if (fs.existsSync(filePath)) {
            queueRemoteSave(key, JSON.parse(fs.readFileSync(filePath, 'utf-8')));
          }
        }
        await flushRemoteSaves();

        recordAudit(
          'admin',
          owner.userId,
          owner.username,
          'Imported site backup',
          `Restored ${usersStore.size} users and ${matchesStore.size} matches`
        );
        res.status(200).json({
          status: 'ok',
          restored: {
            users: usersStore.size,
            matches: matchesStore.size,
            giveaways: giveawaysStore.size,
          },
        });
      } catch (err) {
        console.error('[backup] Import failed:', err);
        res.status(500).json({ error: 'Could not apply backup file.' });
      }
    }
  );

  // Always return clean JSON for unknown /api routes
  app.use('/api', (_req: Request, res: Response) => {
    res.status(404).json({ error: 'Not found.' });
  });

  const httpServer = http.createServer(app);
  httpServer.on('error', (err) => {
    console.error(`[server] HTTP server error on port ${PORT}:`, err);
    process.exit(1);
  });

  if (isProd) {
    const distDir = path.resolve(__dirname, 'dist');
    const distIndex = path.join(distDir, 'index.html');
    if (fs.existsSync(distDir)) {
      app.use(express.static(distDir));
    }
    app.get('*', (_req: Request, res: Response) => {
      if (fs.existsSync(distIndex)) {
        res.sendFile(distIndex);
      } else {
        res.status(503).send('Application bundle not found. Run npm run build first.');
      }
    });
  } else {
    const hmrDisabled = process.env.DISABLE_HMR === 'true';
    const vite = await createViteServer({
      server: {
        middlewareMode: true,
        hmr: hmrDisabled ? false : { server: httpServer },
        ws: hmrDisabled ? false : undefined,
      },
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

  app.use((err: unknown, req: Request, res: Response, _next: NextFunction) => {
    const status =
      typeof (err as { status?: number })?.status === 'number'
        ? (err as { status: number }).status
        : 500;
    const isJsonSyntax = err instanceof SyntaxError;
    console.error(`[server] Error on ${req.method} ${req.path}:`, err);
    if (res.headersSent) return;
    if (req.path.startsWith('/api')) {
      res.status(isJsonSyntax ? 400 : status).json({
        error: isJsonSyntax ? 'Invalid request payload.' : 'Internal server error.',
      });
    } else {
      res.status(isJsonSyntax ? 400 : status).send('Something went wrong.');
    }
  });

  const io = new SocketIOServer(httpServer, {
    cors: {
      origin: false,
    },
    maxHttpBufferSize: 16 * 1024,
    allowRequest: (req, callback) => {
      const originHeader = req.headers.origin;
      if (typeof originHeader === 'string' && originHeader.length > 0) {
        const allowed = isOriginAllowedForRequest(originHeader, req);
        callback(allowed ? null : 'Forbidden origin', allowed);
        return;
      }
      callback(null, true);
    },
    pingInterval: 25000,
    pingTimeout: 20000,
    transports: ['polling', 'websocket'],
  });

  emitMatchSocket = (event: string, payload: unknown) => {
    io.emit(event, payload);
  };

  emitUserSocket = (targetUserId: number, event: string, payload: unknown) => {
    for (const sock of io.sockets.sockets.values()) {
      if (sock.data && sock.data.userId === targetUserId) {
        sock.emit(event, payload);
      }
    }
  };

  const lastMessageAt = new Map<string, number>();
  const lastMessageAtByUser = new Map<number, number>();
  const socketsPerIp = new Map<string, number>();

  getOnlineCount = () => io.sockets.sockets.size;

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
    for (const r of rainsStore.values()) {
      if (r.status === 'open') {
        scheduleRainTimer(r);
      }
    }
    if (currentJackpotRound) {
      if (currentJackpotRound.status === 'countdown') {
        scheduleJackpotCountdown(currentJackpotRound);
      } else if (currentJackpotRound.status === 'spinning') {
        void finalizeJackpotRound(currentJackpotRound.id);
      }
    }
    for (const m of matchesStore.values()) {
      if (m.status === 'flipping') {
        scheduleCoinflipFinalize(m);
      }
    }
    for (const m of blackjackStore.values()) {
      if (m.status === 'playing') {
        scheduleBlackjackTurnTimer(m);
      } else if (m.status === 'starting') {
        scheduleBlackjackStartTimer(m);
      }
    }
    for (const m of rpsStore.values()) {
      if (m.status === 'choosing') {
        scheduleRpsRoundTimer(m);
      } else if (m.status === 'revealing') {
        scheduleRpsRevealTimer(m);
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
      const trackedId = Number(s.data?.userId || 0);
      const sockUser = trackedId === userId ? { userId } : resolveUserFromSocket(s);
      if (sockUser && sockUser.userId === userId) {
        s.emit('force logout', { reason });
        s.disconnect(true);
      }
    }
  };

  io.on('connection', async (socket) => {
    const rawXf = socket.handshake.headers['x-forwarded-for'];
    const socketIp =
      (typeof rawXf === 'string' && rawXf.split(',').pop()?.trim()) ||
      socket.handshake.address ||
      'unknown';
    const currentIpSockets = socketsPerIp.get(socketIp) || 0;
    if (currentIpSockets >= MAX_SOCKETS_PER_IP) {
      socket.disconnect(true);
      return;
    }
    socketsPerIp.set(socketIp, currentIpSockets + 1);
    let ipReleased = false;
    const releaseSocketIp = () => {
      if (ipReleased) return;
      ipReleased = true;
      const count = (socketsPerIp.get(socketIp) || 1) - 1;
      if (count <= 0) socketsPerIp.delete(socketIp);
      else socketsPerIp.set(socketIp, count);
    };

    const connectedUser = resolveUserFromSocket(socket);
    if (connectedUser) {
      socket.data.userId = connectedUser.userId;
      if (connectedUser.banned && !isOwnerUser(connectedUser.userId)) {
        socket.emit('force logout', { reason: connectedUser.banReason || 'Your account has been banned.' });
        releaseSocketIp();
        socket.disconnect(true);
        return;
      }
    }
    emitOnlineCount();
    if (connectedUser && !ALLOWED_AVATAR_HOST_REGEX.test(connectedUser.avatarUrl)) {
      await ensureUserAvatar(connectedUser);
    }
    const clientChatHistory = siteStats.minOneElve
      ? chatHistory.filter((msg) => {
          if (msg.giveaway && !isItemVisibleUnderMinElve(msg.giveaway.item)) return false;
          if (msg.rain && Array.isArray(msg.rain.items) && msg.rain.items.length > 0) {
            return msg.rain.items.some(isItemVisibleUnderMinElve);
          }
          return true;
        })
      : chatHistory;
    socket.emit('chat history', clientChatHistory);
    socket.emit('announcement updated', activeAnnouncement);
    socket.emit('min elve updated', { minOneElve: Boolean(siteStats.minOneElve) });

    socket.on('count users', () => {
      socket.emit('count users', io.sockets.sockets.size);
    });

    socket.on('chat message', async (rawPayload: unknown) => {
      let rawMessage: unknown = rawPayload;
      let overrideToken: unknown;
      let rawReplyToId: unknown;
      if (rawPayload && typeof rawPayload === 'object' && !Array.isArray(rawPayload)) {
        const obj = rawPayload as { message?: unknown; token?: unknown; replyToId?: unknown };
        rawMessage = obj.message;
        overrideToken = obj.token;
        rawReplyToId = obj.replyToId;
      }

      const user = resolveUserFromSocket(socket, overrideToken);
      if (!user) {
        socket.emit('chat error', 'You need to log in to send messages');
        return;
      }
      socket.data.userId = user.userId;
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

      // Strip invisible control and bidirectional override characters to prevent UI spoofing
      const sanitizedRaw = rawMessage.replace(/[\u0000-\u001F\u007F\u202A-\u202E\u2066-\u2069]/g, '');
      const trimmed = sanitizedRaw.trim().slice(0, 200);
      if (!trimmed) {
        return;
      }

      const prevAtSocket = lastMessageAt.get(socket.id) || 0;
      const prevAtUser = lastMessageAtByUser.get(user.userId) || 0;
      if (now - prevAtSocket < CHAT_COOLDOWN_MS || now - prevAtUser < CHAT_COOLDOWN_MS) {
        socket.emit('chat error', 'Please wait a moment before sending another message.');
        return;
      }
      lastMessageAt.set(socket.id, now);
      lastMessageAtByUser.set(user.userId, now);

      const avatarUrl = await ensureUserAvatar(user);
      const filteredMessage = filterChatMessage(trimmed);

      let replyTo: ChatReplyPayload | undefined;
      if (typeof rawReplyToId === 'string' && rawReplyToId.trim().length > 0 && rawReplyToId.trim().length <= 128) {
        const targetId = rawReplyToId.trim();
        const targetMsg = chatHistory.find((m) => m.id === targetId && !m.giveaway);
        if (targetMsg) {
          replyTo = {
            id: targetMsg.id,
            userid: targetMsg.userid,
            displayname: targetMsg.displayname,
            message: String(targetMsg.message || '').slice(0, 100),
          };
        }
      }

      const chatMsg: ChatMessage = {
        id: crypto.randomUUID(),
        userid: user.userId,
        displayname: user.username,
        rank: getUserRank(user.userId),
        thumbnail: ALLOWED_AVATAR_HOST_REGEX.test(avatarUrl) ? avatarUrl : '',
        message: filteredMessage,
        timestamp: now,
        ...(replyTo ? { replyTo } : {}),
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
      releaseSocketIp();
      emitOnlineCount();
    });
  });

  const storageStatus = getStorageStatus();
  if (!storageStatus.isPersistent) {
    console.warn(`[storage] ${storageStatus.warning}`);
  }

  let isShuttingDown = false;
  const shutdown = async (signal: string) => {
    if (isShuttingDown) return;
    isShuttingDown = true;
    console.log(`[server] Received ${signal}, flushing state and shutting down...`);
    try {
      persistUsers();
      persistSessions();
      persistMatches();
      persistGiveaways();
      persistJackpot();
      persistBlackjack();
      persistChatHistory();
      persistStats();
      persistAuditLogs();
      persistBotSettings();
      persistAnnouncement();
      await flushRemoteSaves();
    } catch (err) {
      console.error('[server] Error flushing state on shutdown:', err);
    }
    clearJackpotTimers();
    clearBlackjackTurnTimers();
    for (const t of coinflipFinalizeTimers.values()) {
      clearTimeout(t);
    }
    coinflipFinalizeTimers.clear();
    if (dbPool) {
      try {
        await dbPool.end();
      } catch {
        // ignore close error
      }
    }
    io.close(() => {
      httpServer.close(() => process.exit(0));
    });
    setTimeout(() => process.exit(0), 5000).unref();
  };
  process.once('SIGTERM', () => { void shutdown('SIGTERM'); });
  process.once('SIGINT', () => { void shutdown('SIGINT'); });

  httpServer.listen(PORT, '0.0.0.0', () => {
    console.log(`Server listening on http://localhost:${PORT} (storage: ${storageStatus.label}, data dir: ${DATA_DIR})`);
  });
}

startServer().catch((err) => {
  console.error('Failed to start server:', err);
  process.exit(1);
});
