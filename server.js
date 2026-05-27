/**
 * ═══════════════════════════════════════════════════════════════
 *  DSB-27  ·  Community Server  v1.0
 *  Real-time chat + file sharing + profiles
 *
 *  ENV VARS (Render dashboard)
 *  ───────────────────────────
 *  DATABASE_URL          Render PostgreSQL URL
 *  CLOUDINARY_CLOUD_NAME your cloudinary cloud name
 *  CLOUDINARY_API_KEY    your cloudinary api key
 *  CLOUDINARY_API_SECRET your cloudinary api secret
 *  ALLOWED_ORIGIN        your netlify URL or *
 *  PORT                  (auto-set by Render)
 *  SELF_URL              your render URL for keep-alive
 */

'use strict';

const express    = require('express');
const http       = require('http');
const https      = require('https');
const cors       = require('cors');
const compression = require('compression');
const rateLimit  = require('express-rate-limit');
const { Server } = require('socket.io');
const { Pool }   = require('pg');
const cloudinary = require('cloudinary').v2;
const multer     = require('multer');
const path       = require('path');

const app    = express();
const server = http.createServer(app);
const PORT   = process.env.PORT || 4000;
const ORIGIN = process.env.ALLOWED_ORIGIN || '*';
const VERSION = '1.0.0';
const START_TIME = Date.now();

// ════════════════════════════════════════════════════════════════
//  CLOUDINARY SETUP
// ════════════════════════════════════════════════════════════════
cloudinary.config({
  cloud_name: process.env.CLOUDINARY_CLOUD_NAME,
  api_key   : process.env.CLOUDINARY_API_KEY,
  api_secret: process.env.CLOUDINARY_API_SECRET,
});

// Multer — memory storage, then upload to Cloudinary
const upload = multer({
  storage: multer.memoryStorage(),
  limits : { fileSize: 20 * 1024 * 1024 }, // 20MB max
  fileFilter: (req, file, cb) => {
    const allowed = [
      'image/jpeg', 'image/png', 'image/gif', 'image/webp',
      'application/pdf',
      'application/msword',
      'application/vnd.openxmlformats-officedocument.wordprocessingml.document',
      'text/plain',
    ];
    if (allowed.includes(file.mimetype)) cb(null, true);
    else cb(new Error('File type not allowed'));
  },
});

// ════════════════════════════════════════════════════════════════
//  DATABASE
// ════════════════════════════════════════════════════════════════
const pool = new Pool({
  connectionString: process.env.DATABASE_URL,
  ssl: process.env.DATABASE_URL ? { rejectUnauthorized: false } : false,
  max: 5,
});

async function initDB() {
  await pool.query(`
    -- User profiles
    CREATE TABLE IF NOT EXISTS profiles (
      uid         TEXT PRIMARY KEY,
      name        TEXT NOT NULL DEFAULT 'Agent',
      avatar      TEXT DEFAULT '',
      bio         TEXT DEFAULT '',
      exam        TEXT DEFAULT 'JEE',
      badge       TEXT DEFAULT '🔥',
      xp          INTEGER DEFAULT 0,
      created_at  TIMESTAMPTZ DEFAULT NOW(),
      last_seen   TIMESTAMPTZ DEFAULT NOW()
    );

    -- Chat rooms (global channels)
    CREATE TABLE IF NOT EXISTS rooms (
      id          TEXT PRIMARY KEY,
      name        TEXT NOT NULL,
      description TEXT DEFAULT '',
      created_at  TIMESTAMPTZ DEFAULT NOW()
    );

    -- Messages
    CREATE TABLE IF NOT EXISTS messages (
      id          BIGSERIAL PRIMARY KEY,
      room_id     TEXT NOT NULL,
      sender_uid  TEXT NOT NULL,
      sender_name TEXT NOT NULL,
      sender_avatar TEXT DEFAULT '',
      type        TEXT DEFAULT 'text',   -- text | image | file
      content     TEXT NOT NULL,         -- text or file URL
      file_name   TEXT DEFAULT '',       -- original filename
      file_type   TEXT DEFAULT '',       -- mime type
      created_at  TIMESTAMPTZ DEFAULT NOW()
    );
    CREATE INDEX IF NOT EXISTS messages_room_idx ON messages(room_id, created_at DESC);

    -- Default rooms
    INSERT INTO rooms (id, name, description) VALUES
      ('general',  '⚡ General',     'Talk about anything')
    ON CONFLICT DO NOTHING;
    INSERT INTO rooms (id, name, description) VALUES
      ('jee',      '📐 JEE',         'Physics, Chemistry, Maths')
    ON CONFLICT DO NOTHING;
    INSERT INTO rooms (id, name, description) VALUES
      ('neet',     '🧬 NEET',        'Biology, Chemistry, Physics')
    ON CONFLICT DO NOTHING;
    INSERT INTO rooms (id, name, description) VALUES
      ('resources','📚 Resources',   'Share notes, PDFs, links')
    ON CONFLICT DO NOTHING;
    INSERT INTO rooms (id, name, description) VALUES
      ('off-topic','🎮 Off-Topic',   'Memes, games, chill')
    ON CONFLICT DO NOTHING;
  `);
  console.log('✅  Community DB ready');
}

// ════════════════════════════════════════════════════════════════
//  MIDDLEWARE
// ════════════════════════════════════════════════════════════════
app.set('trust proxy', 1);
app.use(compression());
app.use(express.json({ limit: '1mb' }));
app.use(cors({ origin: ORIGIN, methods: ['GET','POST','PUT','DELETE','OPTIONS'] }));
app.options('*', cors());

const limiter = rateLimit({ windowMs: 60_000, max: 120 });
app.use('/api/', limiter);

// ════════════════════════════════════════════════════════════════
//  SOCKET.IO  — real-time engine
// ════════════════════════════════════════════════════════════════
const io = new Server(server, {
  cors       : { origin: ORIGIN, methods: ['GET','POST'] },
  pingTimeout: 60000,
  maxHttpBufferSize: 5e6,
});

// Track online users: uid → { name, avatar, roomId, socketId }
const onlineUsers = new Map();

io.on('connection', (socket) => {
  console.log(`[socket] connect ${socket.id}`);

  // ── Join a room ──────────────────────────────────────────────
  socket.on('join', async ({ uid, name, avatar, roomId }) => {
    if (!uid || !roomId) return;

    // Leave previous room
    const prev = onlineUsers.get(uid);
    if (prev?.roomId) socket.leave(prev.roomId);

    socket.join(roomId);
    onlineUsers.set(uid, { name: name || 'Agent', avatar: avatar || '', roomId, socketId: socket.id });

    // Update last_seen
    try {
      await pool.query(
        `INSERT INTO profiles (uid, name, avatar, last_seen)
         VALUES ($1,$2,$3,NOW())
         ON CONFLICT (uid) DO UPDATE SET name=$2, avatar=$3, last_seen=NOW()`,
        [uid, name || 'Agent', avatar || '']
      );
    } catch (e) {}

    // Send last 50 messages to the joining user
    try {
      const { rows } = await pool.query(
        `SELECT * FROM messages WHERE room_id=$1 ORDER BY created_at DESC LIMIT 50`,
        [roomId]
      );
      socket.emit('history', rows.reverse());
    } catch (e) { socket.emit('history', []); }

    // Broadcast online count
    io.to(roomId).emit('online', getRoomOnline(roomId));
    socket.emit('joined', { roomId, uid });
  });

  // ── Send text message ────────────────────────────────────────
  socket.on('message', async ({ uid, roomId, content }) => {
    if (!uid || !roomId || !content?.trim()) return;
    const user = onlineUsers.get(uid);
    if (!user) return;

    // Basic content filter
    if (containsBadContent(content)) {
      socket.emit('error', { message: '⚠️ Message blocked — inappropriate content detected' });
      return;
    }

    const msg = {
      room_id      : roomId,
      sender_uid   : uid,
      sender_name  : user.name,
      sender_avatar: user.avatar,
      type         : 'text',
      content      : content.trim().slice(0, 2000),
      file_name    : '',
      file_type    : '',
    };

    try {
      const { rows } = await pool.query(
        `INSERT INTO messages (room_id,sender_uid,sender_name,sender_avatar,type,content,file_name,file_type)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8) RETURNING *`,
        [msg.room_id,msg.sender_uid,msg.sender_name,msg.sender_avatar,msg.type,msg.content,msg.file_name,msg.file_type]
      );
      io.to(roomId).emit('message', rows[0]);

      // XP for sending a message
      await pool.query(
        `UPDATE profiles SET xp = xp + 1 WHERE uid = $1`, [uid]
      );
    } catch (e) { console.error('[message]', e.message); }
  });

  // ── Typing indicator ─────────────────────────────────────────
  socket.on('typing', ({ uid, roomId, name }) => {
    socket.to(roomId).emit('typing', { uid, name });
  });
  socket.on('stop_typing', ({ uid, roomId }) => {
    socket.to(roomId).emit('stop_typing', { uid });
  });

  // ── Disconnect ───────────────────────────────────────────────
  socket.on('disconnect', () => {
    for (const [uid, user] of onlineUsers.entries()) {
      if (user.socketId === socket.id) {
        onlineUsers.delete(uid);
        io.to(user.roomId).emit('online', getRoomOnline(user.roomId));
        break;
      }
    }
  });
});

function getRoomOnline(roomId) {
  const users = [];
  for (const [uid, u] of onlineUsers.entries()) {
    if (u.roomId === roomId) users.push({ uid, name: u.name, avatar: u.avatar });
  }
  return users;
}

// ════════════════════════════════════════════════════════════════
//  CONTENT FILTER  — blocks nude/explicit content keywords
//  (for real image moderation add Google Vision or AWS Rekognition)
// ════════════════════════════════════════════════════════════════
const BAD_WORDS = [
  'nude','nudes','naked','porn','sex','xxx','nsfw','dick','pussy',
  'cock','boobs','ass','vagina','penis','onlyfans','sexting',
];
function containsBadContent(text) {
  const lower = text.toLowerCase();
  return BAD_WORDS.some(w => lower.includes(w));
}

// ════════════════════════════════════════════════════════════════
//  REST API
// ════════════════════════════════════════════════════════════════

// Health
app.get('/api/health', async (req, res) => {
  let dbOk = false;
  try { await pool.query('SELECT 1'); dbOk = true; } catch(e) {}
  res.json({ status:'ok', version:VERSION, dbReady:dbOk,
    uptimeSec: Math.floor((Date.now()-START_TIME)/1000) });
});

app.get('/api/wake', (req, res) => res.json({ awake: true }));

// Get all rooms
app.get('/api/rooms', async (req, res) => {
  const { rows } = await pool.query('SELECT * FROM rooms ORDER BY id');
  res.json(rows);
});

// Get/create profile
app.get('/api/profile/:uid', async (req, res) => {
  const { rows } = await pool.query('SELECT * FROM profiles WHERE uid=$1', [req.params.uid]);
  res.json(rows[0] || null);
});

app.post('/api/profile', async (req, res) => {
  const { uid, name, avatar, bio, exam, badge } = req.body;
  if (!uid) return res.status(400).json({ error: 'uid required' });
  const { rows } = await pool.query(`
    INSERT INTO profiles (uid,name,avatar,bio,exam,badge)
    VALUES ($1,$2,$3,$4,$5,$6)
    ON CONFLICT (uid) DO UPDATE
      SET name=$2, avatar=$3, bio=$4, exam=$5, badge=$6, last_seen=NOW()
    RETURNING *`,
    [uid, name||'Agent', avatar||'', bio||'', exam||'JEE', badge||'🔥']
  );
  res.json(rows[0]);
});

// Get online users in a room
app.get('/api/online/:roomId', (req, res) => {
  res.json(getRoomOnline(req.params.roomId));
});

// Get message history
app.get('/api/messages/:roomId', async (req, res) => {
  const limit  = Math.min(parseInt(req.query.limit) || 50, 100);
  const before = req.query.before || null;
  const { rows } = await pool.query(
    `SELECT * FROM messages WHERE room_id=$1 ${before ? 'AND id < $3' : ''}
     ORDER BY created_at DESC LIMIT $2`,
    before ? [req.params.roomId, limit, before] : [req.params.roomId, limit]
  );
  res.json(rows.reverse());
});

// ── FILE UPLOAD  →  Cloudinary ───────────────────────────────
app.post('/api/upload', upload.single('file'), async (req, res) => {
  if (!req.file) return res.status(400).json({ error: 'No file provided' });

  const { uid, roomId, name } = req.body;
  if (!uid || !roomId) return res.status(400).json({ error: 'uid and roomId required' });

  const user = onlineUsers.get(uid);

  try {
    // Detect if it's an image
    const isImage = req.file.mimetype.startsWith('image/');

    // Upload to Cloudinary
    const uploadResult = await new Promise((resolve, reject) => {
      const stream = cloudinary.uploader.upload_stream(
        {
          folder        : 'dsb27-community',
          resource_type : isImage ? 'image' : 'raw',
          // For images: run moderation to block nudity
          ...(isImage ? { moderation: 'aws_rek' } : {}),
        },
        (err, result) => err ? reject(err) : resolve(result)
      );
      stream.end(req.file.buffer);
    });

    // Check if image was flagged
    if (uploadResult.moderation?.[0]?.status === 'rejected') {
      // Delete the uploaded file
      await cloudinary.uploader.destroy(uploadResult.public_id);
      return res.status(400).json({ error: '🚫 Image blocked — inappropriate content detected' });
    }

    const msg = {
      room_id      : roomId,
      sender_uid   : uid,
      sender_name  : user?.name || name || 'Agent',
      sender_avatar: user?.avatar || '',
      type         : isImage ? 'image' : 'file',
      content      : uploadResult.secure_url,
      file_name    : req.file.originalname,
      file_type    : req.file.mimetype,
    };

    const { rows } = await pool.query(
      `INSERT INTO messages (room_id,sender_uid,sender_name,sender_avatar,type,content,file_name,file_type)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8) RETURNING *`,
      [msg.room_id,msg.sender_uid,msg.sender_name,msg.sender_avatar,msg.type,msg.content,msg.file_name,msg.file_type]
    );

    // Broadcast via socket
    io.to(roomId).emit('message', rows[0]);
    res.json({ ok: true, message: rows[0] });

  } catch (err) {
    console.error('[upload]', err.message);
    res.status(500).json({ error: 'Upload failed: ' + err.message });
  }
});

// ════════════════════════════════════════════════════════════════
//  START
// ════════════════════════════════════════════════════════════════
initDB().then(() => {
  server.listen(PORT, () => {
    console.log(`\n⚡  DSB-27 Community v${VERSION}  →  http://localhost:${PORT}`);
    console.log(`   DATABASE_URL  : ${process.env.DATABASE_URL ? '✅' : '❌ NOT SET'}`);
    console.log(`   CLOUDINARY    : ${process.env.CLOUDINARY_CLOUD_NAME ? '✅' : '❌ NOT SET'}\n`);

    if (process.env.SELF_URL) {
      setInterval(() => {
        try {
          const url = new URL(`${process.env.SELF_URL}/api/wake`);
          https.get({ hostname: url.hostname, path: url.pathname, timeout: 5000 }, r =>
            console.log(`[keep-alive] → ${r.statusCode}`)
          ).on('error', () => {});
        } catch(e) {}
      }, 14 * 60 * 1000);
    }
  });
});
