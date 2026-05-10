use anyhow::{Context, Result};
use chrono::{DateTime, Datelike, Duration as ChronoDuration, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime, TimeZone, Timelike, Utc};
use regex::Regex;
use reqwest::Client;
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::{HashMap, HashSet},
    env,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::Notify, time};

#[derive(Clone)]
struct App {
    bot: BotApi,
    db: Db,
    sessions: Arc<Mutex<HashMap<i64, Session>>>,
    wake_scheduler: Arc<Notify>,
    offset: FixedOffset,
    billing: BillingConfig,
}

#[derive(Clone)]
struct BotApi {
    client: Client,
    token: String,
}

#[derive(Clone)]
struct Db {
    conn: Arc<Mutex<Connection>>,
}

#[derive(Clone)]
struct BillingConfig {
    network: String,
    payment_address: String,
    aptos_usdt_address: String,
    ton_usdt_address: String,
    solana_usdt_address: String,
    rpc_url: Option<String>,
    aptos_rpc_url: String,
    ton_api_url: String,
    solana_rpc_url: String,
    monthly_price_wei: u128,
    monthly_price_lamports: u64,
    monthly_price_usd: f64,
    price_coingecko_id: String,
    stars_monthly_price: i64,
    subscription_days: i64,
    trial_days: i64,
}

#[derive(Clone, Debug)]
enum Session {
    EventKind,
    EventTitle { kind: String },
    EventDescription { draft: EventDraft },
    EventRepeat { draft: EventDraft },
    EventNotify { draft: EventDraft, selected: HashSet<i64> },
    MemoryText,
    MemoryFrequency { text: String },
    MemoryWeekdays { text: String, frequency: String, selected: HashSet<i64> },
    MemoryInterval { text: String, frequency: String, weekdays: String },
    MemoryTime { text: String, frequency: String, weekdays: String, interval: i64 },
    MemoryCustomTime { text: String, frequency: String, weekdays: String, interval: i64 },
    SmartNoteText,
    PromoCode,
    CryptoTxHash { invoice_id: i64 },
}

#[derive(Clone, Debug)]
struct EventDraft {
    kind: String,
    title: String,
    event_at: i64,
    description: String,
    repeat_rule: String,
}

#[derive(Debug)]
struct ScheduledNotification {
    id: i64,
    kind: String,
    target_id: i64,
    chat_id: i64,
    notify_at: i64,
}

#[derive(Debug)]
struct EventRow {
    id: i64,
    chat_id: i64,
    title: String,
    description: String,
    schedule_type: String,
    event_at: i64,
    repeat_rule: String,
    notify_offsets: String,
}

#[derive(Debug)]
struct MemoryRow {
    id: i64,
    chat_id: i64,
    text: String,
    frequency: String,
    weekdays: String,
    interval_value: i64,
    remind_time: String,
    next_remind_at: i64,
}

#[derive(Debug)]
struct SmartNoteRow {
    id: i64,
    text: String,
    priority: i64,
    views_count: i64,
    last_seen_at: Option<i64>,
    created_at: i64,
}

#[derive(Debug)]
struct SubscriptionStatus {
    active_until: Option<i64>,
    trial_used: bool,
}

#[derive(Debug)]
struct CryptoInvoice {
    id: i64,
    user_id: i64,
    amount_wei: String,
    network: String,
    payment_address: String,
    status: String,
    expires_at: i64,
}

#[derive(Deserialize)]
struct TelegramResponse<T> {
    ok: bool,
    result: T,
}

#[derive(Deserialize)]
struct Update {
    update_id: i64,
    message: Option<Message>,
    callback_query: Option<CallbackQuery>,
    pre_checkout_query: Option<PreCheckoutQuery>,
}

#[derive(Clone, Deserialize)]
struct Message {
    message_id: i64,
    chat: Chat,
    from: Option<User>,
    text: Option<String>,
    successful_payment: Option<SuccessfulPayment>,
}

#[derive(Clone, Deserialize)]
struct Chat {
    id: i64,
}

#[derive(Clone, Deserialize)]
struct User {
    id: i64,
}

#[derive(Deserialize)]
struct CallbackQuery {
    id: String,
    from: User,
    message: Option<Message>,
    data: Option<String>,
}

#[derive(Deserialize)]
struct PreCheckoutQuery {
    id: String,
    from: User,
    currency: String,
    total_amount: i64,
    invoice_payload: String,
}

#[derive(Clone, Deserialize)]
struct SuccessfulPayment {
    currency: String,
    total_amount: i64,
    invoice_payload: String,
    telegram_payment_charge_id: String,
}

#[derive(Serialize)]
struct InlineKeyboardMarkup {
    inline_keyboard: Vec<Vec<InlineKeyboardButton>>,
}

#[derive(Serialize)]
struct InlineKeyboardButton {
    text: String,
    callback_data: String,
}

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt::init();

    let token = env::var("BOT_TOKEN").context("BOT_TOKEN is required")?;
    let database_url = env::var("DATABASE_URL").unwrap_or_else(|_| "sqlite:///app/data/bot.db".to_string());
    let billing = BillingConfig {
        network: env::var("CRYPTO_NETWORK").unwrap_or_else(|_| "Polygon".to_string()),
        payment_address: env::var("CRYPTO_PAYMENT_ADDRESS").unwrap_or_else(|_| "0x0000000000000000000000000000000000000000".to_string()),
        aptos_usdt_address: env::var("APTOS_USDT_PAYMENT_ADDRESS")
            .unwrap_or_else(|_| "0x736a4b3333f10ab5d556b820a8e75c8ea59db721882c69dd322b28bdd0dc7c39".to_string()),
        ton_usdt_address: env::var("TON_USDT_PAYMENT_ADDRESS")
            .unwrap_or_else(|_| "UQCkWWSg6NOoxZteY9yM4-TTJNXRPxjLAbCJE944OlFZXXgG".to_string()),
        solana_usdt_address: env::var("SOLANA_USDT_PAYMENT_ADDRESS")
            .unwrap_or_else(|_| "3QosBsiBp6MReYtLvxwQwDt9bTG7UogtK5L3QzrkXDS5".to_string()),
        rpc_url: env::var("CRYPTO_RPC_URL").ok().filter(|value| !value.trim().is_empty()),
        aptos_rpc_url: env::var("APTOS_RPC_URL").unwrap_or_else(|_| "https://fullnode.mainnet.aptoslabs.com/v1".to_string()),
        ton_api_url: env::var("TON_API_URL").unwrap_or_else(|_| "https://tonapi.io".to_string()),
        solana_rpc_url: env::var("SOLANA_RPC_URL").unwrap_or_else(|_| "https://api.mainnet-beta.solana.com".to_string()),
        monthly_price_wei: env::var("CRYPTO_MONTHLY_PRICE_WEI")
            .ok()
            .and_then(|value| value.parse::<u128>().ok())
            .unwrap_or(30_000_000_000_000_000_000),
        monthly_price_lamports: env::var("CRYPTO_MONTHLY_PRICE_LAMPORTS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(20_000_000),
        monthly_price_usd: env::var("CRYPTO_MONTHLY_PRICE_USD")
            .ok()
            .and_then(|value| value.parse::<f64>().ok())
            .unwrap_or(3.0),
        price_coingecko_id: env::var("CRYPTO_PRICE_COINGECKO_ID")
            .unwrap_or_else(|_| {
                if env::var("CRYPTO_NETWORK").unwrap_or_default().eq_ignore_ascii_case("solana") {
                    "solana".to_string()
                } else {
                    "polygon-ecosystem-token".to_string()
                }
            }),
        stars_monthly_price: env::var("STARS_MONTHLY_PRICE")
            .ok()
            .and_then(|value| value.parse::<i64>().ok())
            .unwrap_or(100),
        subscription_days: env::var("SUBSCRIPTION_DAYS").ok().and_then(|value| value.parse().ok()).unwrap_or(30),
        trial_days: env::var("TRIAL_DAYS").ok().and_then(|value| value.parse().ok()).unwrap_or(7),
    };
    let db_path = sqlite_path(&database_url);
    if let Some(parent) = Path::new(&db_path).parent() {
        std::fs::create_dir_all(parent).ok();
    }

    let db = Db::open(&db_path)?;
    db.ensure_notification_schedules(Utc::now().timestamp(), FixedOffset::east_opt(3 * 3600).unwrap())?;
    let app = App {
        bot: BotApi { client: Client::new(), token },
        db,
        sessions: Arc::new(Mutex::new(HashMap::new())),
        wake_scheduler: Arc::new(Notify::new()),
        offset: FixedOffset::east_opt(3 * 3600).unwrap(),
        billing,
    };

    let scheduler_app = app.clone();
    tokio::spawn(async move {
        if let Err(error) = scheduler_loop(scheduler_app).await {
            tracing::error!(?error, "scheduler stopped");
        }
    });

    polling_loop(app).await
}

fn sqlite_path(database_url: &str) -> String {
    database_url
        .strip_prefix("sqlite+aiosqlite:///")
        .or_else(|| database_url.strip_prefix("sqlite:///"))
        .or_else(|| database_url.strip_prefix("sqlite://"))
        .unwrap_or(database_url)
        .to_string()
}

impl BotApi {
    async fn request<T: for<'de> Deserialize<'de>>(&self, method: &str, payload: serde_json::Value) -> Result<T> {
        let url = format!("https://api.telegram.org/bot{}/{}", self.token, method);
        let response = self.client.post(url).json(&payload).send().await?;
        let body: TelegramResponse<T> = response.json().await?;
        if !body.ok {
            anyhow::bail!("Telegram API returned ok=false for {method}");
        }
        Ok(body.result)
    }

    async fn get_updates(&self, offset: i64) -> Result<Vec<Update>> {
        self.request(
            "getUpdates",
            json!({
                "offset": offset,
                "timeout": 50,
                "allowed_updates": ["message", "callback_query", "pre_checkout_query"]
            }),
        )
        .await
    }

    async fn send_message(&self, chat_id: i64, text: impl Into<String>, keyboard: Option<InlineKeyboardMarkup>) -> Result<()> {
        let mut payload = json!({
            "chat_id": chat_id,
            "text": text.into(),
            "disable_web_page_preview": true
        });
        if let Some(markup) = keyboard {
            payload["reply_markup"] = serde_json::to_value(markup)?;
        }
        let _: serde_json::Value = self.request("sendMessage", payload).await?;
        Ok(())
    }

    async fn answer_callback(&self, callback_id: &str) -> Result<()> {
        let _: serde_json::Value = self
            .request("answerCallbackQuery", json!({ "callback_query_id": callback_id }))
            .await?;
        Ok(())
    }

    async fn answer_pre_checkout(&self, query_id: &str, ok: bool, error_message: Option<&str>) -> Result<()> {
        let mut payload = json!({
            "pre_checkout_query_id": query_id,
            "ok": ok
        });
        if let Some(message) = error_message {
            payload["error_message"] = json!(message);
        }
        let _: serde_json::Value = self.request("answerPreCheckoutQuery", payload).await?;
        Ok(())
    }

    async fn send_stars_invoice(
        &self,
        chat_id: i64,
        title: &str,
        description: &str,
        payload: &str,
        stars_amount: i64,
    ) -> Result<()> {
        let _: serde_json::Value = self
            .request(
                "sendInvoice",
                json!({
                    "chat_id": chat_id,
                    "title": title,
                    "description": description,
                    "payload": payload,
                    "provider_token": "",
                    "currency": "XTR",
                    "prices": [{"label": title, "amount": stars_amount}]
                }),
            )
            .await?;
        Ok(())
    }
}

impl Db {
    fn open(path: &str) -> Result<Self> {
        let conn = Connection::open(path)?;
        conn.busy_timeout(Duration::from_secs(5))?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        let db = Self { conn: Arc::new(Mutex::new(conn)) };
        db.init()?;
        Ok(db)
    }

    fn init(&self) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER NOT NULL,
                chat_id INTEGER NOT NULL,
                title TEXT NOT NULL,
                description TEXT NOT NULL DEFAULT '',
                schedule_type TEXT NOT NULL DEFAULT 'once',
                event_at INTEGER NOT NULL,
                repeat_rule TEXT NOT NULL DEFAULT 'once',
                notify_offsets TEXT NOT NULL DEFAULT '1440,60,15',
                status TEXT NOT NULL DEFAULT 'active',
                created_at INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_events_user_status ON events(user_id, status, event_at);

            CREATE TABLE IF NOT EXISTS memory_reminders (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER NOT NULL,
                chat_id INTEGER NOT NULL,
                text TEXT NOT NULL,
                frequency TEXT NOT NULL,
                weekdays TEXT NOT NULL DEFAULT '',
                interval_value INTEGER NOT NULL DEFAULT 1,
                remind_time TEXT NOT NULL DEFAULT '08:00',
                next_remind_at INTEGER NOT NULL,
                status TEXT NOT NULL DEFAULT 'active',
                created_at INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_memory_user_status ON memory_reminders(user_id, status, next_remind_at);

            CREATE TABLE IF NOT EXISTS smart_notes (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER NOT NULL,
                chat_id INTEGER NOT NULL,
                text TEXT NOT NULL,
                priority INTEGER NOT NULL DEFAULT 1,
                views_count INTEGER NOT NULL DEFAULT 0,
                last_seen_at INTEGER,
                status TEXT NOT NULL DEFAULT 'active',
                created_at INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_notes_user_status ON smart_notes(user_id, status);

            CREATE TABLE IF NOT EXISTS scheduled_notifications (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                kind TEXT NOT NULL,
                target_id INTEGER NOT NULL,
                chat_id INTEGER NOT NULL,
                notify_at INTEGER NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                created_at INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_notifications_due ON scheduled_notifications(status, notify_at);

            CREATE TABLE IF NOT EXISTS user_subscriptions (
                user_id INTEGER PRIMARY KEY,
                active_until INTEGER,
                trial_used INTEGER NOT NULL DEFAULT 0,
                updated_at INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS promo_codes (
                code TEXT PRIMARY KEY,
                days INTEGER NOT NULL,
                max_uses INTEGER NOT NULL DEFAULT 1,
                used_count INTEGER NOT NULL DEFAULT 0,
                active INTEGER NOT NULL DEFAULT 1,
                created_at INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS promo_redemptions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER NOT NULL,
                code TEXT NOT NULL,
                redeemed_at INTEGER NOT NULL,
                UNIQUE(user_id, code)
            );

            CREATE TABLE IF NOT EXISTS crypto_invoices (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER NOT NULL,
                chat_id INTEGER NOT NULL,
                amount_wei TEXT NOT NULL,
                network TEXT NOT NULL,
                payment_address TEXT NOT NULL,
                tx_hash TEXT,
                status TEXT NOT NULL DEFAULT 'pending',
                expires_at INTEGER NOT NULL,
                created_at INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_crypto_invoices_user ON crypto_invoices(user_id, status, expires_at);

            CREATE TABLE IF NOT EXISTS telegram_star_invoices (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER NOT NULL,
                chat_id INTEGER NOT NULL,
                payload TEXT NOT NULL UNIQUE,
                stars_amount INTEGER NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                telegram_payment_charge_id TEXT,
                expires_at INTEGER NOT NULL,
                created_at INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_star_invoices_payload ON telegram_star_invoices(payload, status);
            ",
        )?;
        let now = Utc::now().timestamp();
        conn.execute(
            "INSERT OR IGNORE INTO promo_codes (code, days, max_uses, used_count, active, created_at)
             VALUES ('START7', 7, 1000, 0, 1, ?1)",
            params![now],
        )?;
        conn.execute(
            "INSERT OR IGNORE INTO promo_codes (code, days, max_uses, used_count, active, created_at)
             VALUES ('FOREVER-FREE', 36500, 2147483647, 0, 1, ?1)",
            params![now],
        )?;
        Ok(())
    }

    fn create_event(&self, user_id: i64, chat_id: i64, draft: &EventDraft, offsets: &[i64], now: i64) -> Result<i64> {
        let offsets_text = offsets.iter().map(ToString::to_string).collect::<Vec<_>>().join(",");
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO events (user_id, chat_id, title, description, schedule_type, event_at, repeat_rule, notify_offsets, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![
                user_id,
                chat_id,
                &draft.title,
                &draft.description,
                &draft.kind,
                draft.event_at,
                &draft.repeat_rule,
                offsets_text,
                now
            ],
        )?;
        let event_id = conn.last_insert_rowid();
        schedule_event_notifications_locked(&conn, event_id, chat_id, draft.event_at, offsets, now)?;
        Ok(event_id)
    }

    fn list_events(&self, user_id: i64) -> Result<Vec<EventRow>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT id, chat_id, title, description, schedule_type, event_at, repeat_rule, notify_offsets
             FROM events WHERE user_id = ?1 AND status = 'active' ORDER BY event_at",
        )?;
        let rows = stmt
            .query_map(params![user_id], |row| {
                Ok(EventRow {
                    id: row.get(0)?,
                    chat_id: row.get(1)?,
                    title: row.get(2)?,
                    description: row.get(3)?,
                    schedule_type: row.get(4)?,
                    event_at: row.get(5)?,
                    repeat_rule: row.get(6)?,
                    notify_offsets: row.get(7)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    fn delete_event(&self, user_id: i64, event_id: i64) -> Result<bool> {
        let conn = self.conn.lock().unwrap();
        let changed = conn.execute(
            "UPDATE events SET status = 'deleted' WHERE id = ?1 AND user_id = ?2 AND status = 'active'",
            params![event_id, user_id],
        )?;
        conn.execute(
            "UPDATE scheduled_notifications SET status = 'cancelled' WHERE kind LIKE 'event_%' AND target_id = ?1",
            params![event_id],
        )?;
        Ok(changed > 0)
    }

    fn create_memory(&self, user_id: i64, chat_id: i64, text: &str, frequency: &str, weekdays: &str, interval: i64, remind_time: &str, next_at: i64, now: i64) -> Result<i64> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO memory_reminders (user_id, chat_id, text, frequency, weekdays, interval_value, remind_time, next_remind_at, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![user_id, chat_id, text, frequency, weekdays, interval, remind_time, next_at, now],
        )?;
        let id = conn.last_insert_rowid();
        insert_notification_locked(&conn, "memory", id, chat_id, next_at, now)?;
        Ok(id)
    }

    fn list_memory(&self, user_id: i64) -> Result<Vec<MemoryRow>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT id, chat_id, text, frequency, weekdays, interval_value, remind_time, next_remind_at
             FROM memory_reminders WHERE user_id = ?1 AND status = 'active' ORDER BY next_remind_at",
        )?;
        let rows = stmt
            .query_map(params![user_id], |row| {
                Ok(MemoryRow {
                    id: row.get(0)?,
                    chat_id: row.get(1)?,
                    text: row.get(2)?,
                    frequency: row.get(3)?,
                    weekdays: row.get(4)?,
                    interval_value: row.get(5)?,
                    remind_time: row.get(6)?,
                    next_remind_at: row.get(7)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    fn delete_memory(&self, user_id: i64, memory_id: i64) -> Result<bool> {
        let conn = self.conn.lock().unwrap();
        let changed = conn.execute(
            "UPDATE memory_reminders SET status = 'deleted' WHERE id = ?1 AND user_id = ?2 AND status = 'active'",
            params![memory_id, user_id],
        )?;
        conn.execute(
            "UPDATE scheduled_notifications SET status = 'cancelled' WHERE kind = 'memory' AND target_id = ?1",
            params![memory_id],
        )?;
        Ok(changed > 0)
    }

    fn create_note(&self, user_id: i64, chat_id: i64, text: &str, now: i64, offset: FixedOffset) -> Result<i64> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO smart_notes (user_id, chat_id, text, created_at) VALUES (?1, ?2, ?3, ?4)",
            params![user_id, chat_id, text, now],
        )?;
        let id = conn.last_insert_rowid();
        ensure_smart_note_notification_locked(&conn, user_id, chat_id, now, offset)?;
        Ok(id)
    }

    fn best_note(&self, user_id: i64, now: i64) -> Result<Option<SmartNoteRow>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT id, text, priority, views_count, last_seen_at, created_at FROM smart_notes
             WHERE user_id = ?1 AND status = 'active'",
        )?;
        let rows = stmt
            .query_map(params![user_id], |row| {
                Ok(SmartNoteRow {
                    id: row.get(0)?,
                    text: row.get(1)?,
                    priority: row.get(2)?,
                    views_count: row.get(3)?,
                    last_seen_at: row.get(4)?,
                    created_at: row.get(5)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows.into_iter().max_by_key(|note| smart_score(note, now)))
    }

    fn touch_note(&self, note_id: i64, views_count: i64, now: i64) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE smart_notes SET views_count = ?1, last_seen_at = ?2 WHERE id = ?3",
            params![views_count, now, note_id],
        )?;
        Ok(())
    }

    fn add_note_priority(&self, user_id: i64, note_id: i64) -> Result<bool> {
        let conn = self.conn.lock().unwrap();
        Ok(conn.execute(
            "UPDATE smart_notes SET priority = priority + 1 WHERE id = ?1 AND user_id = ?2 AND status = 'active'",
            params![note_id, user_id],
        )? > 0)
    }

    fn delete_note(&self, user_id: i64, note_id: i64) -> Result<bool> {
        let conn = self.conn.lock().unwrap();
        Ok(conn.execute(
            "UPDATE smart_notes SET status = 'deleted' WHERE id = ?1 AND user_id = ?2 AND status = 'active'",
            params![note_id, user_id],
        )? > 0)
    }

    fn ensure_notification_schedules(&self, now: i64, offset: FixedOffset) -> Result<()> {
        let conn = self.conn.lock().unwrap();

        let mut event_stmt = conn.prepare(
            "SELECT id, chat_id, event_at, notify_offsets FROM events
             WHERE status = 'active'",
        )?;
        let events = event_stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, String>(3)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        drop(event_stmt);
        for (event_id, chat_id, event_at, notify_offsets) in events {
            ensure_event_notifications_locked(&conn, event_id, chat_id, event_at, &parse_offsets(&notify_offsets), now)?;
        }

        let mut memory_stmt = conn.prepare(
            "SELECT id, chat_id, next_remind_at FROM memory_reminders
             WHERE status = 'active'",
        )?;
        let memory_items = memory_stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        drop(memory_stmt);
        for (memory_id, chat_id, next_remind_at) in memory_items {
            ensure_memory_notification_locked(&conn, memory_id, chat_id, next_remind_at, now)?;
        }

        let mut stmt = conn.prepare(
            "SELECT user_id, MIN(chat_id) FROM smart_notes
             WHERE status = 'active'
             GROUP BY user_id",
        )?;
        let rows = stmt
            .query_map([], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        drop(stmt);
        for (user_id, chat_id) in rows {
            ensure_smart_note_notification_locked(&conn, user_id, chat_id, now, offset)?;
        }
        Ok(())
    }

    fn schedule_next_smart_note(&self, user_id: i64, chat_id: i64, now: i64, offset: FixedOffset) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        insert_notification_locked(&conn, "smart_note", user_id, chat_id, next_smart_note_time(now, offset), now)
    }

    fn subscription_status(&self, user_id: i64) -> Result<SubscriptionStatus> {
        let conn = self.conn.lock().unwrap();
        let status = conn
            .query_row(
                "SELECT active_until, trial_used FROM user_subscriptions WHERE user_id = ?1",
                params![user_id],
                |row| {
                    Ok(SubscriptionStatus {
                        active_until: row.get(0)?,
                        trial_used: row.get::<_, i64>(1)? > 0,
                    })
                },
            )
            .optional()?
            .unwrap_or(SubscriptionStatus { active_until: None, trial_used: false });
        Ok(status)
    }

    fn has_active_subscription(&self, user_id: i64, now: i64) -> Result<bool> {
        Ok(self.subscription_status(user_id)?.active_until.map(|until| until > now).unwrap_or(false))
    }

    fn activate_subscription(&self, user_id: i64, days: i64, now: i64, mark_trial: bool) -> Result<i64> {
        let current = self.subscription_status(user_id)?.active_until.unwrap_or(now);
        let base = current.max(now);
        let active_until = base + days.max(1) * 86_400;
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO user_subscriptions (user_id, active_until, trial_used, updated_at)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(user_id) DO UPDATE SET
                active_until = excluded.active_until,
                trial_used = CASE WHEN excluded.trial_used = 1 THEN 1 ELSE user_subscriptions.trial_used END,
                updated_at = excluded.updated_at",
            params![user_id, active_until, if mark_trial { 1 } else { 0 }, now],
        )?;
        Ok(active_until)
    }

    fn activate_trial(&self, user_id: i64, days: i64, now: i64) -> Result<Option<i64>> {
        let status = self.subscription_status(user_id)?;
        if status.trial_used {
            return Ok(None);
        }
        self.activate_subscription(user_id, days, now, true).map(Some)
    }

    fn redeem_promo(&self, user_id: i64, code: &str, now: i64) -> Result<Option<i64>> {
        let Some(code) = normalize_promo_code(code) else {
            return Ok(None);
        };
        let conn = self.conn.lock().unwrap();
        let promo = conn
            .query_row(
                "SELECT days, max_uses, used_count FROM promo_codes
                 WHERE code = ?1 AND active = 1",
                params![code],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?, row.get::<_, i64>(2)?)),
            )
            .optional()?;
        let Some((days, max_uses, used_count)) = promo else {
            return Ok(None);
        };
        if used_count >= max_uses {
            return Ok(None);
        }
        let already_used = conn
            .query_row(
                "SELECT 1 FROM promo_redemptions WHERE user_id = ?1 AND code = ?2",
                params![user_id, code],
                |_| Ok(()),
            )
            .optional()?
            .is_some();
        if already_used {
            return Ok(None);
        }
        conn.execute(
            "INSERT INTO promo_redemptions (user_id, code, redeemed_at) VALUES (?1, ?2, ?3)",
            params![user_id, code, now],
        )?;
        conn.execute("UPDATE promo_codes SET used_count = used_count + 1 WHERE code = ?1", params![code])?;
        drop(conn);
        self.activate_subscription(user_id, days, now, false).map(Some)
    }

    fn create_crypto_invoice(&self, user_id: i64, chat_id: i64, billing: &BillingConfig, amount_units: u128, now: i64) -> Result<i64> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO crypto_invoices (user_id, chat_id, amount_wei, network, payment_address, expires_at, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                user_id,
                chat_id,
                amount_units.to_string(),
                &billing.network,
                &billing.payment_address,
                now + 3600,
                now
            ],
        )?;
        Ok(conn.last_insert_rowid())
    }

    fn invoice_for_user(&self, invoice_id: i64, user_id: i64) -> Result<Option<CryptoInvoice>> {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            "SELECT id, user_id, amount_wei, network, payment_address, status, expires_at
             FROM crypto_invoices WHERE id = ?1 AND user_id = ?2",
            params![invoice_id, user_id],
            |row| {
                Ok(CryptoInvoice {
                    id: row.get(0)?,
                    user_id: row.get(1)?,
                    amount_wei: row.get(2)?,
                    network: row.get(3)?,
                    payment_address: row.get(4)?,
                    status: row.get(5)?,
                    expires_at: row.get(6)?,
                })
            },
        )
        .optional()
        .map_err(Into::into)
    }

    fn mark_invoice_paid(&self, invoice_id: i64, tx_hash: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE crypto_invoices SET status = 'paid', tx_hash = ?1 WHERE id = ?2",
            params![tx_hash, invoice_id],
        )?;
        Ok(())
    }

    fn create_star_invoice(&self, user_id: i64, chat_id: i64, stars_amount: i64, now: i64) -> Result<(i64, String)> {
        let payload = format!("stars:{}:{}:{}", user_id, now, stars_amount);
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO telegram_star_invoices (user_id, chat_id, payload, stars_amount, expires_at, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![user_id, chat_id, payload, stars_amount, now + 3600, now],
        )?;
        Ok((conn.last_insert_rowid(), payload))
    }

    fn star_invoice_is_payable(&self, user_id: i64, payload: &str, amount: i64, now: i64) -> Result<bool> {
        let conn = self.conn.lock().unwrap();
        let invoice = conn
            .query_row(
                "SELECT stars_amount, expires_at FROM telegram_star_invoices
                 WHERE user_id = ?1 AND payload = ?2 AND status = 'pending'",
                params![user_id, payload],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
            )
            .optional()?;
        Ok(invoice.map(|(expected, expires_at)| expected == amount && expires_at >= now).unwrap_or(false))
    }

    fn mark_star_invoice_paid(&self, user_id: i64, payload: &str, charge_id: &str) -> Result<bool> {
        let conn = self.conn.lock().unwrap();
        let changed = conn.execute(
            "UPDATE telegram_star_invoices
             SET status = 'paid', telegram_payment_charge_id = ?1
             WHERE user_id = ?2 AND payload = ?3 AND status = 'pending'",
            params![charge_id, user_id, payload],
        )?;
        Ok(changed > 0)
    }

    fn next_notification(&self) -> Result<Option<ScheduledNotification>> {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            "SELECT id, kind, target_id, chat_id, notify_at FROM scheduled_notifications
             WHERE status = 'pending' ORDER BY notify_at LIMIT 1",
            [],
            |row| {
                Ok(ScheduledNotification {
                    id: row.get(0)?,
                    kind: row.get(1)?,
                    target_id: row.get(2)?,
                    chat_id: row.get(3)?,
                    notify_at: row.get(4)?,
                })
            },
        )
        .optional()
        .map_err(Into::into)
    }

    fn due_notifications(&self, now: i64) -> Result<Vec<ScheduledNotification>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT id, kind, target_id, chat_id, notify_at FROM scheduled_notifications
             WHERE status = 'pending' AND notify_at <= ?1 ORDER BY notify_at LIMIT 50",
        )?;
        let rows = stmt
            .query_map(params![now], |row| {
                Ok(ScheduledNotification {
                    id: row.get(0)?,
                    kind: row.get(1)?,
                    target_id: row.get(2)?,
                    chat_id: row.get(3)?,
                    notify_at: row.get(4)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    fn mark_notification_sent(&self, notification_id: i64) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute("UPDATE scheduled_notifications SET status = 'sent' WHERE id = ?1", params![notification_id])?;
        Ok(())
    }

    fn mark_notification_failed(&self, notification_id: i64) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute("UPDATE scheduled_notifications SET status = 'failed' WHERE id = ?1", params![notification_id])?;
        Ok(())
    }

    fn event_by_id(&self, event_id: i64) -> Result<Option<EventRow>> {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            "SELECT id, chat_id, title, description, schedule_type, event_at, repeat_rule, notify_offsets
             FROM events WHERE id = ?1 AND status = 'active'",
            params![event_id],
            |row| {
                Ok(EventRow {
                    id: row.get(0)?,
                    chat_id: row.get(1)?,
                    title: row.get(2)?,
                    description: row.get(3)?,
                    schedule_type: row.get(4)?,
                    event_at: row.get(5)?,
                    repeat_rule: row.get(6)?,
                    notify_offsets: row.get(7)?,
                })
            },
        )
        .optional()
        .map_err(Into::into)
    }

    fn memory_by_id(&self, memory_id: i64) -> Result<Option<MemoryRow>> {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            "SELECT id, chat_id, text, frequency, weekdays, interval_value, remind_time, next_remind_at
             FROM memory_reminders WHERE id = ?1 AND status = 'active'",
            params![memory_id],
            |row| {
                Ok(MemoryRow {
                    id: row.get(0)?,
                    chat_id: row.get(1)?,
                    text: row.get(2)?,
                    frequency: row.get(3)?,
                    weekdays: row.get(4)?,
                    interval_value: row.get(5)?,
                    remind_time: row.get(6)?,
                    next_remind_at: row.get(7)?,
                })
            },
        )
        .optional()
        .map_err(Into::into)
    }

    fn complete_event(&self, event: &EventRow, now: i64) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        if event.schedule_type == "planned" && event.repeat_rule != "once" {
            let next_at = next_event_time(event.event_at, &event.repeat_rule);
            conn.execute("UPDATE events SET event_at = ?1 WHERE id = ?2", params![next_at, event.id])?;
            let offsets = parse_offsets(&event.notify_offsets);
            schedule_event_notifications_locked(&conn, event.id, event.chat_id, next_at, &offsets, now)?;
        } else {
            conn.execute("UPDATE events SET status = 'completed' WHERE id = ?1", params![event.id])?;
        }
        Ok(())
    }

    fn advance_memory(&self, memory: &MemoryRow, now: i64) -> Result<i64> {
        let next_at = next_memory_after(memory.next_remind_at, &memory.frequency, &memory.weekdays, memory.interval_value);
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE memory_reminders SET next_remind_at = ?1 WHERE id = ?2",
            params![next_at, memory.id],
        )?;
        insert_notification_locked(&conn, "memory", memory.id, memory.chat_id, next_at, now)?;
        Ok(next_at)
    }
}

fn insert_notification_locked(conn: &Connection, kind: &str, target_id: i64, chat_id: i64, notify_at: i64, now: i64) -> Result<()> {
    conn.execute(
        "INSERT INTO scheduled_notifications (kind, target_id, chat_id, notify_at, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5)",
        params![kind, target_id, chat_id, notify_at, now],
    )?;
    Ok(())
}

fn schedule_event_notifications_locked(conn: &Connection, event_id: i64, chat_id: i64, event_at: i64, offsets: &[i64], now: i64) -> Result<()> {
    conn.execute(
        "UPDATE scheduled_notifications SET status = 'cancelled' WHERE kind LIKE 'event_%' AND target_id = ?1 AND status = 'pending'",
        params![event_id],
    )?;
    for offset in offsets {
        let notify_at = event_at - offset * 60;
        if notify_at > now {
            insert_notification_locked(conn, "event_reminder", event_id, chat_id, notify_at, now)?;
        }
    }
    insert_notification_locked(conn, "event_cleanup", event_id, chat_id, event_at, now)?;
    Ok(())
}

fn ensure_event_notifications_locked(conn: &Connection, event_id: i64, chat_id: i64, event_at: i64, offsets: &[i64], now: i64) -> Result<()> {
    let has_pending = conn
        .query_row(
            "SELECT 1 FROM scheduled_notifications
             WHERE kind LIKE 'event_%' AND target_id = ?1 AND status = 'pending'
             LIMIT 1",
            params![event_id],
            |_| Ok(()),
        )
        .optional()?
        .is_some();
    if !has_pending {
        schedule_event_notifications_locked(conn, event_id, chat_id, event_at, offsets, now)?;
    }
    Ok(())
}

fn ensure_memory_notification_locked(conn: &Connection, memory_id: i64, chat_id: i64, next_remind_at: i64, now: i64) -> Result<()> {
    let has_pending = conn
        .query_row(
            "SELECT 1 FROM scheduled_notifications
             WHERE kind = 'memory' AND target_id = ?1 AND status = 'pending'
             LIMIT 1",
            params![memory_id],
            |_| Ok(()),
        )
        .optional()?
        .is_some();
    if !has_pending {
        insert_notification_locked(conn, "memory", memory_id, chat_id, next_remind_at, now)?;
    }
    Ok(())
}

fn ensure_smart_note_notification_locked(conn: &Connection, user_id: i64, chat_id: i64, now: i64, offset: FixedOffset) -> Result<()> {
    let has_pending = conn
        .query_row(
            "SELECT 1 FROM scheduled_notifications
             WHERE kind = 'smart_note' AND target_id = ?1 AND status = 'pending'
             LIMIT 1",
            params![user_id],
            |_| Ok(()),
        )
        .optional()?
        .is_some();
    if !has_pending {
        insert_notification_locked(conn, "smart_note", user_id, chat_id, next_smart_note_time(now, offset), now)?;
    }
    Ok(())
}

async fn polling_loop(app: App) -> Result<()> {
    let mut offset = 0_i64;
    loop {
        match app.bot.get_updates(offset).await {
            Ok(updates) => {
                for update in updates {
                    offset = update.update_id + 1;
                    if let Err(error) = handle_update(&app, update).await {
                        tracing::warn!(?error, "update failed");
                    }
                }
            }
            Err(error) => {
                tracing::warn!(?error, "polling failed");
                time::sleep(Duration::from_secs(3)).await;
            }
        }
    }
}

async fn handle_update(app: &App, update: Update) -> Result<()> {
    if let Some(message) = update.message {
        if let Some(payment) = message.successful_payment.as_ref() {
            let user_id = message.from.as_ref().map(|user| user.id).unwrap_or(message.chat.id);
            handle_successful_stars_payment(app, user_id, message.chat.id, payment).await?;
            return Ok(());
        }
        if let Some(text) = message.text.as_deref() {
            let user_id = message.from.as_ref().map(|user| user.id).unwrap_or(message.chat.id);
            handle_message(app, user_id, message.chat.id, text).await?;
        }
    }
    if let Some(query) = update.pre_checkout_query {
        handle_pre_checkout(app, query).await?;
    }
    if let Some(callback) = update.callback_query {
        if let (Some(message), Some(data)) = (callback.message.as_ref(), callback.data.as_deref()) {
            handle_callback(app, callback.from.id, message.chat.id, &callback.id, data).await?;
        }
    }
    Ok(())
}

async fn handle_message(app: &App, user_id: i64, chat_id: i64, text: &str) -> Result<()> {
    if text == "/start" || text == "/help" {
        app.bot.send_message(chat_id, help_text(), Some(main_menu())).await?;
        return Ok(());
    }
    if text == "/subscriptions" {
        send_events(app, user_id, chat_id).await?;
        return Ok(());
    }
    if text == "/memory" {
        send_memory(app, user_id, chat_id).await?;
        return Ok(());
    }

    let session = {
        let mut sessions = app.sessions.lock().unwrap();
        sessions.remove(&user_id)
    };

    match session {
        Some(Session::EventTitle { kind }) => {
            if let Some((title, event_at)) = parse_title_and_datetime(text, Utc::now(), app.offset) {
                let draft = EventDraft {
                    kind,
                    title,
                    event_at,
                    description: String::new(),
                    repeat_rule: "once".to_string(),
                };
                set_session(app, user_id, Session::EventDescription { draft });
                app.bot
                    .send_message(chat_id, "Добавить описание? Напиши текст или нажми «Нет».", Some(description_keyboard()))
                    .await?;
            } else {
                set_session(app, user_id, Session::EventTitle { kind });
                app.bot.send_message(chat_id, "Не понял дату. Пример: AI Hack 25.05.2026 18:00", None).await?;
            }
        }
        Some(Session::EventDescription { mut draft }) => {
            draft.description = if text.trim().eq_ignore_ascii_case("нет") { String::new() } else { text.trim().to_string() };
            if draft.kind == "planned" {
                set_session(app, user_id, Session::EventRepeat { draft });
                app.bot.send_message(chat_id, "Как повторять?", Some(repeat_keyboard())).await?;
            } else {
                set_session(app, user_id, Session::EventNotify { draft, selected: HashSet::new() });
                app.bot.send_message(chat_id, "Выбери уведомления. Можно несколько.", Some(notification_keyboard(&HashSet::new()))).await?;
            }
        }
        Some(Session::MemoryText) => {
            set_session(app, user_id, Session::MemoryFrequency { text: text.trim().to_string() });
            app.bot.send_message(chat_id, "Как часто напоминать?", Some(memory_frequency_keyboard())).await?;
        }
        Some(Session::MemoryCustomTime { text: memory_text, frequency, weekdays, interval }) => {
            if is_time(text.trim()) {
                create_memory(app, user_id, chat_id, &memory_text, &frequency, &weekdays, interval, text.trim()).await?;
            } else {
                set_session(app, user_id, Session::MemoryCustomTime { text: memory_text, frequency, weekdays, interval });
                app.bot.send_message(chat_id, "Нужно время в формате HH:MM. Например: 09:30", None).await?;
            }
        }
        Some(Session::SmartNoteText) => {
            let note_id = app.db.create_note(user_id, chat_id, text.trim(), Utc::now().timestamp(), app.offset)?;
            app.wake_scheduler.notify_one();
            app.bot
                .send_message(chat_id, format!("Умная заметка {note_id} добавлена."), Some(smart_note_keyboard(note_id)))
                .await?;
        }
        Some(Session::PromoCode) => {
            let now = Utc::now().timestamp();
            match app.db.redeem_promo(user_id, text, now)? {
                Some(active_until) => {
                    app.bot
                        .send_message(
                            chat_id,
                            format!("Промокод применен. Подписка активна до {}", format_ts(active_until, app.offset)),
                            Some(main_menu()),
                        )
                        .await?;
                }
                None => {
                    app.bot
                        .send_message(chat_id, "Промокод не найден, уже использован или исчерпал лимит.", Some(subscription_keyboard()))
                        .await?;
                }
            }
        }
        Some(Session::CryptoTxHash { invoice_id }) => {
            let tx_hash = text.trim();
            verify_invoice_payment(app, user_id, invoice_id, tx_hash, chat_id).await?;
        }
        Some(other) => {
            set_session(app, user_id, other);
            app.bot.send_message(chat_id, "Выбери действие кнопкой или заверши текущий шаг.", None).await?;
        }
        None => {
            app.bot.send_message(chat_id, "Выбери действие на панели.", Some(main_menu())).await?;
        }
    }
    Ok(())
}

async fn handle_callback(app: &App, user_id: i64, chat_id: i64, callback_id: &str, data: &str) -> Result<()> {
    app.bot.answer_callback(callback_id).await.ok();
    match data {
        "menu:subscribe" => {
            if !ensure_active_subscription(app, user_id, chat_id).await? {
                return Ok(());
            }
            set_session(app, user_id, Session::EventKind);
            app.bot.send_message(chat_id, "Как запомнить мероприятие?", Some(event_kind_keyboard())).await?;
        }
        "menu:subscriptions" => send_events(app, user_id, chat_id).await?,
        "menu:remember_message" => {
            if !ensure_active_subscription(app, user_id, chat_id).await? {
                return Ok(());
            }
            set_session(app, user_id, Session::MemoryText);
            app.bot.send_message(chat_id, "Введите сообщение, которое нужно запомнить.", None).await?;
        }
        "menu:memory" => send_memory(app, user_id, chat_id).await?,
        "menu:smart_note" => {
            if !ensure_active_subscription(app, user_id, chat_id).await? {
                return Ok(());
            }
            if let Some(note) = app.db.best_note(user_id, Utc::now().timestamp())? {
                send_smart_note(app, chat_id, note).await?;
            } else {
                set_session(app, user_id, Session::SmartNoteText);
                app.bot.send_message(chat_id, "Отправь заметку, которую нужно добавить.", None).await?;
            }
        }
        "menu:subscription" => {
            send_subscription_status(app, user_id, chat_id).await?;
        }
        "subscription:trial" => {
            let now = Utc::now().timestamp();
            match app.db.activate_trial(user_id, app.billing.trial_days, now)? {
                Some(active_until) => {
                    app.bot
                        .send_message(
                            chat_id,
                            format!("Пробная неделя активирована до {}", format_ts(active_until, app.offset)),
                            Some(main_menu()),
                        )
                        .await?;
                }
                None => {
                    app.bot.send_message(chat_id, "Пробная неделя уже была использована.", Some(subscription_keyboard())).await?;
                }
            }
        }
        "subscription:promo" => {
            set_session(app, user_id, Session::PromoCode);
            app.bot.send_message(chat_id, "Введите промокод.", None).await?;
        }
        "subscription:crypto" => {
            let now = Utc::now().timestamp();
            let amount_units = quote_crypto_amount_units(app).await;
            let invoice_id = app.db.create_crypto_invoice(user_id, chat_id, &app.billing, amount_units, now)?;
            app.bot
                .send_message(chat_id, crypto_invoice_text(invoice_id, &app.billing, amount_units), Some(invoice_keyboard(invoice_id)))
                .await?;
        }
        "subscription:aptos_usdt" => {
            let now = Utc::now().timestamp();
            let amount_units = usdt_amount_units(app.billing.monthly_price_usd);
            let billing = BillingConfig {
                network: "Aptos USDT".to_string(),
                payment_address: app.billing.aptos_usdt_address.clone(),
                ..app.billing.clone()
            };
            let invoice_id = app.db.create_crypto_invoice(user_id, chat_id, &billing, amount_units, now)?;
            app.bot
                .send_message(chat_id, token_invoice_text(invoice_id, "Aptos USDT", &billing.payment_address, amount_units), Some(invoice_keyboard(invoice_id)))
                .await?;
        }
        "subscription:ton_usdt" => {
            let now = Utc::now().timestamp();
            let amount_units = usdt_amount_units(app.billing.monthly_price_usd);
            let billing = BillingConfig {
                network: "TON USDT".to_string(),
                payment_address: app.billing.ton_usdt_address.clone(),
                ..app.billing.clone()
            };
            let invoice_id = app.db.create_crypto_invoice(user_id, chat_id, &billing, amount_units, now)?;
            app.bot
                .send_message(chat_id, token_invoice_text(invoice_id, "TON USDT", &billing.payment_address, amount_units), Some(invoice_keyboard(invoice_id)))
                .await?;
        }
        "subscription:solana_usdt" => {
            let now = Utc::now().timestamp();
            let amount_units = usdt_amount_units(app.billing.monthly_price_usd);
            let billing = BillingConfig {
                network: "Solana USDT".to_string(),
                payment_address: app.billing.solana_usdt_address.clone(),
                ..app.billing.clone()
            };
            let invoice_id = app.db.create_crypto_invoice(user_id, chat_id, &billing, amount_units, now)?;
            app.bot
                .send_message(chat_id, token_invoice_text(invoice_id, "Solana USDT", &billing.payment_address, amount_units), Some(invoice_keyboard(invoice_id)))
                .await?;
        }
        "subscription:stars" => {
            let now = Utc::now().timestamp();
            let (_invoice_id, payload) = app.db.create_star_invoice(user_id, chat_id, app.billing.stars_monthly_price, now)?;
            app.bot
                .send_stars_invoice(
                    chat_id,
                    "Подписка на Memory Deadline Bot",
                    "Доступ к мероприятиям, памяти и умным заметкам на 30 дней.",
                    &payload,
                    app.billing.stars_monthly_price,
                )
                .await?;
        }
        "flow:cancel" | "delete:cancel" => {
            clear_session(app, user_id);
            app.bot.send_message(chat_id, "Действие отменено.", Some(main_menu())).await?;
        }
        "event_kind:once" | "event_kind:planned" => {
            let kind = data.split(':').nth(1).unwrap().to_string();
            set_session(app, user_id, Session::EventTitle { kind });
            app.bot
                .send_message(chat_id, "Введите название мероприятия и дату со временем.\nНапример: AI Hack 25.05.2026 18:00", None)
                .await?;
        }
        "description:none" => {
            if let Some(Session::EventDescription { mut draft }) = take_session(app, user_id) {
                draft.description.clear();
                if draft.kind == "planned" {
                    set_session(app, user_id, Session::EventRepeat { draft });
                    app.bot.send_message(chat_id, "Как повторять?", Some(repeat_keyboard())).await?;
                } else {
                    set_session(app, user_id, Session::EventNotify { draft, selected: HashSet::new() });
                    app.bot.send_message(chat_id, "Выбери уведомления. Можно несколько.", Some(notification_keyboard(&HashSet::new()))).await?;
                }
            }
        }
        "repeat:once" | "repeat:daily" | "repeat:weekly" | "repeat:monthly" => {
            if let Some(Session::EventRepeat { mut draft }) = take_session(app, user_id) {
                draft.repeat_rule = data.split(':').nth(1).unwrap().to_string();
                set_session(app, user_id, Session::EventNotify { draft, selected: HashSet::new() });
                app.bot.send_message(chat_id, "Выбери уведомления. Можно несколько.", Some(notification_keyboard(&HashSet::new()))).await?;
            }
        }
        "notify_done" => {
            if let Some(Session::EventNotify { draft, selected }) = take_session(app, user_id) {
                let offsets = if selected.is_empty() { vec![1440, 60, 15] } else { selected.into_iter().collect::<Vec<_>>() };
                let id = app.db.create_event(user_id, chat_id, &draft, &offsets, Utc::now().timestamp())?;
                app.wake_scheduler.notify_one();
                app.bot.send_message(chat_id, format!("Мероприятие запомнено. ID: {id}"), Some(main_menu())).await?;
            }
        }
        "notify_at" => {
            if let Some(Session::EventNotify { draft, mut selected }) = take_session(app, user_id) {
                if !selected.insert(0) {
                    selected.remove(&0);
                }
                set_session(app, user_id, Session::EventNotify { draft, selected: selected.clone() });
                app.bot.send_message(chat_id, "Обновил выбор.", Some(notification_keyboard(&selected))).await?;
            }
        }
        "memory_freq:daily" | "memory_freq:weekly" | "memory_freq:monthly" => {
            if let Some(Session::MemoryFrequency { text }) = take_session(app, user_id) {
                let frequency = data.split(':').nth(1).unwrap().to_string();
                if frequency == "daily" {
                    set_session(app, user_id, Session::MemoryTime { text, frequency, weekdays: String::new(), interval: 1 });
                    app.bot.send_message(chat_id, "Выбери время.", Some(memory_time_keyboard())).await?;
                } else {
                    set_session(app, user_id, Session::MemoryWeekdays { text, frequency, selected: HashSet::new() });
                    app.bot.send_message(chat_id, "Выбери дни недели.", Some(weekdays_keyboard(&HashSet::new()))).await?;
                }
            }
        }
        "weekdays_done" => {
            if let Some(Session::MemoryWeekdays { text, frequency, selected }) = take_session(app, user_id) {
                let weekdays = join_set(&selected);
                set_session(app, user_id, Session::MemoryInterval { text, frequency: frequency.clone(), weekdays });
                app.bot.send_message(chat_id, "Как часто повторять?", Some(memory_interval_keyboard(&frequency))).await?;
            }
        }
        "memory_time:custom" => {
            if let Some(Session::MemoryTime { text, frequency, weekdays, interval }) = take_session(app, user_id) {
                set_session(app, user_id, Session::MemoryCustomTime { text, frequency, weekdays, interval });
                app.bot.send_message(chat_id, "Напиши время в формате HH:MM. Например: 09:30", None).await?;
            }
        }
        "smart:next" => {
            if let Some(note) = app.db.best_note(user_id, Utc::now().timestamp())? {
                send_smart_note(app, chat_id, note).await?;
            }
        }
        _ if data.starts_with("notify_toggle:") => {
            if let Some(Session::EventNotify { draft, mut selected }) = take_session(app, user_id) {
                let offset = data.split(':').nth(1).unwrap().parse::<i64>()?;
                if !selected.insert(offset) {
                    selected.remove(&offset);
                }
                set_session(app, user_id, Session::EventNotify { draft, selected: selected.clone() });
                app.bot.send_message(chat_id, "Обновил выбор.", Some(notification_keyboard(&selected))).await?;
            }
        }
        _ if data.starts_with("weekday_toggle:") => {
            if let Some(Session::MemoryWeekdays { text, frequency, mut selected }) = take_session(app, user_id) {
                let weekday = data.split(':').nth(1).unwrap().parse::<i64>()?;
                if !selected.insert(weekday) {
                    selected.remove(&weekday);
                }
                set_session(app, user_id, Session::MemoryWeekdays { text, frequency, selected: selected.clone() });
                app.bot.send_message(chat_id, "Обновил дни.", Some(weekdays_keyboard(&selected))).await?;
            }
        }
        _ if data.starts_with("memory_interval:") => {
            if let Some(Session::MemoryInterval { text, frequency, weekdays }) = take_session(app, user_id) {
                let interval = data.split(':').nth(1).unwrap().parse::<i64>()?;
                set_session(app, user_id, Session::MemoryTime { text, frequency, weekdays, interval });
                app.bot.send_message(chat_id, "Выбери время.", Some(memory_time_keyboard())).await?;
            }
        }
        _ if data.starts_with("memory_time:") => {
            if let Some(Session::MemoryTime { text, frequency, weekdays, interval }) = take_session(app, user_id) {
                let remind_time = data.split_once(':').unwrap().1;
                create_memory(app, user_id, chat_id, &text, &frequency, &weekdays, interval, remind_time).await?;
            }
        }
        _ if data.starts_with("confirm:event:") => {
            let id = data.rsplit(':').next().unwrap().parse::<i64>()?;
            app.bot.send_message(chat_id, "Удалить мероприятие?", Some(confirm_keyboard("event", id))).await?;
        }
        _ if data.starts_with("confirm:memory:") => {
            let id = data.rsplit(':').next().unwrap().parse::<i64>()?;
            app.bot.send_message(chat_id, "Удалить запись памяти?", Some(confirm_keyboard("memory", id))).await?;
        }
        _ if data.starts_with("event:delete:") => {
            let id = data.rsplit(':').next().unwrap().parse::<i64>()?;
            let text = if app.db.delete_event(user_id, id)? { "Мероприятие удалено." } else { "Не нашел мероприятие." };
            app.bot.send_message(chat_id, text, Some(main_menu())).await?;
        }
        _ if data.starts_with("memory:delete:") => {
            let id = data.rsplit(':').next().unwrap().parse::<i64>()?;
            let text = if app.db.delete_memory(user_id, id)? { "Запись памяти удалена." } else { "Не нашел запись памяти." };
            app.bot.send_message(chat_id, text, Some(main_menu())).await?;
        }
        _ if data.starts_with("smart:priority:") => {
            let id = data.rsplit(':').next().unwrap().parse::<i64>()?;
            let text = if app.db.add_note_priority(user_id, id)? { "Приоритет повышен." } else { "Не нашел заметку." };
            app.bot.send_message(chat_id, text, None).await?;
        }
        _ if data.starts_with("smart:delete:") => {
            let id = data.rsplit(':').next().unwrap().parse::<i64>()?;
            let text = if app.db.delete_note(user_id, id)? { "Заметка удалена." } else { "Не нашел заметку." };
            app.bot.send_message(chat_id, text, Some(main_menu())).await?;
        }
        _ if data.starts_with("invoice:tx:") => {
            let invoice_id = data.rsplit(':').next().unwrap().parse::<i64>()?;
            set_session(app, user_id, Session::CryptoTxHash { invoice_id });
            app.bot.send_message(chat_id, "Отправьте hash транзакции для проверки.", None).await?;
        }
        _ => {}
    }
    Ok(())
}

async fn create_memory(app: &App, user_id: i64, chat_id: i64, text: &str, frequency: &str, weekdays: &str, interval: i64, remind_time: &str) -> Result<()> {
    let next_at = next_memory_time(Utc::now().timestamp(), frequency, weekdays, interval, remind_time, app.offset);
    let id = app.db.create_memory(user_id, chat_id, text, frequency, weekdays, interval, remind_time, next_at, Utc::now().timestamp())?;
    app.wake_scheduler.notify_one();
    app.bot
        .send_message(chat_id, format!("Сообщение запомнено. ID: {id}\nСледующее: {}", format_ts(next_at, app.offset)), Some(main_menu()))
        .await?;
    Ok(())
}

async fn send_events(app: &App, user_id: i64, chat_id: i64) -> Result<()> {
    let events = app.db.list_events(user_id)?;
    if events.is_empty() {
        app.bot.send_message(chat_id, "Запомненных мероприятий пока нет.", Some(main_menu())).await?;
        return Ok(());
    }
    let mut text = String::from("Мои мероприятия:\n");
    let mut buttons = Vec::new();
    for (index, event) in events.iter().enumerate() {
        text.push_str(&format!(
            "{}. {} — {}\n   {}\n",
            index + 1,
            format_ts(event.event_at, app.offset),
            event.title,
            if event.description.is_empty() { "без описания" } else { &event.description }
        ));
        buttons.push(vec![
            button(format!("Удалить {}", index + 1), format!("confirm:event:{}", event.id)),
        ]);
    }
    app.bot.send_message(chat_id, text, Some(InlineKeyboardMarkup { inline_keyboard: buttons })).await
}

async fn send_memory(app: &App, user_id: i64, chat_id: i64) -> Result<()> {
    let items = app.db.list_memory(user_id)?;
    if items.is_empty() {
        app.bot.send_message(chat_id, "Память пока пустая.", Some(main_menu())).await?;
        return Ok(());
    }
    for item in items {
        let text = format!(
            "Память {}\nКак часто: {}\nВремя: {}\nСообщение: {}",
            item.id,
            memory_label(&item),
            item.remind_time,
            item.text
        );
        app.bot
            .send_message(
                chat_id,
                text,
                Some(InlineKeyboardMarkup {
                    inline_keyboard: vec![vec![button("Удалить", format!("confirm:memory:{}", item.id))]],
                }),
            )
            .await?;
    }
    Ok(())
}

async fn send_smart_note(app: &App, chat_id: i64, note: SmartNoteRow) -> Result<()> {
    let now = Utc::now().timestamp();
    let score = smart_score(&note, now);
    app.db.touch_note(note.id, note.views_count + 1, now)?;
    app.bot
        .send_message(
            chat_id,
            format!("Умная заметка {}\n{}\n\nРейтинг: {}", note.id, note.text, score),
            Some(smart_note_keyboard(note.id)),
        )
        .await
}

async fn send_subscription_status(app: &App, user_id: i64, chat_id: i64) -> Result<()> {
    let now = Utc::now().timestamp();
    let status = app.db.subscription_status(user_id)?;
    let text = match status.active_until {
        Some(active_until) if active_until > now => format!(
            "Подписка активна до {}\n\nМожно продлить крипто-оплатой, промокодом или использовать доступные акции.",
            format_ts(active_until, app.offset)
        ),
        _ => "Подписка не активна.\nМожно включить пробную неделю, применить промокод или оплатить криптовалютой.".to_string(),
    };
    app.bot.send_message(chat_id, text, Some(subscription_keyboard())).await
}

async fn handle_pre_checkout(app: &App, query: PreCheckoutQuery) -> Result<()> {
    let now = Utc::now().timestamp();
    let payable = query.currency == "XTR"
        && app
            .db
            .star_invoice_is_payable(query.from.id, &query.invoice_payload, query.total_amount, now)?;
    if payable {
        app.bot.answer_pre_checkout(&query.id, true, None).await?;
    } else {
        app.bot
            .answer_pre_checkout(&query.id, false, Some("Инвойс не найден, истек или сумма не совпадает."))
            .await?;
    }
    Ok(())
}

async fn handle_successful_stars_payment(app: &App, user_id: i64, chat_id: i64, payment: &SuccessfulPayment) -> Result<()> {
    if payment.currency != "XTR" {
        app.bot.send_message(chat_id, "Получен платеж в неподдерживаемой валюте.", Some(subscription_keyboard())).await?;
        return Ok(());
    }
    let expected = app.billing.stars_monthly_price;
    if payment.total_amount != expected {
        app.bot
            .send_message(chat_id, "Сумма платежа Stars не совпадает с тарифом.", Some(subscription_keyboard()))
            .await?;
        return Ok(());
    }
    let paid = app
        .db
        .mark_star_invoice_paid(user_id, &payment.invoice_payload, &payment.telegram_payment_charge_id)?;
    if paid {
        let active_until = app.db.activate_subscription(user_id, app.billing.subscription_days, Utc::now().timestamp(), false)?;
        app.bot
            .send_message(
                chat_id,
                format!("Оплата Telegram Stars подтверждена. Подписка активна до {}", format_ts(active_until, app.offset)),
                Some(main_menu()),
            )
            .await?;
    } else {
        app.bot
            .send_message(chat_id, "Платеж получен, но инвойс уже обработан или не найден.", Some(subscription_keyboard()))
            .await?;
    }
    Ok(())
}

async fn ensure_active_subscription(app: &App, user_id: i64, chat_id: i64) -> Result<bool> {
    if app.db.has_active_subscription(user_id, Utc::now().timestamp())? {
        return Ok(true);
    }
    app.bot
        .send_message(
            chat_id,
            "Для этой функции нужна активная подписка. Можно включить пробную неделю, ввести промокод или оплатить криптовалютой.",
            Some(subscription_keyboard()),
        )
        .await?;
    Ok(false)
}

fn crypto_invoice_text(invoice_id: i64, billing: &BillingConfig, amount_units: u128) -> String {
    let unit_name = if is_solana_network(&billing.network) { "lamports" } else { "wei" };
    format!(
        "Crypto invoice #{invoice_id}\nСеть: {}\nАдрес оплаты: {}\nЦена: ${:.2}\nСумма: {} {}\n\nСумма рассчитана по текущему курсу. После оплаты нажмите «Я оплатил» и отправьте hash/signature транзакции.\nПроверка работает через CRYPTO_RPC_URL.",
        billing.network, billing.payment_address, billing.monthly_price_usd, amount_units, unit_name
    )
}

fn token_invoice_text(invoice_id: i64, network: &str, payment_address: &str, amount_units: u128) -> String {
    format!(
        "Crypto invoice #{invoice_id}\nСеть: {network}\nАдрес оплаты: {payment_address}\nЦена: $3.00\nСумма: {} USDT units\n\nПосле оплаты нажмите «Я оплатил» и отправьте hash/signature. Бот проверит транзакцию автоматически, без ручного подтверждения.",
        amount_units
    )
}async fn quote_crypto_amount_units(app: &App) -> u128 {
    match fetch_token_price_usd(&app.bot.client, &app.billing.price_coingecko_id).await {
        Ok(price_usd) if price_usd > 0.0 => {
            let token_amount = app.billing.monthly_price_usd / price_usd;
            let multiplier = if is_solana_network(&app.billing.network) {
                1_000_000_000_f64
            } else {
                1_000_000_000_000_000_000_f64
            };
            let units = (token_amount * multiplier).ceil();
            if units.is_finite() && units > 0.0 {
                units as u128
            } else if is_solana_network(&app.billing.network) {
                app.billing.monthly_price_lamports as u128
            } else {
                app.billing.monthly_price_wei
            }
        }
        _ if is_solana_network(&app.billing.network) => app.billing.monthly_price_lamports as u128,
        _ => app.billing.monthly_price_wei,
    }
}

async fn fetch_token_price_usd(client: &Client, coingecko_id: &str) -> Result<f64> {
    let url = format!(
        "https://api.coingecko.com/api/v3/simple/price?ids={}&vs_currencies=usd",
        coingecko_id
    );
    let payload: serde_json::Value = client.get(url).send().await?.json().await?;
    payload
        .get(coingecko_id)
        .and_then(|item| item.get("usd"))
        .and_then(|value| value.as_f64())
        .context("CoinGecko USD price not found")
}

async fn verify_invoice_payment(app: &App, user_id: i64, invoice_id: i64, tx_hash: &str, chat_id: i64) -> Result<()> {
    let now = Utc::now().timestamp();
    let tx_hash = tx_hash.trim();
    if !is_safe_transaction_hash(tx_hash) {
        app.bot
            .send_message(
                chat_id,
                "Hash/signature выглядит некорректно. Отправьте только сам hash без ссылок, пробелов и лишнего текста.",
                Some(subscription_keyboard()),
            )
            .await?;
        return Ok(());
    }
    let Some(invoice) = app.db.invoice_for_user(invoice_id, user_id)? else {
        app.bot.send_message(chat_id, "Инвойс не найден.", Some(subscription_keyboard())).await?;
        return Ok(());
    };
    if invoice.status != "pending" {
        app.bot.send_message(chat_id, "Этот инвойс уже обработан.", Some(subscription_keyboard())).await?;
        return Ok(());
    }
    if invoice.expires_at < now {
        app.bot.send_message(chat_id, "Инвойс истек. Создайте новый.", Some(subscription_keyboard())).await?;
        return Ok(());
    }
    let expected = invoice.amount_wei.parse::<u128>().unwrap_or_else(|_| {
        if is_solana_network(&invoice.network) {
            app.billing.monthly_price_lamports as u128
        } else {
            usdt_amount_units(app.billing.monthly_price_usd)
        }
    });
    let verified_token = if is_solana_usdt_network(&invoice.network) {
        Some(
            verify_solana_usdt_transfer(
                &app.bot.client,
                &app.billing.solana_rpc_url,
                tx_hash,
                &invoice.payment_address,
                expected as u64,
            )
            .await?,
        )
    } else if is_aptos_usdt_network(&invoice.network) {
        Some(
            verify_aptos_usdt_transfer(
                &app.bot.client,
                &app.billing.aptos_rpc_url,
                tx_hash,
                &invoice.payment_address,
                expected,
            )
            .await?,
        )
    } else if is_ton_usdt_network(&invoice.network) {
        Some(
            verify_ton_usdt_transfer(
                &app.bot.client,
                &app.billing.ton_api_url,
                tx_hash,
                &invoice.payment_address,
                expected,
            )
            .await?,
        )
    } else {
        None
    };
    if let Some(verified) = verified_token {
        if verified {
            app.db.mark_invoice_paid(invoice_id, tx_hash)?;
            let active_until = app.db.activate_subscription(user_id, app.billing.subscription_days, now, false)?;
            app.bot
                .send_message(
                    chat_id,
                    format!("РћРїР»Р°С‚Р° РїРѕРґС‚РІРµСЂР¶РґРµРЅР° Р°РІС‚РѕРјР°С‚РёС‡РµСЃРєРё. РџРѕРґРїРёСЃРєР° Р°РєС‚РёРІРЅР° РґРѕ {}", format_ts(active_until, app.offset)),
                    Some(main_menu()),
                )
                .await?;
        } else {
            app.bot
                .send_message(
                    chat_id,
                    "РўСЂР°РЅР·Р°РєС†РёСЏ РЅРµ РїСЂРѕС€Р»Р° Р°РІС‚РѕРїСЂРѕРІРµСЂРєСѓ: РїСЂРѕРІРµСЂСЊС‚Рµ hash/signature, СЃРµС‚СЊ, Р°РґСЂРµСЃ Рё СЃСѓРјРјСѓ. Р СѓС‡РЅРѕРіРѕ РїРѕРґС‚РІРµСЂР¶РґРµРЅРёСЏ РЅРµС‚.",
                    Some(subscription_keyboard()),
                )
                .await?;
        }
        return Ok(());
    }
    let Some(rpc_url) = app.billing.rpc_url.as_deref() else {
        app.bot
            .send_message(
                chat_id,
                "CRYPTO_RPC_URL не настроен, поэтому автоматическая проверка невозможна. Инвойс сохранен как pending.",
                Some(subscription_keyboard()),
            )
            .await?;
        return Ok(());
    };


    if invoice.payment_address.eq_ignore_ascii_case("0x0000000000000000000000000000000000000000") {
        app.bot
            .send_message(
                chat_id,
                "CRYPTO_PAYMENT_ADDRESS не настроен. Укажите реальный адрес приема оплаты в .env.",
                Some(subscription_keyboard()),
            )
            .await?;
        return Ok(());
    }
    let verified = if is_solana_network(&invoice.network) {
        verify_solana_native_transfer(&app.bot.client, rpc_url, tx_hash, &invoice.payment_address, expected as u64).await?
    } else {
        verify_evm_native_transfer(&app.bot.client, rpc_url, tx_hash, &invoice.payment_address, expected).await?
    };
    if verified {
        app.db.mark_invoice_paid(invoice_id, tx_hash)?;
        let active_until = app.db.activate_subscription(user_id, app.billing.subscription_days, now, false)?;
        app.bot
            .send_message(
                chat_id,
                format!("Оплата подтверждена. Подписка активна до {}", format_ts(active_until, app.offset)),
                Some(main_menu()),
            )
            .await?;
    } else {
        app.bot
            .send_message(
                chat_id,
                "Транзакция не подтверждена: проверьте hash, сеть, адрес получателя и сумму.",
                Some(subscription_keyboard()),
            )
            .await?;
    }
    Ok(())
}

async fn verify_evm_native_transfer(client: &Client, rpc_url: &str, tx_hash: &str, expected_to: &str, min_value_wei: u128) -> Result<bool> {
    let tx: serde_json::Value = evm_rpc(client, rpc_url, "eth_getTransactionByHash", json!([tx_hash])).await?;
    let receipt: serde_json::Value = evm_rpc(client, rpc_url, "eth_getTransactionReceipt", json!([tx_hash])).await?;
    let Some(tx_obj) = tx.as_object() else {
        return Ok(false);
    };
    let Some(receipt_obj) = receipt.as_object() else {
        return Ok(false);
    };
    let status_ok = receipt_obj.get("status").and_then(|value| value.as_str()) == Some("0x1");
    let to_ok = tx_obj
        .get("to")
        .and_then(|value| value.as_str())
        .map(|to| to.eq_ignore_ascii_case(expected_to))
        .unwrap_or(false);
    let value_ok = tx_obj
        .get("value")
        .and_then(|value| value.as_str())
        .and_then(hex_to_u128)
        .map(|value| value >= min_value_wei)
        .unwrap_or(false);
    Ok(status_ok && to_ok && value_ok)
}

async fn verify_solana_native_transfer(
    client: &Client,
    rpc_url: &str,
    signature: &str,
    expected_to: &str,
    min_lamports: u64,
) -> Result<bool> {
    let tx: serde_json::Value = solana_rpc(
        client,
        rpc_url,
        "getTransaction",
        json!([
            signature,
            {
                "encoding": "json",
                "maxSupportedTransactionVersion": 0
            }
        ]),
    )
    .await?;
    let Some(result) = tx.as_object() else {
        return Ok(false);
    };
    let meta = result.get("meta").and_then(|value| value.as_object());
    let Some(meta) = meta else {
        return Ok(false);
    };
    if !meta.get("err").map(|value| value.is_null()).unwrap_or(false) {
        return Ok(false);
    }

    let account_keys = result
        .get("transaction")
        .and_then(|value| value.get("message"))
        .and_then(|value| value.get("accountKeys"))
        .and_then(|value| value.as_array())
        .cloned()
        .unwrap_or_default();
    let pre_balances = meta.get("preBalances").and_then(|value| value.as_array()).cloned().unwrap_or_default();
    let post_balances = meta.get("postBalances").and_then(|value| value.as_array()).cloned().unwrap_or_default();

    for (index, account) in account_keys.iter().enumerate() {
        let key = account.as_str().unwrap_or_default();
        if key != expected_to {
            continue;
        }
        let pre = pre_balances.get(index).and_then(|value| value.as_u64()).unwrap_or(0);
        let post = post_balances.get(index).and_then(|value| value.as_u64()).unwrap_or(0);
        if post.saturating_sub(pre) >= min_lamports {
            return Ok(true);
        }
    }
    Ok(false)
}

async fn verify_solana_usdt_transfer(
    client: &Client,
    rpc_url: &str,
    signature: &str,
    expected_to: &str,
    min_units: u64,
) -> Result<bool> {
    let tx: serde_json::Value = solana_rpc(
        client,
        rpc_url,
        "getTransaction",
        json!([
            signature,
            {
                "encoding": "jsonParsed",
                "maxSupportedTransactionVersion": 0
            }
        ]),
    )
    .await?;
    let Some(result) = tx.as_object() else {
        return Ok(false);
    };
    let Some(meta) = result.get("meta").and_then(|value| value.as_object()) else {
        return Ok(false);
    };
    if !meta.get("err").map(|value| value.is_null()).unwrap_or(false) {
        return Ok(false);
    }

    let account_keys = result
        .get("transaction")
        .and_then(|value| value.get("message"))
        .and_then(|value| value.get("accountKeys"))
        .and_then(|value| value.as_array())
        .cloned()
        .unwrap_or_default();
    let pre = token_balance_map(meta.get("preTokenBalances"));
    let post = token_balance_map(meta.get("postTokenBalances"));

    for (account_index, post_amount) in post {
        let pre_amount = pre.get(&account_index).copied().unwrap_or(0);
        if post_amount.saturating_sub(pre_amount) < min_units {
            continue;
        }
        let Some(account) = account_keys.get(account_index as usize).and_then(account_key_string) else {
            continue;
        };
        if account == expected_to {
            return Ok(true);
        }
    }
    Ok(false)
}

fn token_balance_map(value: Option<&serde_json::Value>) -> HashMap<u64, u64> {
    let mut balances = HashMap::new();
    let Some(items) = value.and_then(|value| value.as_array()) else {
        return balances;
    };
    for item in items {
        let Some(index) = item.get("accountIndex").and_then(|value| value.as_u64()) else {
            continue;
        };
        let amount = item
            .get("uiTokenAmount")
            .and_then(|value| value.get("amount"))
            .and_then(|value| value.as_str())
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(0);
        balances.insert(index, amount);
    }
    balances
}

fn account_key_string(value: &serde_json::Value) -> Option<String> {
    value
        .as_str()
        .map(ToOwned::to_owned)
        .or_else(|| value.get("pubkey").and_then(|value| value.as_str()).map(ToOwned::to_owned))
}

async fn verify_aptos_usdt_transfer(
    client: &Client,
    rpc_url: &str,
    tx_hash: &str,
    expected_to: &str,
    min_units: u128,
) -> Result<bool> {
    let base = rpc_url.trim_end_matches('/');
    let response = client.get(format!("{base}/transactions/by_hash/{tx_hash}")).send().await?;
    if !response.status().is_success() {
        return Ok(false);
    }
    let payload: serde_json::Value = response.json().await?;
    let success = payload.get("success").and_then(|value| value.as_bool()).unwrap_or(false);
    Ok(success && json_contains_text(&payload, expected_to) && json_contains_amount(&payload, min_units))
}

async fn verify_ton_usdt_transfer(
    client: &Client,
    api_url: &str,
    tx_hash: &str,
    expected_to: &str,
    min_units: u128,
) -> Result<bool> {
    let base = api_url.trim_end_matches('/');
    let response = client
        .get(format!("{base}/v2/blockchain/transactions/{tx_hash}"))
        .send()
        .await?;
    if !response.status().is_success() {
        return Ok(false);
    }
    let payload: serde_json::Value = response.json().await?;
    Ok(json_contains_text(&payload, expected_to) && json_contains_amount(&payload, min_units))
}

fn json_contains_text(value: &serde_json::Value, needle: &str) -> bool {
    match value {
        serde_json::Value::String(text) => text.eq_ignore_ascii_case(needle),
        serde_json::Value::Array(items) => items.iter().any(|item| json_contains_text(item, needle)),
        serde_json::Value::Object(map) => map.values().any(|item| json_contains_text(item, needle)),
        _ => false,
    }
}

fn json_contains_amount(value: &serde_json::Value, min_units: u128) -> bool {
    match value {
        serde_json::Value::String(text) => text.parse::<u128>().map(|amount| amount >= min_units).unwrap_or(false),
        serde_json::Value::Number(number) => number.as_u64().map(|amount| amount as u128 >= min_units).unwrap_or(false),
        serde_json::Value::Array(items) => items.iter().any(|item| json_contains_amount(item, min_units)),
        serde_json::Value::Object(map) => map.values().any(|item| json_contains_amount(item, min_units)),
        _ => false,
    }
}

async fn evm_rpc(client: &Client, rpc_url: &str, method: &str, params_value: serde_json::Value) -> Result<serde_json::Value> {
    let response: serde_json::Value = client
        .post(rpc_url)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": method,
            "params": params_value
        }))
        .send()
        .await?
        .json()
        .await?;
    Ok(response.get("result").cloned().unwrap_or(serde_json::Value::Null))
}

async fn solana_rpc(client: &Client, rpc_url: &str, method: &str, params_value: serde_json::Value) -> Result<serde_json::Value> {
    evm_rpc(client, rpc_url, method, params_value).await
}

async fn scheduler_loop(app: App) -> Result<()> {
    loop {
        let now = Utc::now().timestamp();
        let due = app.db.due_notifications(now)?;
        if !due.is_empty() {
            for notification in due {
                let notification_id = notification.id;
                if let Err(error) = process_notification(&app, notification).await {
                    tracing::error!(?error, notification_id, "notification processing failed");
                    app.db.mark_notification_failed(notification_id)?;
                }
            }
            continue;
        }

        let sleep_for = match app.db.next_notification()? {
            Some(notification) => Duration::from_secs((notification.notify_at - now).max(1) as u64),
            None => Duration::from_secs(3600),
        };
        tokio::select! {
            _ = time::sleep(sleep_for) => {}
            _ = app.wake_scheduler.notified() => {}
        }
    }
}

async fn process_notification(app: &App, notification: ScheduledNotification) -> Result<()> {
    match notification.kind.as_str() {
        "event_reminder" => {
            if let Some(event) = app.db.event_by_id(notification.target_id)? {
                app.bot
                    .send_message(
                        notification.chat_id,
                        format!(
                            "Уведомление о мероприятии\n{}\nДата: {}\nОписание: {}",
                            event.title,
                            format_ts(event.event_at, app.offset),
                            if event.description.is_empty() { "без описания" } else { &event.description }
                        ),
                        None,
                    )
                    .await?;
            }
        }
        "event_cleanup" => {
            if let Some(event) = app.db.event_by_id(notification.target_id)? {
                app.db.complete_event(&event, Utc::now().timestamp())?;
                app.wake_scheduler.notify_one();
            }
        }
        "memory" => {
            if let Some(memory) = app.db.memory_by_id(notification.target_id)? {
                app.bot
                    .send_message(notification.chat_id, format!("Напоминание из памяти\n{}", memory.text), None)
                    .await?;
                app.db.advance_memory(&memory, Utc::now().timestamp())?;
                app.wake_scheduler.notify_one();
            }
        }
        "smart_note" => {
            if let Some(note) = app.db.best_note(notification.target_id, Utc::now().timestamp())? {
                send_smart_note(app, notification.chat_id, note).await?;
                app.db.schedule_next_smart_note(notification.target_id, notification.chat_id, Utc::now().timestamp(), app.offset)?;
                app.wake_scheduler.notify_one();
            }
        }
        _ => {}
    }
    app.db.mark_notification_sent(notification.id)?;
    Ok(())
}

fn help_text() -> &'static str {
    "Привет. Я приложение для помощи с управлением временем.\nВыбери действие на панели ниже."
}

fn main_menu() -> InlineKeyboardMarkup {
    InlineKeyboardMarkup {
        inline_keyboard: vec![
            vec![button("Запомнить мероприятие", "menu:subscribe"), button("Запомнить сообщение", "menu:remember_message")],
            vec![button("Мои мероприятия", "menu:subscriptions"), button("Память", "menu:memory")],
            vec![button("Подписка", "menu:subscription"), button("Умная заметка", "menu:smart_note")],
        ],
    }
}

fn subscription_keyboard() -> InlineKeyboardMarkup {
    InlineKeyboardMarkup {
        inline_keyboard: vec![
            vec![button("Пробная неделя", "subscription:trial"), button("Промокод", "subscription:promo")],
            vec![button("Оплатить Stars", "subscription:stars"), button("Оплатить криптой", "subscription:crypto")],
            vec![button("USDT Aptos", "subscription:aptos_usdt"), button("USDT TON", "subscription:ton_usdt")],
            vec![button("USDT Solana", "subscription:solana_usdt")],
            vec![button("Назад", "flow:cancel")],
        ],
    }
}

fn invoice_keyboard(invoice_id: i64) -> InlineKeyboardMarkup {
    InlineKeyboardMarkup {
        inline_keyboard: vec![
            vec![button("Я оплатил", format!("invoice:tx:{invoice_id}"))],
            vec![button("Назад", "menu:subscription")],
        ],
    }
}

fn event_kind_keyboard() -> InlineKeyboardMarkup {
    InlineKeyboardMarkup {
        inline_keyboard: vec![
            vec![button("Единоразово", "event_kind:once"), button("Планово", "event_kind:planned")],
            vec![button("Отмена", "flow:cancel")],
        ],
    }
}

fn description_keyboard() -> InlineKeyboardMarkup {
    InlineKeyboardMarkup { inline_keyboard: vec![vec![button("Нет", "description:none")], vec![button("Отмена", "flow:cancel")]] }
}

fn repeat_keyboard() -> InlineKeyboardMarkup {
    InlineKeyboardMarkup {
        inline_keyboard: vec![
            vec![button("Без повтора", "repeat:once"), button("Ежедневно", "repeat:daily")],
            vec![button("Еженедельно", "repeat:weekly"), button("Ежемесячно", "repeat:monthly")],
            vec![button("Отмена", "flow:cancel")],
        ],
    }
}

fn notification_keyboard(selected: &HashSet<i64>) -> InlineKeyboardMarkup {
    let mark = |label: &str, value: i64| if selected.contains(&value) { format!("✓ {label}") } else { label.to_string() };
    InlineKeyboardMarkup {
        inline_keyboard: vec![
            vec![button(mark("Сутки", 1440), "notify_toggle:1440"), button(mark("Час", 60), "notify_toggle:60")],
            vec![button(mark("15 минут", 15), "notify_toggle:15")],
            vec![button(mark("Указанное время", 0), "notify_at")],
            vec![button("Готово", "notify_done")],
            vec![button("Отмена", "flow:cancel")],
        ],
    }
}

fn memory_frequency_keyboard() -> InlineKeyboardMarkup {
    InlineKeyboardMarkup {
        inline_keyboard: vec![
            vec![button("Каждый день", "memory_freq:daily"), button("Неделю", "memory_freq:weekly"), button("Месяц", "memory_freq:monthly")],
            vec![button("Отмена", "flow:cancel")],
        ],
    }
}

fn weekdays_keyboard(selected: &HashSet<i64>) -> InlineKeyboardMarkup {
    let names = [("Пн", 0), ("Вт", 1), ("Ср", 2), ("Чт", 3), ("Пт", 4), ("Сб", 5), ("Вс", 6)];
    let mut rows = Vec::new();
    for chunk in names.chunks(4) {
        rows.push(
            chunk
                .iter()
                .map(|(name, value)| {
                    let text = if selected.contains(value) { format!("✓ {name}") } else { name.to_string() };
                    button(text, format!("weekday_toggle:{value}"))
                })
                .collect(),
        );
    }
    rows.push(vec![button("Готово", "weekdays_done")]);
    rows.push(vec![button("Отмена", "flow:cancel")]);
    InlineKeyboardMarkup { inline_keyboard: rows }
}

fn memory_interval_keyboard(frequency: &str) -> InlineKeyboardMarkup {
    let unit = if frequency == "weekly" { "неделю" } else { "месяц" };
    InlineKeyboardMarkup {
        inline_keyboard: vec![
            vec![button(format!("1 {unit}"), "memory_interval:1"), button(format!("2 {unit}"), "memory_interval:2")],
            vec![button(format!("3 {unit}"), "memory_interval:3"), button(format!("4 {unit}"), "memory_interval:4")],
            vec![button("Отмена", "flow:cancel")],
        ],
    }
}

fn memory_time_keyboard() -> InlineKeyboardMarkup {
    InlineKeyboardMarkup {
        inline_keyboard: vec![
            vec![button("8:00", "memory_time:08:00"), button("12:00", "memory_time:12:00"), button("20:00", "memory_time:20:00")],
            vec![button("Другое время", "memory_time:custom")],
            vec![button("Отмена", "flow:cancel")],
        ],
    }
}

fn smart_note_keyboard(note_id: i64) -> InlineKeyboardMarkup {
    InlineKeyboardMarkup {
        inline_keyboard: vec![
            vec![button("Следующая", "smart:next"), button("Удалить", format!("smart:delete:{note_id}"))],
            vec![button("Добавить приоритет", format!("smart:priority:{note_id}"))],
        ],
    }
}

fn confirm_keyboard(kind: &str, id: i64) -> InlineKeyboardMarkup {
    InlineKeyboardMarkup {
        inline_keyboard: vec![vec![button("Да, удалить", format!("{kind}:delete:{id}")), button("Нет", "delete:cancel")]],
    }
}

fn button(text: impl Into<String>, callback_data: impl Into<String>) -> InlineKeyboardButton {
    InlineKeyboardButton { text: text.into(), callback_data: callback_data.into() }
}

fn set_session(app: &App, user_id: i64, session: Session) {
    app.sessions.lock().unwrap().insert(user_id, session);
}

fn take_session(app: &App, user_id: i64) -> Option<Session> {
    app.sessions.lock().unwrap().remove(&user_id)
}

fn clear_session(app: &App, user_id: i64) {
    app.sessions.lock().unwrap().remove(&user_id);
}

fn parse_title_and_datetime(text: &str, now: DateTime<Utc>, offset: FixedOffset) -> Option<(String, i64)> {
    let patterns = [
        Regex::new(r"(?P<date>\d{1,2}\.\d{1,2}\.\d{4})\s+(?P<time>\d{1,2}:\d{2})").ok()?,
        Regex::new(r"(?P<date>\d{1,2}\.\d{1,2})\s+(?P<time>\d{1,2}:\d{2})").ok()?,
    ];
    for pattern in patterns {
        if let Some(caps) = pattern.captures(text) {
            let matched = caps.get(0)?.as_str();
            let date = caps.name("date")?.as_str();
            let time = caps.name("time")?.as_str();
            let ts = parse_numeric_datetime(date, time, now, offset)?;
            let title = text.replace(matched, "").trim_matches(&[' ', ',', '.', '-', '—', ':'][..]).to_string();
            return Some((if title.is_empty() { "Мероприятие".to_string() } else { title }, ts));
        }
    }

    let tomorrow = Regex::new(r"завтра\s+(?P<time>\d{1,2}:\d{2})").ok()?;
    let lower_text = text.to_lowercase();
    if let Some(caps) = tomorrow.captures(&lower_text) {
        let time = parse_time(caps.name("time")?.as_str())?;
        let local_now = now.with_timezone(&offset);
        let date = local_now.date_naive() + ChronoDuration::days(1);
        let ts = local_timestamp(date, time, offset)?;
        let title = tomorrow.replace(text, "").trim().to_string();
        return Some((if title.is_empty() { "Мероприятие".to_string() } else { title }, ts));
    }
    None
}

fn parse_numeric_datetime(date: &str, time: &str, now: DateTime<Utc>, offset: FixedOffset) -> Option<i64> {
    let parts = date.split('.').collect::<Vec<_>>();
    let day = parts.get(0)?.parse::<u32>().ok()?;
    let month = parts.get(1)?.parse::<u32>().ok()?;
    let year = if parts.len() >= 3 {
        parts.get(2)?.parse::<i32>().ok()?
    } else {
        let local_year = now.with_timezone(&offset).year();
        local_year
    };
    let date = NaiveDate::from_ymd_opt(year, month, day)?;
    let time = parse_time(time)?;
    let mut ts = local_timestamp(date, time, offset)?;
    if parts.len() < 3 && ts <= now.timestamp() {
        let next_year_date = NaiveDate::from_ymd_opt(year + 1, month, day)?;
        ts = local_timestamp(next_year_date, time, offset)?;
    }
    Some(ts)
}

fn parse_time(value: &str) -> Option<NaiveTime> {
    let mut parts = value.split(':');
    NaiveTime::from_hms_opt(parts.next()?.parse().ok()?, parts.next()?.parse().ok()?, 0)
}

fn local_timestamp(date: NaiveDate, time: NaiveTime, offset: FixedOffset) -> Option<i64> {
    let naive = NaiveDateTime::new(date, time);
    offset.from_local_datetime(&naive).single().map(|dt| dt.timestamp())
}

fn is_time(value: &str) -> bool {
    parse_time(value).is_some()
}

fn format_ts(ts: i64, offset: FixedOffset) -> String {
    offset
        .timestamp_opt(ts, 0)
        .single()
        .map(|dt| format!("{:02}.{:02}.{} {:02}:{:02}", dt.day(), dt.month(), dt.year(), dt.hour(), dt.minute()))
        .unwrap_or_else(|| ts.to_string())
}

fn parse_offsets(raw: &str) -> Vec<i64> {
    raw.split(',').filter_map(|value| value.trim().parse::<i64>().ok()).collect()
}

fn next_event_time(event_at: i64, repeat_rule: &str) -> i64 {
    match repeat_rule {
        "daily" => event_at + 86_400,
        "weekly" => event_at + 7 * 86_400,
        "monthly" => event_at + 30 * 86_400,
        _ => event_at,
    }
}

fn next_memory_time(now: i64, frequency: &str, weekdays: &str, interval: i64, remind_time: &str, offset: FixedOffset) -> i64 {
    let local = offset.timestamp_opt(now, 0).single().unwrap();
    let time = parse_time(remind_time).unwrap_or_else(|| NaiveTime::from_hms_opt(8, 0, 0).unwrap());
    let date = local.date_naive();
    for day_shift in 0..370 {
        let candidate_date = date + ChronoDuration::days(day_shift);
        if frequency != "daily" && !weekday_matches(candidate_date.weekday().num_days_from_monday() as i64, weekdays) {
            continue;
        }
        if let Some(ts) = local_timestamp(candidate_date, time, offset) {
            if ts > now {
                return ts;
            }
        }
    }
    now + interval.max(1) * 86_400
}

fn next_smart_note_time(now: i64, offset: FixedOffset) -> i64 {
    let local_now = Utc.timestamp_opt(now, 0).single().unwrap().with_timezone(&offset);
    let time = NaiveTime::from_hms_opt(20, 0, 0).unwrap();
    let today = local_timestamp(local_now.date_naive(), time, offset).unwrap_or(now + 3600);
    if today > now {
        today
    } else {
        local_timestamp(local_now.date_naive() + ChronoDuration::days(1), time, offset).unwrap_or(now + 86_400)
    }
}

fn next_memory_after(previous: i64, frequency: &str, weekdays: &str, interval: i64) -> i64 {
    match frequency {
        "daily" => previous + 86_400,
        "weekly" => {
            let mut candidate = previous + 86_400;
            for _ in 0..(7 * interval.max(1) + 8) {
                let weekday = Utc.timestamp_opt(candidate, 0).single().unwrap().weekday().num_days_from_monday() as i64;
                if weekday_matches(weekday, weekdays) {
                    return candidate;
                }
                candidate += 86_400;
            }
            previous + interval.max(1) * 7 * 86_400
        }
        "monthly" => previous + interval.max(1) * 30 * 86_400,
        _ => previous + 86_400,
    }
}

fn weekday_matches(weekday: i64, raw: &str) -> bool {
    raw.is_empty() || raw.split(',').any(|value| value.trim().parse::<i64>().ok() == Some(weekday))
}

fn join_set(values: &HashSet<i64>) -> String {
    let mut values = values.iter().copied().collect::<Vec<_>>();
    values.sort_unstable();
    values.into_iter().map(|value| value.to_string()).collect::<Vec<_>>().join(",")
}

fn memory_label(memory: &MemoryRow) -> String {
    match memory.frequency.as_str() {
        "daily" => "каждый день".to_string(),
        "weekly" => format!("каждые {} нед.; дни: {}", memory.interval_value, weekdays_label(&memory.weekdays)),
        "monthly" => format!("каждые {} мес.; дни: {}", memory.interval_value, weekdays_label(&memory.weekdays)),
        other => other.to_string(),
    }
}

fn weekdays_label(raw: &str) -> String {
    let names = ["пн", "вт", "ср", "чт", "пт", "сб", "вс"];
    let labels = raw
        .split(',')
        .filter_map(|value| value.parse::<usize>().ok())
        .filter_map(|index| names.get(index))
        .copied()
        .collect::<Vec<_>>();
    if labels.is_empty() { "любой".to_string() } else { labels.join(", ") }
}

fn smart_score(note: &SmartNoteRow, now: i64) -> i64 {
    let days_since_seen = note.last_seen_at.map(|seen| (now - seen).max(0) / 86_400).unwrap_or(30);
    let age_days = (now - note.created_at).max(0) / 86_400;
    note.priority * 10 + days_since_seen * 2 + age_days / 5 - note.views_count
}

fn normalize_promo_code(raw: &str) -> Option<String> {
    let code = raw.trim().to_ascii_uppercase();
    let valid = (3..=64).contains(&code.len())
        && code
            .chars()
            .all(|ch| ch.is_ascii_uppercase() || ch.is_ascii_digit() || ch == '-' || ch == '_');
    valid.then_some(code)
}

fn is_safe_transaction_hash(raw: &str) -> bool {
    let value = raw.trim();
    (16..=160).contains(&value.len())
        && value
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | ':' | '.'))
}

fn is_solana_network(network: &str) -> bool {
    network.eq_ignore_ascii_case("solana") || network.eq_ignore_ascii_case("sol")
}

fn is_aptos_usdt_network(network: &str) -> bool {
    network.eq_ignore_ascii_case("aptos usdt")
}

fn is_ton_usdt_network(network: &str) -> bool {
    network.eq_ignore_ascii_case("ton usdt")
}

fn is_solana_usdt_network(network: &str) -> bool {
    network.eq_ignore_ascii_case("solana usdt")
}

fn usdt_amount_units(monthly_price_usd: f64) -> u128 {
    (monthly_price_usd * 1_000_000_f64).ceil() as u128
}

fn hex_to_u128(value: &str) -> Option<u128> {
    let trimmed = value.strip_prefix("0x").unwrap_or(value);
    u128::from_str_radix(trimmed, 16).ok()
}
