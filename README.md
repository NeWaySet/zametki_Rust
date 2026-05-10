# Zametki Rust Bot

Экономная Rust-версия Telegram-бота для управления временем: мероприятия, напоминания, память, умные заметки и подписка.

## Возможности

- Мероприятия: единоразовые и плановые.
- Уведомления: за сутки, за час, за 15 минут или ровно в указанное время мероприятия.
- Память: повторяющиеся сообщения по дням, неделям, месяцам и времени.
- Умная заметка: scoring-алгоритм без нейронки, автоматическая отправка по расписанию.
- Подписка: пробная неделя, промокоды, Telegram Stars, crypto invoice.
- Крипто-направления: EVM/Polygon, USDT Aptos, USDT TON, USDT Solana.
- Отдельная таблица `scheduled_notifications`, планировщик спит до ближайшей задачи.

## Настройка

Создайте `.env`:

```powershell
copy .env.example .env
notepad .env
```

Минимально нужен `BOT_TOKEN`. Остальные параметры нужны для оплаты и RPC-проверки транзакций.

## Запуск через Docker

```powershell
docker compose up --build -d
```

Логи:

```powershell
docker compose logs -f
```

Остановка:

```powershell
docker compose down
```

SQLite хранится в Docker volume `bot-data`.

## Локальная сборка

```powershell
cargo build --release
```

## Смартконтракт

Reference scaffold лежит в:

```text
contracts/SubscriptionAccess.sol
```

Перед боевым использованием контракту нужны аудит, тесты, лимиты, мониторинг и безопасная настройка owner/treasury.
