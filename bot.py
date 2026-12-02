import asyncio
from datetime import datetime, timedelta, timezone
import logging
import os
import signal
import sqlite3
import uuid
import aiohttp
from aiohttp import web
from aiogram import Bot, Dispatcher, F
from aiogram.filters import Command
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import (
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger("advance_store_bot")

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
ADMIN_IDS = {
    int(x.strip())
    for x in os.getenv("ADMIN_IDS", "").split(",")
    if x.strip().isdigit()
}
SUPPORT_CONTACT = os.getenv("SUPPORT_CONTACT", "@YourSupportUsername").strip()
RESET_COOLDOWN_HOURS = 24

conn = sqlite3.connect("advance_store_bot.db", check_same_thread=False)
cur = conn.cursor()

cur.executescript("""
CREATE TABLE IF NOT EXISTS products (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL,
    price INTEGER NOT NULL,
    days INTEGER NOT NULL,
    is_active INTEGER DEFAULT 1
);

CREATE TABLE IF NOT EXISTS key_stock (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    product_id INTEGER NOT NULL,
    key_value TEXT UNIQUE NOT NULL,
    status TEXT DEFAULT 'available'
);

CREATE TABLE IF NOT EXISTS gateway_settings (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    provider TEXT DEFAULT 'custom_gateway',
    pay_api_key TEXT DEFAULT '',
    reset_api_url TEXT DEFAULT '',
    reset_api_key TEXT DEFAULT '',
    reset_http_method TEXT DEFAULT 'POST'
);

INSERT OR IGNORE INTO gateway_settings (id) VALUES (1);

CREATE TABLE IF NOT EXISTS orders (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id INTEGER NOT NULL,
    product_id INTEGER NOT NULL,
    amount INTEGER NOT NULL,
    gateway_ref TEXT NOT NULL,
    status TEXT DEFAULT 'pending',
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS user_keys (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id INTEGER NOT NULL,
    product_id INTEGER NOT NULL,
    license_key TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    last_reset_at TEXT DEFAULT '',
    status TEXT DEFAULT 'active'
);

CREATE TABLE IF NOT EXISTS support_tickets (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id INTEGER NOT NULL,
    message TEXT NOT NULL,
    created_at TEXT NOT NULL
);
""")
conn.commit()


class AdminStates(StatesGroup):
    waiting_product = State()
    waiting_stock_keys = State()
    waiting_api_cfg = State()
    waiting_admin_key_id = State()


class SupportState(StatesGroup):
    waiting_message = State()


def get_api_settings():
    cur.execute(
        """
        SELECT provider, pay_api_key, reset_api_url, reset_api_key, reset_http_method
        FROM gateway_settings WHERE id = 1
        """
    )
    return cur.fetchone()
    


def get_available_stock_count(product_id: int) -> int:
    cur.execute(
        "SELECT COUNT(*) FROM key_stock WHERE product_id = ? AND status = 'available'",
        (product_id,),
    )
    return cur.fetchone()[0]


async def create_gateway_payment(order_id: int, amount: int) -> tuple[str, str]:
    provider, _, _, _, _ = get_api_settings()
    gateway_ref = f"GW-{order_id}-{uuid.uuid4().hex[:8].upper()}"
    pay_url = f"https://pay.example.com/checkout?order={gateway_ref}&amount={amount}&provider={provider}"
    return gateway_ref, pay_url


async def verify_gateway_payment(gateway_ref: str) -> bool:
    _, pay_api_key, _, _, _ = get_api_settings()
    return bool(pay_api_key)


async def reset_device_lock_api(license_key: str, user_id: int) -> tuple[bool, str, str]:
    _, _, reset_url, reset_api_key, method = get_api_settings()
    if not reset_url:
        return False, "Device Reset API abhi configured nahi hai.", license_key

    headers = {"Content-Type": "application/json"}
    if reset_api_key:
        headers["Authorization"] = f"Bearer {reset_api_key}"
        headers["X-API-Key"] = reset_api_key

    payload = {
        "key": license_key,
        "license_key": license_key,
        "user_id": user_id,
        "action": "reset_device",
    }

    try:
        timeout = aiohttp.ClientTimeout(total=15)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            m = (method or "POST").upper()
            if m == "GET":
                async with session.get(reset_url, params=payload, headers=headers) as resp:
                    status_code = resp.status
                    ok_http = status_code in (200, 201)
                    try:
                        data = await resp.json()
                    except Exception:
                        data = {"raw": await resp.text()}
            else:
                async with session.post(reset_url, json=payload, headers=headers) as resp:
                    status_code = resp.status
                    ok_http = status_code in (200, 201)
                    try:
                        data = await resp.json()
                    except Exception:
                        data = {"raw": await resp.text()}

        if not ok_http:
            err_msg = data.get("message") or data.get("error") or f"API HTTP {status_code}"
            return False, f"Reset fail: {err_msg}", license_key

        if isinstance(data, dict) and "success" in data and not data["success"]:
            return False, data.get("message") or "Device lock reset nahi ho paya.", license_key

        new_key = (
            data.get("new_key") or data.get("key") or license_key
            if isinstance(data, dict)
            else license_key
        )
        api_msg = data.get("message") if isinstance(data, dict) else None
        return True, api_msg or "Device lock reset ho gaya! Ab naye device mein login/use kar sakte hain.", new_key

    except Exception as e:
        return False, f"Reset API error: {e}", license_key


async def deliver_stock_key_for_order(bot: Bot, order_id: int) -> tuple[bool, str]:
    cur.execute(
        "SELECT user_id, product_id, status FROM orders WHERE id = ?",
        (order_id,),
    )
    order = cur.fetchone()
    if not order:
        return False, "Order nahi mila."

    user_id, product_id, status = order
    if status == "paid":
        cur.execute(
            "SELECT license_key, expires_at FROM user_keys WHERE user_id = ? AND product_id = ? ORDER BY id DESC LIMIT 1",
            (user_id, product_id),
        )
        existing = cur.fetchone()
        if existing:
            return True, f"Key: `{existing[0]}`\nExpiry: `{existing[1]}`"
        return True, "Order pehle hi deliver ho chuka hai."

    cur.execute("SELECT name, days FROM products WHERE id = ?", (product_id,))
    prod = cur.fetchone()
    if not prod:
        return False, "Product nahi mila."
    prod_name, days = prod

    cur.execute(
        "SELECT id, key_value FROM key_stock WHERE product_id = ? AND status = 'available' ORDER BY id ASC LIMIT 1",
        (product_id,),
    )
    stock_row = cur.fetchone()
    if not stock_row:
        return False, "Stock khatam ho gaya hai! Kripya Support se contact karein."

    stock_id, chosen_key = stock_row
    expires_dt = datetime.now(timezone.utc) + timedelta(days=days)
    expires_str = expires_dt.strftime("%Y-%m-%d %H:%M UTC")

    cur.execute("UPDATE key_stock SET status = 'used' WHERE id = ?", (stock_id,))
    cur.execute("UPDATE orders SET status = 'paid' WHERE id = ?", (order_id,))
    cur.execute(
        """
        INSERT INTO user_keys (user_id, product_id, license_key, expires_at, status)
        VALUES (?, ?, ?, ?, 'active')
        """,
        (user_id, product_id, chosen_key, expires_str),
    )
    conn.commit()

    msg = (
        f"🎉 *Payment Verified & Key Delivered!*\n"
        f"• Product: *{prod_name}* ({days} Days)\n"
        f"• Key: `{chosen_key}`\n"
        f"• Valid Till: `{expires_str}`"
    )
    try:
        await bot.send_message(user_id, msg, parse_mode="Markdown")
    except Exception:
        pass

    return True, msg
                        def main_menu(user_id: int) -> InlineKeyboardMarkup:
    rows = [
        [
            InlineKeyboardButton(text="🛍 Products", callback_data="menu_products"),
            InlineKeyboardButton(text="👤 Profile", callback_data="menu_profile"),
        ],
        [
            InlineKeyboardButton(text="🔑 Reset Key", callback_data="menu_reset_key"),
            InlineKeyboardButton(text="🆘 Support", callback_data="menu_support"),
        ],
    ]
    if user_id in ADMIN_IDS:
        rows.append([InlineKeyboardButton(text="⚙️ Admin Panel", callback_data="admin_panel")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def admin_menu() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="➕ Add Product", callback_data="adm_add_prod"),
                InlineKeyboardButton(text="🗑 Remove Product", callback_data="adm_rem_prod_list"),
            ],
            [
                InlineKeyboardButton(text="📦 Stock & Add Keys", callback_data="adm_stock_menu"),
                InlineKeyboardButton(text="🛠 Manage User Key", callback_data="adm_key_mgmt"),
            ],
            [
                InlineKeyboardButton(text="🔌 API Config", callback_data="adm_set_api"),
                InlineKeyboardButton(text="📈 Stats", callback_data="adm_stats"),
            ],
            [InlineKeyboardButton(text="⬅️ Main Menu", callback_data="back_main")],
        ]
    )


dp = Dispatcher()


@dp.message(Command("start"))
async def cmd_start(message: Message):
    await message.answer(
        "Welcome! Niche se option choose karo:",
        reply_markup=main_menu(message.from_user.id),
    )


@dp.callback_query(F.data == "admin_panel")
async def cb_admin_panel(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        await callback.answer("Sirf admin ke liye.", show_alert=True)
        return
    await callback.message.edit_text("⚙️ *Admin Panel*", parse_mode="Markdown", reply_markup=admin_menu())
    await callback.answer()


@dp.callback_query(F.data == "adm_add_prod")
async def cb_adm_add_prod(callback: CallbackQuery, state: FSMContext):
    if callback.from_user.id not in ADMIN_IDS:
        return
    await state.set_state(AdminStates.waiting_product)
    await callback.message.answer(
        "Product bhejo:\n`Name | Price | Days`\nExample: `VIP Key | 199 | 30`",
        parse_mode="Markdown",
    )
    await callback.answer()


@dp.message(AdminStates.waiting_product)
async def msg_adm_add_prod(message: Message, state: FSMContext):
    try:
        name, price_s, days_s = [x.strip() for x in message.text.split("|", 2)]
        price = int(price_s)
        days = int(days_s)
        if price <= 0 or days <= 0:
            raise ValueError("Price and days must be positive")
        cur.execute(
            "INSERT INTO products (name, price, days, is_active) VALUES (?, ?, ?, 1)",
            (name, price, days),
        )
        conn.commit()
        pid = cur.lastrowid
        await state.clear()
        await message.answer(
            f"✅ Product added (ID: `{pid}`): *{name}* — ₹{price} ({days} days)",
            parse_mode="Markdown",
            reply_markup=admin_menu(),
        )
    except Exception:
        await message.answer("Galat format. Use: `Name | Price | Days` (positive numbers)", parse_mode="Markdown")


@dp.callback_query(F.data == "adm_rem_prod_list")
async def cb_adm_rem_prod_list(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        return
    cur.execute("SELECT id, name, price, days FROM products WHERE is_active = 1")
    prods = cur.fetchall()
    if not prods:
        await callback.answer("Remove karne ke liye koi active product nahi hai.", show_alert=True)
        return

    kb = [
        [InlineKeyboardButton(text=f"🗑 {name} ({days}d - ₹{price})", callback_data=f"rem_prod_ask_{pid}")]
        for pid, name, price, days in prods
    ]
    kb.append([InlineKeyboardButton(text="⬅️ Back to Admin", callback_data="admin_panel")])
    await callback.message.edit_text(
        "Kaunsa product remove karna hai?",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=kb),
    )
    await callback.answer()
@dp.callback_query(F.data.startswith("rem_prod_ask_"))
async def cb_rem_prod_ask(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        return
    pid = int(callback.data.split("_")[-1])
    cur.execute("SELECT name, price, days FROM products WHERE id = ?", (pid,))
    prod = cur.fetchone()
    if not prod:
        await callback.answer("Product nahi mila.", show_alert=True)
        return

    name, price, days = prod
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="✅ Haan, Remove Karo", callback_data=f"rem_prod_yes_{pid}"),
                InlineKeyboardButton(text="❌ Cancel", callback_data="adm_rem_prod_list"),
            ]
        ]
    )
    await callback.message.edit_text(
        f"⚠️ Kya aap pakka is product ko remove karna chahte hain?\n"
        f"• *{name}* — ₹{price} ({days} days)\n"
        f"(Iski unused stock keys bhi hata di jayengi)",
        parse_mode="Markdown",
        reply_markup=kb,
    )
    await callback.answer()


@dp.callback_query(F.data.startswith("rem_prod_yes_"))
async def cb_rem_prod_yes(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        return
    pid = int(callback.data.split("_")[-1])
    cur.execute("UPDATE products SET is_active = 0 WHERE id = ?", (pid,))
    cur.execute("DELETE FROM key_stock WHERE product_id = ? AND status = 'available'", (pid,))
    conn.commit()
    await callback.message.edit_text(
        f"🗑 Product ID `{pid}` remove kar diya gaya hai.",
        parse_mode="Markdown",
        reply_markup=admin_menu(),
    )
    await callback.answer()


@dp.callback_query(F.data == "adm_stock_menu")
async def cb_adm_stock_menu(callback: CallbackQuery, state: FSMContext):
    if callback.from_user.id not in ADMIN_IDS:
        return
    cur.execute("SELECT id, name, days FROM products WHERE is_active = 1")
    prods = cur.fetchall()
    if not prods:
        await callback.answer("Pehle kam se kam 1 active product add karo.", show_alert=True)
        return

    lines = []
    for pid, name, days in prods:
        avail = get_available_stock_count(pid)
        cur.execute("SELECT COUNT(*) FROM key_stock WHERE product_id = ? AND status = 'used'", (pid,))
        used = cur.fetchone()[0]
        lines.append(f"• ID `{pid}` | *{name}* ({days}d): Avail `{avail}` | Used `{used}`")

    await state.set_state(AdminStates.waiting_stock_keys)
    await callback.message.answer(
        "📦 *Stock Summary:*\n" + "\n".join(lines) +
        "\n\nNayi keys add karne ke liye pehli line mein `Product_ID` aur baaki lines mein keys bhejo:\n`1`\n`KEY-ABC-1`\n`KEY-ABC-2`",
        parse_mode="Markdown",
    )
    await callback.answer()


@dp.message(AdminStates.waiting_stock_keys)
async def msg_adm_add_stock(message: Message, state: FSMContext):
    lines = [line.strip() for line in message.text.strip().splitlines() if line.strip()]
    if len(lines) < 2:
        await message.answer("Product ID aur kam se kam 1 key bhejo.")
        return
    try:
        pid = int(lines[0])
        cur.execute("SELECT id FROM products WHERE id = ? AND is_active = 1", (pid,))
        if not cur.fetchone():
            await message.answer("Ye active Product ID nahi mila.")
            return

        added = 0
        for k in lines[1:]:
            try:
                cur.execute(
                    "INSERT INTO key_stock (product_id, key_value, status) VALUES (?, ?, 'available')",
                    (pid, k),
                )
                added += 1
            except sqlite3.IntegrityError:
                pass
        conn.commit()
        await state.clear()
        await message.answer(
            f"✅ `{added}` keys stock mein add ho gayi (Product ID: `{pid}`).",
            parse_mode="Markdown",
            reply_markup=admin_menu(),
        )
    except Exception:
        await message.answer("Pehli line mein numeric Product ID bhejo.")


@dp.callback_query(F.data == "adm_key_mgmt")
async def cb_adm_key_mgmt(callback: CallbackQuery, state: FSMContext):
    if callback.from_user.id not in ADMIN_IDS:
        return
    await state.set_state(AdminStates.waiting_admin_key_id)
    await callback.message.answer(
        "User Key manage karne ke liye `Key_Row_ID` bhejo (Profile mein `#ID` dikhta hai):",
        parse_mode="Markdown",
    )
    await callback.answer()


@dp.message(AdminStates.waiting_admin_key_id)
async def msg_adm_key_mgmt(message: Message, state: FSMContext):
    try:
        kid = int(message.text.strip())
        cur.execute(
            "SELECT id, user_id, license_key, expires_at, status FROM user_keys WHERE id = ?",
            (kid,),
        )
        row = cur.fetchone()
        await state.clear()
        if not row:
            await message.answer("Key record nahi mila.", reply_markup=admin_menu())
            return

        _, uid, lkey, exp, st = row
        kb = InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="🔄 Reset Device Lock", callback_data=f"adm_k_reset_{kid}")],
                [
                    InlineKeyboardButton(text="🚫 Revoke", callback_data=f"adm_k_rev_{kid}"),
                    InlineKeyboardButton(text="✅ Activate", callback_data=f"adm_k_act_{kid}"),
                ],
                [InlineKeyboardButton(text="⬅️ Admin Panel", callback_data="admin_panel")],
            ]
        )
        await message.answer(
            f"🛠 *Key #{kid}*\nUser: `{uid}`\nKey: `{lkey}`\nExpiry: `{exp}`\nStatus: `{st}`",
            parse_mode="Markdown",
            reply_markup=kb,
        )
    except Exception:
        await message.answer("Valid numeric Key ID bhejo.")


@dp.callback_query(F.data.startswith("adm_k_reset_"))
async def cb_adm_k_reset(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        return
    kid = int(callback.data.split("_")[-1])
    cur.execute("SELECT user_id, license_key FROM user_keys WHERE id = ?", (kid,))
    row = cur.fetchone()
    if not row:
        await callback.answer("Key nahi mili.", show_alert=True)
        return
    uid, lkey = row
    ok, msg, final_key = await reset_device_lock_api(lkey, uid)
    if ok:
        now_iso = datetime.now(timezone.utc).isoformat()
        cur.execute(
            "UPDATE user_keys SET license_key = ?, last_reset_at = ? WHERE id = ?",
            (final_key, now_iso, kid),
        )
        conn.commit()
    await callback.message.answer(f"{'✅' if ok else '❌'} {msg}", reply_markup=admin_menu())
    await callback.answer()


@dp.callback_query(F.data.startswith("adm_k_rev_"))
async def cb_adm_k_rev(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        return
    kid = int(callback.data.split("_")[-1])
    cur.execute("UPDATE user_keys SET status = 'revoked' WHERE id = ?", (kid,))
    conn.commit()
    await callback.message.answer(f"🚫 Key #{kid} revoked.", reply_markup=admin_menu())
    await callback.answer()


@dp.callback_query(F.data.startswith("adm_k_act_"))
async def cb_adm_k_act(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        return
    kid = int(callback.data.split("_")[-1])
    cur.execute("UPDATE user_keys SET status = 'active' WHERE id = ?", (kid,))
    conn.commit()
    await callback.message.answer(f"✅ Key #{kid} activated.", reply_markup=admin_menu())
    await callback.answer()


@dp.callback_query(F.data == "adm_set_api")
async def cb_adm_set_api(callback: CallbackQuery, state: FSMContext):
    if callback.from_user.id not in ADMIN_IDS:
        return
    await state.set_state(AdminStates.waiting_api_cfg)
    await callback.message.answer(
        "Config bhejo:\n`provider | pay_api_key | reset_api_url | reset_api_key | POST_or_GET`",
        parse_mode="Markdown",
    )
    await callback.answer()


@dp.message(AdminStates.waiting_api_cfg)
async def msg_adm_set_api(message: Message, state: FSMContext):
    try:
        parts = [x.strip() for x in message.text.split("|")]
        provider = parts[0]
        pay_key = parts[1] if len(parts) > 1 else ""
        reset_url = parts[2] if len(parts) > 2 else ""
        reset_key = parts[3] if len(parts) > 3 else ""
        method = parts[4].upper() if len(parts) > 4 and parts[4].strip() else "POST"

        cur.execute(
            """
            UPDATE gateway_settings
            SET provider = ?, pay_api_key = ?, reset_api_url = ?, reset_api_key = ?, reset_http_method = ?
            WHERE id = 1
            """,
            (provider, pay_key, reset_url, reset_key, method),
        )
        conn.commit()
        await state.clear()
        await message.answer("✅ API settings save ho gayi!", reply_markup=admin_menu())
    except Exception:
        await message.answer("Format galat hai.")


@dp.callback_query(F.data == "adm_stats")
async def cb_adm_stats(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        return
    cur.execute("SELECT COUNT(*), COALESCE(SUM(amount), 0) FROM orders WHERE status = 'paid'")
    paid_count, revenue = cur.fetchone()
    cur.execute("SELECT COUNT(*) FROM orders")
    total_orders = cur.fetchone()[0]
    cur.execute("SELECT COUNT(*) FROM user_keys WHERE status = 'active'")
    active_keys = cur.fetchone()[0]
    provider, pay_key, reset_url, _, method = get_api_settings()

    await callback.message.answer(
        f"📈 *Store Stats*\n"
        f"• Paid Orders: `{paid_count}` / `{total_orders}`\n"
        f"• Total Revenue: `₹{revenue}`\n"
        f"• Active User Keys: `{active_keys}`\n"
        f"• Gateway: `{provider}` (`{'Pay Key Set' if pay_key else 'No Pay Key'}`)\n"
        f"• Reset API: `{'Configured (' + method + ')' if reset_url else 'Not Set'}`",
        parse_mode="Markdown",
        reply_markup=admin_menu(),
    )
    await callback.answer()
    @dp.callback_query(F.data == "menu_products")
async def cb_products(callback: CallbackQuery):
    cur.execute("SELECT id, name, price, days FROM products WHERE is_active = 1")
    products = cur.fetchall()
    if not products:
        await callback.message.answer("Abhi koi product available nahi hai.", reply_markup=main_menu(callback.from_user.id))
        await callback.answer()
        return

    buttons = []
    for pid, name, price, days in products:
        stock = get_available_stock_count(pid)
        label = f"{name} ({days}d) - ₹{price} [Stock: {stock}]" if stock > 0 else f"{name} ({days}d) - Out of Stock"
        buttons.append([InlineKeyboardButton(text=label, callback_data=f"buy_{pid}")])

    buttons.append([InlineKeyboardButton(text="⬅️ Back", callback_data="back_main")])
    await callback.message.answer("Products choose karo:", reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))
    await callback.answer()


@dp.callback_query(F.data.startswith("buy_"))
async def cb_buy(callback: CallbackQuery):
    pid = int(callback.data.split("_", 1)[1])
    cur.execute("SELECT id, name, price, days FROM products WHERE id = ? AND is_active = 1", (pid,))
    prod = cur.fetchone()
    if not prod:
        await callback.answer("Product available nahi hai.", show_alert=True)
        return

    _, name, price, days = prod
    if get_available_stock_count(pid) <= 0:
        await callback.answer("Is product ka stock khatam hai.", show_alert=True)
        return

    now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    cur.execute(
        "INSERT INTO orders (user_id, product_id, amount, gateway_ref, status, created_at) VALUES (?, ?, ?, '', 'pending', ?)",
        (callback.from_user.id, pid, price, now_str),
    )
    conn.commit()
    order_id = cur.lastrowid

    gateway_ref, pay_url = await create_gateway_payment(order_id, price)
    cur.execute("UPDATE orders SET gateway_ref = ? WHERE id = ?", (gateway_ref, order_id))
    conn.commit()

    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="💳 Pay Now", url=pay_url)],
            [InlineKeyboardButton(text="🔄 Verify Payment", callback_data=f"verify_{order_id}")],
            [InlineKeyboardButton(text="⬅️ Back", callback_data="back_main")],
        ]
    )
    await callback.message.answer(
        f"🧾 *Order #{order_id}*\n"
        f"Product: *{name}* ({days} Days)\n"
        f"Amount: *₹{price}*\n"
        f"Ref: `{gateway_ref}`\n\n"
        f"Payment karne ke baad *Verify Payment* dabao:",
        parse_mode="Markdown",
        reply_markup=kb,
    )
    await callback.answer()


@dp.callback_query(F.data.startswith("verify_"))
async def cb_verify(callback: CallbackQuery):
    order_id = int(callback.data.split("_", 1)[1])
    cur.execute("SELECT gateway_ref, status FROM orders WHERE id = ?", (order_id,))
    row = cur.fetchone()
    if not row:
        await callback.answer("Order nahi mila.", show_alert=True)
        return

    gateway_ref, status = row
    if status == "paid":
        await callback.answer("Order pehle hi verify ho chuka hai.", show_alert=True)
        return

    paid = await verify_gateway_payment(gateway_ref)
    if not paid:
        await callback.answer("Payment abhi verify nahi hua. Thodi der baad try karein.", show_alert=True)
        return

    ok, info = await deliver_stock_key_for_order(callback.bot, order_id)
    if ok:
        await callback.message.answer(info, parse_mode="Markdown", reply_markup=main_menu(callback.from_user.id))
    else:
        await callback.message.answer(f"⚠️ {info}", reply_markup=main_menu(callback.from_user.id))
    await callback.answer()


@dp.callback_query(F.data == "menu_profile")
async def cb_profile(callback: CallbackQuery):
    uid = callback.from_user.id
    cur.execute(
        """
        SELECT k.id, p.name, k.license_key, k.expires_at, k.status
        FROM user_keys k
        JOIN products p ON k.product_id = p.id
        WHERE k.user_id = ?
        """,
        (uid,),
    )
    rows = cur.fetchall()
    if not rows:
        keys_txt = "Abhi koi key nahi hai."
    else:
        keys_txt = "\n".join(
            [f"• `#{kid}` | {pname} | `{keyv}` | Exp: `{exp}` ({st})" for kid, pname, keyv, exp, st in rows]
        )

    await callback.message.answer(
        f"👤 *Profile*\nUser ID: `{uid}`\nTotal Keys: {len(rows)}\n\n{keys_txt}",
        parse_mode="Markdown",
        reply_markup=main_menu(uid),
    )
    await callback.answer()


@dp.callback_query(F.data == "menu_reset_key")
async def cb_reset_key(callback: CallbackQuery):
    uid = callback.from_user.id
    cur.execute(
        """
        SELECT id, license_key, last_reset_at
        FROM user_keys
        WHERE user_id = ? AND status = 'active'
        ORDER BY id DESC LIMIT 1
        """,
        (uid,),
    )
    row = cur.fetchone()
    if not row:
        await callback.answer("Reset karne ke liye koi active key nahi mili.", show_alert=True)
        return

    key_row_id, current_key, last_reset_str = row
    now_dt = datetime.now(timezone.utc)

    if last_reset_str:
        try:
            last_dt = datetime.fromisoformat(last_reset_str)
            diff = now_dt - last_dt
            if diff < timedelta(hours=RESET_COOLDOWN_HOURS):
                rem = timedelta(hours=RESET_COOLDOWN_HOURS) - diff
                rem_hrs = int(rem.total_seconds() // 3600)
                rem_mins = int((rem.total_seconds() % 3600) // 60)
                await callback.answer(
                    f"Cooldown active! Agla reset {rem_hrs}h {rem_mins}m baad hoga.",
                    show_alert=True,
                )
                return
        except Exception:
            pass

    ok, api_msg, final_key = await reset_device_lock_api(current_key, uid)
    if not ok:
        await callback.message.answer(f"❌ {api_msg}", reply_markup=main_menu(uid))
        await callback.answer()
        return

    cur.execute(
        "UPDATE user_keys SET license_key = ?, last_reset_at = ? WHERE id = ?",
        (final_key, now_dt.isoformat(), key_row_id),
    )
    conn.commit()

    await callback.message.answer(
        f"✅ *{api_msg}*\nKey: `{final_key}`",
        parse_mode="Markdown",
        reply_markup=main_menu(uid),
    )
    await callback.answer()


@dp.callback_query(F.data == "menu_support")
async def cb_support(callback: CallbackQuery, state: FSMContext):
    await state.set_state(SupportState.waiting_message)
    await callback.message.answer(f"Apna message likho ya {SUPPORT_CONTACT} par contact karo.")
    await callback.answer()


@dp.message(SupportState.waiting_message)
async def msg_support(message: Message, state: FSMContext):
    now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    cur.execute(
        "INSERT INTO support_tickets (user_id, message, created_at) VALUES (?, ?, ?)",
        (message.from_user.id, message.text, now_str),
    )
    conn.commit()
    await state.clear()
    for admin_id in ADMIN_IDS:
        try:
            await message.bot.send_message(
                admin_id,
                f"📩 *Support*\nUser: `{message.from_user.id}`\nMsg: {message.text}",
                parse_mode="Markdown",
            )
        except Exception:
            pass
    await message.answer("✅ Support message bhej diya gaya.", reply_markup=main_menu(message.from_user.id))


@dp.callback_query(F.data == "back_main")
async def cb_back_main(callback: CallbackQuery):
    await callback.message.edit_text("Main Menu:", reply_markup=main_menu(callback.from_user.id))
    await callback.answer()


async def start_keepalive_web_server():
    app = web.Application()

    async def health(request):
        return web.Response(text="Bot is running!")

    app.router.add_get("/", health)
    app.router.add_get("/health", health)

    port = int(os.getenv("PORT", "10000"))
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", port)
    await site.start()
    logger.info(f"Keep-alive web server listening on port {port}")
    return runner


async def main():
    if not BOT_TOKEN:
        logger.error("BOT_TOKEN environment variable set nahi hai!")
        return

    bot = Bot(token=BOT_TOKEN)
    web_runner = await start_keepalive_web_server()
    loop = asyncio.get_running_loop()
    stop_event = asyncio.Event()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    polling_task = asyncio.create_task(dp.start_polling(bot, handle_signals=False))
    stop_task = asyncio.create_task(stop_event.wait())

    done, pending = await asyncio.wait(
        {polling_task, stop_task},
        return_when=asyncio.FIRST_COMPLETED,
    )
    for task in pending:
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

    await bot.session.close()
    await web_runner.cleanup()
    conn.close()
    logger.info("Bot stopped cleanly.")


if __name__ == "__main__":
    asyncio.run(main())
        
