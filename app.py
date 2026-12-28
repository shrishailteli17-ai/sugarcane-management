from flask import (  # type: ignore
    Flask, render_template, request, jsonify,
    redirect, url_for, flash, session, Response
)
from werkzeug.security import generate_password_hash, check_password_hash  # type: ignore
import csv, io, math, os, secrets, sqlite3, urllib.request, urllib.parse, urllib.error, json, time
from functools import wraps
from datetime import date, timedelta

app = Flask(__name__)
app.secret_key = os.environ.get("FLASK_SECRET_KEY") or "sugarcane-gang-fixed-secret-key-2026"
app.permanent_session_lifetime = timedelta(days=30)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATABASE = os.path.join(BASE_DIR, "gang_management.db")
UPLOAD_FOLDER = os.path.join(BASE_DIR, "static", "uploads", "workers")
os.makedirs(UPLOAD_FOLDER, exist_ok=True)
ALLOWED_IMAGE_EXTENSIONS = {"png", "jpg", "jpeg", "webp"}

PHONE_SMS_URL = os.environ.get("PHONE_SMS_URL", "https://www.traccar.org/sms/")
PHONE_SMS_TOKEN = os.environ.get("PHONE_SMS_TOKEN", "")

TURSO_DATABASE_URL = os.environ.get("TURSO_DATABASE_URL", "").strip()
TURSO_AUTH_TOKEN = os.environ.get("TURSO_AUTH_TOKEN", "").strip()


# =====================================
# DATABASE CONNECTION (TURSO HTTP / LOCAL SQLITE)
# =====================================

class TursoRow:
    def __init__(self, columns, values):
        self._values = tuple(values)
        self._map = dict(zip(columns, values))

    def __getitem__(self, key):
        return self._values[key] if isinstance(key, int) else self._map[key]

    def keys(self):
        return self._map.keys()


class TursoCursorWrapper:
    def __init__(self, columns, rows):
        self._columns = columns
        self._rows = rows
        self._idx = 0

    def fetchone(self):
        if self._idx < len(self._rows):
            row = TursoRow(self._columns, self._rows[self._idx])
            self._idx += 1
            return row
        return None

    def fetchall(self):
        rest = [TursoRow(self._columns, r) for r in self._rows[self._idx:]]
        self._idx = len(self._rows)
        return rest


class TursoConnectionWrapper:
    def __init__(self, url, token):
        self._url = url.replace("libsql://", "https://").rstrip("/") + "/v2/pipeline"
        self._token = token

    def _encode_arg(self, val):
        if val is None:
            return {"type": "null"}
        if isinstance(val, bool):
            return {"type": "integer", "value": "1" if val else "0"}
        if isinstance(val, int):
            return {"type": "integer", "value": str(val)}
        if isinstance(val, float):
            return {"type": "float", "value": val}
        return {"type": "text", "value": str(val)}

    def _decode_cell(self, cell):
        t = cell.get("type")
        if t == "null":
            return None
        if t == "integer":
            return int(cell["value"])
        if t == "float":
            return float(cell["value"])
        return cell.get("value")

    def execute(self, sql, params=()):
        if sql.strip().upper() in ("BEGIN", "COMMIT", "ROLLBACK"):
            return TursoCursorWrapper([], [])
        stmt = {"sql": sql}
        if params:
            stmt["args"] = [self._encode_arg(p) for p in params]
        payload = json.dumps({
            "requests": [{"type": "execute", "stmt": stmt}, {"type": "close"}]
        }).encode("utf-8")
        req = urllib.request.Request(
            self._url,
            data=payload,
            headers={
                "Authorization": f"Bearer {self._token}",
                "Content-Type": "application/json"
            },
            method="POST"
        )
        with urllib.request.urlopen(req, timeout=15) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        res = data["results"][0]
        if res["type"] == "error":
            raise sqlite3.OperationalError(res["error"]["message"])
        result_obj = res["response"]["result"]
        cols = [c["name"] for c in result_obj.get("cols", [])]
        rows = [[self._decode_cell(cell) for cell in r] for r in result_obj.get("rows", [])]
        return TursoCursorWrapper(cols, rows)

    def commit(self): pass
    def rollback(self): pass
    def close(self): pass


def execute_batch(conn, statements):
    """Run multiple SQL write statements in batched Turso pipeline calls (or loop in SQLite)."""
    if not statements:
        return
    if isinstance(conn, TursoConnectionWrapper):
        chunk_size = 50
        for i in range(0, len(statements), chunk_size):
            chunk = statements[i:i + chunk_size]
            reqs = []
            for sql, params in chunk:
                stmt = {"sql": sql}
                if params:
                    stmt["args"] = [conn._encode_arg(p) for p in params]
                reqs.append({"type": "execute", "stmt": stmt})
            reqs.append({"type": "close"})
            payload = json.dumps({"requests": reqs}).encode("utf-8")
            req = urllib.request.Request(
                conn._url,
                data=payload,
                headers={
                    "Authorization": f"Bearer {conn._token}",
                    "Content-Type": "application/json"
                },
                method="POST"
            )
            with urllib.request.urlopen(req, timeout=20) as resp:
                data = json.loads(resp.read().decode("utf-8"))
            for res in data.get("results", []):
                if res.get("type") == "error":
                    raise sqlite3.OperationalError(res["error"]["message"])
    else:
        for sql, params in statements:
            conn.execute(sql, params)


def get_db():
    if TURSO_DATABASE_URL and TURSO_AUTH_TOKEN:
        return TursoConnectionWrapper(TURSO_DATABASE_URL, TURSO_AUTH_TOKEN)
    conn = sqlite3.connect(DATABASE, timeout=15)
    conn.row_factory = sqlite3.Row
    return conn


# =====================================
# CREATE / MIGRATE DATABASE TABLES (MULTI-GANG)
# =====================================

def init_db():
    conn = get_db()

    conn.execute("""
        CREATE TABLE IF NOT EXISTS gangs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            supervisor_mobile TEXT NOT NULL UNIQUE,
            pin_hash TEXT NOT NULL,
            gang_name_en TEXT NOT NULL DEFAULT 'My Sugarcane Gang',
            gang_name_kn TEXT NOT NULL DEFAULT 'ನನ್ನ ಕಬ್ಬು ಗ್ಯಾಂಗ್',
            rate_per_ton REAL NOT NULL DEFAULT 439,
            commission REAL NOT NULL DEFAULT 750,
            sms_token TEXT NOT NULL DEFAULT '',
            last_from_date TEXT NOT NULL DEFAULT '',
            last_to_date TEXT NOT NULL DEFAULT '',
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)

    # Migrate existing single-gang settings into gang_id = 1 if gangs is empty
    gang_count = conn.execute("SELECT COUNT(*) FROM gangs").fetchone()[0]
    if gang_count == 0:
        has_settings = conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='settings'"
        ).fetchone()
        sup_mobile, rate_val, comm_val, l_from, l_to = "", 439.0, 750.0, "", ""
        if has_settings:
            old_s = conn.execute("SELECT * FROM settings WHERE id = 1").fetchone()
            if old_s:
                keys = set(old_s.keys())
                sup_mobile = (old_s["supervisor_mobile"] or "").strip() if "supervisor_mobile" in keys else ""
                if "rate_per_ton" in keys and old_s["rate_per_ton"] is not None:
                    rate_val = float(old_s["rate_per_ton"])
                if "commission" in keys and old_s["commission"] is not None:
                    comm_val = float(old_s["commission"])
                if "last_from_date" in keys and old_s["last_from_date"]:
                    l_from = old_s["last_from_date"]
                if "last_to_date" in keys and old_s["last_to_date"]:
                    l_to = old_s["last_to_date"]

        if sup_mobile:
            conn.execute("""
                INSERT INTO gangs (
                    id, supervisor_mobile, pin_hash, gang_name_en, gang_name_kn,
                    rate_per_ton, commission, sms_token, last_from_date, last_to_date
                )
                VALUES (1, ?, ?, 'Teli Gang Nandeshwar', 'ತೇಲಿ ಗ್ಯಾಂಗ್ ನಂದೇಶ್ವರ', ?, ?, ?, ?, ?)
            """, (
                sup_mobile, generate_password_hash("1234"),
                rate_val, comm_val, PHONE_SMS_TOKEN, l_from, l_to
            ))

    conn.execute("""
        CREATE TABLE IF NOT EXISTS workers (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            gang_id INTEGER NOT NULL DEFAULT 1,
            english_name TEXT NOT NULL,
            kannada_name TEXT NOT NULL,
            mobile TEXT NOT NULL,
            is_active INTEGER NOT NULL DEFAULT 1,
            profile_pic TEXT NOT NULL DEFAULT '',
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    w_cols = [r["name"] for r in conn.execute("PRAGMA table_info(workers)").fetchall()]
    if "gang_id" not in w_cols:
        conn.execute("ALTER TABLE workers ADD COLUMN gang_id INTEGER NOT NULL DEFAULT 1")
    if "is_active" not in w_cols:
        conn.execute("ALTER TABLE workers ADD COLUMN is_active INTEGER NOT NULL DEFAULT 1")
    if "profile_pic" not in w_cols:
        conn.execute("ALTER TABLE workers ADD COLUMN profile_pic TEXT NOT NULL DEFAULT ''")

    conn.execute("""
        CREATE TABLE IF NOT EXISTS daily_trips (
            gang_id INTEGER NOT NULL DEFAULT 1,
            work_date TEXT NOT NULL,
            trip_count INTEGER NOT NULL DEFAULT 1,
            PRIMARY KEY (gang_id, work_date)
        )
    """)
    dt_cols = [r["name"] for r in conn.execute("PRAGMA table_info(daily_trips)").fetchall()]
    if "gang_id" not in dt_cols:
        conn.execute("""
            CREATE TABLE daily_trips_new (
                gang_id INTEGER NOT NULL DEFAULT 1,
                work_date TEXT NOT NULL,
                trip_count INTEGER NOT NULL DEFAULT 1,
                PRIMARY KEY (gang_id, work_date)
            )
        """)
        conn.execute("""
            INSERT INTO daily_trips_new (gang_id, work_date, trip_count)
            SELECT 1, work_date, trip_count FROM daily_trips
        """)
        conn.execute("DROP TABLE daily_trips")
        conn.execute("ALTER TABLE daily_trips_new RENAME TO daily_trips")

    conn.execute("""
        CREATE TABLE IF NOT EXISTS trip_trolleys (
            gang_id INTEGER NOT NULL DEFAULT 1,
            work_date TEXT NOT NULL,
            trip_no INTEGER NOT NULL DEFAULT 1,
            trolley_count INTEGER NOT NULL DEFAULT 2,
            owner_mode TEXT NOT NULL DEFAULT 'same',
            PRIMARY KEY (gang_id, work_date, trip_no)
        )
    """)
    tt_cols = [r["name"] for r in conn.execute("PRAGMA table_info(trip_trolleys)").fetchall()]
    if "owner_mode" not in tt_cols:
        conn.execute("ALTER TABLE trip_trolleys ADD COLUMN owner_mode TEXT NOT NULL DEFAULT 'same'")

    conn.execute("""
        CREATE TABLE IF NOT EXISTS attendance (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            worker_id INTEGER NOT NULL,
            work_date TEXT NOT NULL,
            trip_no INTEGER NOT NULL DEFAULT 1,
            morning INTEGER NOT NULL DEFAULT 0,
            loading INTEGER NOT NULL DEFAULT 0,
            afternoon INTEGER NOT NULL DEFAULT 0,
            sessions INTEGER NOT NULL DEFAULT 0,
            saved_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(worker_id, work_date, trip_no),
            FOREIGN KEY(worker_id) REFERENCES workers(id)
        )
    """)

    conn.execute("""
        CREATE TABLE IF NOT EXISTS tonnage (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            gang_id INTEGER NOT NULL DEFAULT 1,
            work_date TEXT NOT NULL,
            trip_no INTEGER NOT NULL DEFAULT 1,
            tons INTEGER NOT NULL DEFAULT 0,
            kg INTEGER NOT NULL DEFAULT 0,
            total_tons REAL NOT NULL DEFAULT 0,
            rate_per_ton REAL NOT NULL DEFAULT 439,
            commission REAL NOT NULL DEFAULT 750,
            tonnage_amount REAL NOT NULL DEFAULT 0,
            total_amount REAL NOT NULL DEFAULT 0,
            remaining_deleted INTEGER NOT NULL DEFAULT 0,
            saved_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(gang_id, work_date, trip_no)
        )
    """)
    t_cols = [r["name"] for r in conn.execute("PRAGMA table_info(tonnage)").fetchall()]
    if "gang_id" not in t_cols:
        has_rd = "remaining_deleted" in t_cols
        conn.execute("""
            CREATE TABLE tonnage_new (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                gang_id INTEGER NOT NULL DEFAULT 1,
                work_date TEXT NOT NULL,
                trip_no INTEGER NOT NULL DEFAULT 1,
                tons INTEGER NOT NULL DEFAULT 0,
                kg INTEGER NOT NULL DEFAULT 0,
                total_tons REAL NOT NULL DEFAULT 0,
                rate_per_ton REAL NOT NULL DEFAULT 439,
                commission REAL NOT NULL DEFAULT 750,
                tonnage_amount REAL NOT NULL DEFAULT 0,
                total_amount REAL NOT NULL DEFAULT 0,
                remaining_deleted INTEGER NOT NULL DEFAULT 0,
                saved_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(gang_id, work_date, trip_no)
            )
        """)
        rd_expr = "COALESCE(remaining_deleted, 0)" if has_rd else "0"
        conn.execute(f"""
            INSERT INTO tonnage_new (
                id, gang_id, work_date, trip_no, tons, kg, total_tons,
                rate_per_ton, commission, tonnage_amount, total_amount,
                remaining_deleted, saved_at
            )
            SELECT
                id, 1, work_date, trip_no, tons, kg, total_tons,
                rate_per_ton, commission, tonnage_amount, total_amount,
                {rd_expr}, saved_at
            FROM tonnage
        """)
        conn.execute("DROP TABLE tonnage")
        conn.execute("ALTER TABLE tonnage_new RENAME TO tonnage")

    conn.execute("""
        CREATE TABLE IF NOT EXISTS tonnage_trolleys (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            gang_id INTEGER NOT NULL DEFAULT 1,
            work_date TEXT NOT NULL,
            trip_no INTEGER NOT NULL DEFAULT 1,
            trolley_no INTEGER NOT NULL DEFAULT 1,
            owner_name TEXT NOT NULL DEFAULT '',
            tons INTEGER NOT NULL DEFAULT 0,
            kg INTEGER NOT NULL DEFAULT 0,
            total_tons REAL NOT NULL DEFAULT 0,
            rate_per_ton REAL NOT NULL DEFAULT 439,
            commission REAL NOT NULL DEFAULT 750,
            tonnage_amount REAL NOT NULL DEFAULT 0,
            total_amount REAL NOT NULL DEFAULT 0,
            saved_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(gang_id, work_date, trip_no, trolley_no)
        )
    """)

    conn.execute("""
        CREATE TABLE IF NOT EXISTS advances (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            worker_id INTEGER NOT NULL,
            tx_date TEXT NOT NULL,
            amount_added REAL NOT NULL DEFAULT 0,
            amount_returned REAL NOT NULL DEFAULT 0,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY(worker_id) REFERENCES workers(id)
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS middle_taken (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            worker_id INTEGER NOT NULL,
            tx_date TEXT NOT NULL,
            amount_added REAL NOT NULL DEFAULT 0,
            amount_returned REAL NOT NULL DEFAULT 0,
            note TEXT NOT NULL DEFAULT '',
            is_paid INTEGER NOT NULL DEFAULT 0,
            paid_date TEXT NOT NULL DEFAULT '',
            paid_from_date TEXT NOT NULL DEFAULT '',
            paid_to_date TEXT NOT NULL DEFAULT '',
            carry_after_date TEXT NOT NULL DEFAULT '',
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY(worker_id) REFERENCES workers(id)
        )
    """)
    mt_cols = [r["name"] for r in conn.execute("PRAGMA table_info(middle_taken)").fetchall()]
    if "note" not in mt_cols:
        conn.execute("ALTER TABLE middle_taken ADD COLUMN note TEXT NOT NULL DEFAULT ''")
    if "is_paid" not in mt_cols:
        conn.execute("ALTER TABLE middle_taken ADD COLUMN is_paid INTEGER NOT NULL DEFAULT 0")
    if "paid_date" not in mt_cols:
        conn.execute("ALTER TABLE middle_taken ADD COLUMN paid_date TEXT NOT NULL DEFAULT ''")
    if "paid_from_date" not in mt_cols:
        conn.execute("ALTER TABLE middle_taken ADD COLUMN paid_from_date TEXT NOT NULL DEFAULT ''")
    if "paid_to_date" not in mt_cols:
        conn.execute("ALTER TABLE middle_taken ADD COLUMN paid_to_date TEXT NOT NULL DEFAULT ''")
    if "carry_after_date" not in mt_cols:
        conn.execute("ALTER TABLE middle_taken ADD COLUMN carry_after_date TEXT NOT NULL DEFAULT ''")

    conn.execute("""
        CREATE TABLE IF NOT EXISTS worker_needs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            worker_id INTEGER NOT NULL,
            tx_date TEXT NOT NULL,
            amount REAL NOT NULL DEFAULT 0,
            is_paid INTEGER NOT NULL DEFAULT 0,
            paid_date TEXT DEFAULT '',
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY(worker_id) REFERENCES workers(id)
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS trip_payments (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            worker_id INTEGER NOT NULL,
            from_date TEXT NOT NULL,
            to_date TEXT NOT NULL,
            gross_payment INTEGER NOT NULL DEFAULT 0,
            worker_needs_deducted REAL NOT NULL DEFAULT 0,
            middle_taken_deducted REAL NOT NULL DEFAULT 0,
            hecchad_deducted REAL NOT NULL DEFAULT 0,
            net_payment REAL NOT NULL DEFAULT 0,
            paid_date TEXT NOT NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(worker_id, from_date, to_date),
            FOREIGN KEY(worker_id) REFERENCES workers(id)
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS paid_work_dates (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            worker_id INTEGER NOT NULL,
            work_date TEXT NOT NULL,
            wage_paid INTEGER NOT NULL DEFAULT 0,
            paid_date TEXT NOT NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(worker_id, work_date),
            FOREIGN KEY(worker_id) REFERENCES workers(id)
        )
    """)
    tp_cols = [r["name"] for r in conn.execute("PRAGMA table_info(trip_payments)").fetchall()]
    if "hecchad_deducted" not in tp_cols:
        conn.execute("ALTER TABLE trip_payments ADD COLUMN hecchad_deducted REAL NOT NULL DEFAULT 0")
    if "middle_taken_deducted" not in tp_cols:
        conn.execute("ALTER TABLE trip_payments ADD COLUMN middle_taken_deducted REAL NOT NULL DEFAULT 0")

    conn.execute("""
        CREATE TABLE IF NOT EXISTS hecchad_amounts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            worker_id INTEGER NOT NULL,
            from_date TEXT NOT NULL,
            to_date TEXT NOT NULL,
            tx_date TEXT NOT NULL,
            amount REAL NOT NULL DEFAULT 0,
            is_deducted INTEGER NOT NULL DEFAULT 0,
            deducted_date TEXT DEFAULT '',
            deducted_from_date TEXT DEFAULT '',
            deducted_to_date TEXT DEFAULT '',
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(worker_id, from_date, to_date),
            FOREIGN KEY(worker_id) REFERENCES workers(id)
        )
    """)
    hc_cols = [r["name"] for r in conn.execute("PRAGMA table_info(hecchad_amounts)").fetchall()]
    if "deducted_from_date" not in hc_cols:
        conn.execute("ALTER TABLE hecchad_amounts ADD COLUMN deducted_from_date TEXT DEFAULT ''")
    if "deducted_to_date" not in hc_cols:
        conn.execute("ALTER TABLE hecchad_amounts ADD COLUMN deducted_to_date TEXT DEFAULT ''")

    try:
        conn.execute("ALTER TABLE gangs ADD COLUMN recovery_pin_hash TEXT DEFAULT ''")
    except Exception:
        pass

    conn.commit()
    conn.close()


init_db()


# =====================================
# AUTH & GANG HELPERS
# =====================================

def current_gang_id():
    return int(session.get("gang_id", 0))


def login_required(f):
    @wraps(f)
    def decorated_function(*args, **kwargs):
        if not session.get("supervisor_logged_in") or not session.get("gang_id"):
            if (
                request.path.startswith("/save-")
                or request.path.startswith("/set-")
                or request.path == "/transliterate"
            ):
                return jsonify({"error": "Authentication required"}), 401
            return redirect(url_for("login", next=request.full_path))
        return f(*args, **kwargs)
    return decorated_function


def is_strong_password(password):
    if len(password) < 8:
        return False
    has_digit = any(ch.isdigit() for ch in password)
    has_symbol = any(not ch.isalnum() for ch in password)
    return has_digit and has_symbol


def get_gang(conn, gang_id):
    return conn.execute("SELECT * FROM gangs WHERE id = ?", (gang_id,)).fetchone()


def safe_float(value, default=0.0):
    try:
        if value is None or value == "":
            return default
        return float(value)
    except (TypeError, ValueError):
        return default


def safe_int(value, default=0):
    try:
        if value is None or value == "":
            return default
        return int(float(value))
    except (TypeError, ValueError):
        return default


def whole_rupees(value, default=0):
    """Round half-up to whole rupees (no paise shown or stored for payments)."""
    x = safe_float(value, float(default))
    return int(math.floor(x + 0.5)) if x >= 0 else int(math.ceil(x - 0.5))


def allocate_whole_rupees(total_whole, session_shares):
    """Split a whole-rupee total by sessions so wages sum exactly to total."""
    total_whole = whole_rupees(total_whole)
    shares = [(k, max(0, safe_int(sess))) for k, sess in session_shares]
    total_sess = sum(sess for _, sess in shares)
    if total_sess <= 0 or total_whole == 0:
        return {k: 0 for k, _ in shares}
    exact = {k: total_whole * sess / total_sess for k, sess in shares}
    wages = {k: int(math.floor(v)) for k, v in exact.items()}
    leftover = total_whole - sum(wages.values())
    order = sorted(
        (k for k, sess in shares if sess > 0),
        key=lambda k: (-(exact[k] - wages[k]), k)
    )
    i = 0
    while leftover > 0 and order:
        wages[order[i % len(order)]] += 1
        leftover -= 1
        i += 1
    return wages


def normalize_date(raw_date):
    today = date.today().isoformat()
    if not raw_date:
        return today
    try:
        d = date.fromisoformat(str(raw_date))
        if d.year < 2000 or d.year > 2100:
            return today
        return d.isoformat()
    except (ValueError, TypeError):
        return today


def format_display_date(iso_date):
    try:
        return date.fromisoformat(iso_date).strftime("%d-%m-%Y")
    except (ValueError, TypeError):
        return iso_date


def calculate_sessions(morning, loading, afternoon):
    morning, loading, afternoon = safe_int(morning), safe_int(loading), safe_int(afternoon)
    if loading:
        return 1 + morning + afternoon
    return 1 if (morning and afternoon) else 0


def get_settings(conn, gang_id):
    row = conn.execute(
        "SELECT rate_per_ton, commission FROM gangs WHERE id = ?", (gang_id,)
    ).fetchone()
    if row:
        return safe_float(row["rate_per_ton"], 439.0), safe_float(row["commission"], 750.0)
    return 439.0, 750.0


def get_trip_count(conn, gang_id, work_date):
    trip_row = conn.execute(
        "SELECT trip_count FROM daily_trips WHERE gang_id = ? AND work_date = ?",
        (gang_id, work_date)
    ).fetchone()
    saved_att = conn.execute("""
        SELECT COALESCE(MAX(a.trip_no), 1) AS max_trip
        FROM attendance a
        JOIN workers w ON w.id = a.worker_id
        WHERE w.gang_id = ? AND a.work_date = ?
    """, (gang_id, work_date)).fetchone()
    saved_ton = conn.execute(
        "SELECT COALESCE(MAX(trip_no), 1) AS max_trip FROM tonnage WHERE gang_id = ? AND work_date = ?",
        (gang_id, work_date)
    ).fetchone()
    return max(
        safe_int(trip_row["trip_count"], 1) if trip_row else 1,
        safe_int(saved_att["max_trip"], 1) if saved_att else 1,
        safe_int(saved_ton["max_trip"], 1) if saved_ton else 1,
        1
    )


def get_trolley_mode(conn, gang_id, work_date, trip_no=1):
    row = conn.execute(
        "SELECT owner_mode FROM trip_trolleys WHERE gang_id = ? AND work_date = ? AND trip_no = ?",
        (gang_id, work_date, trip_no)
    ).fetchone()
    return row["owner_mode"] if (row and row["owner_mode"] == "different") else "same"


def get_pending_tonnage_trips(conn, gang_id, limit=7):
    rows = conn.execute("""
        SELECT a.work_date, a.trip_no, SUM(a.sessions) AS total_sessions
        FROM attendance a
        JOIN workers w ON w.id = a.worker_id
        LEFT JOIN tonnage t
            ON t.gang_id = w.gang_id
            AND t.work_date = a.work_date
            AND t.trip_no = a.trip_no
        WHERE w.gang_id = ? AND w.is_active = 1
        GROUP BY a.work_date, a.trip_no
        HAVING SUM(a.sessions) > 0 AND COALESCE(MAX(t.total_tons), 0) <= 0
        ORDER BY a.work_date DESC, a.trip_no ASC
        LIMIT ?
    """, (gang_id, limit)).fetchall()
    today_str = date.today().isoformat()
    return [{
        "work_date": r["work_date"],
        "trip_no": safe_int(r["trip_no"], 1),
        "total_sessions": safe_int(r["total_sessions"]),
        "is_today": r["work_date"] == today_str
    } for r in rows]


def compute_date_trip_wages(conn, gang_id, work_date, trip_count):
    ton_rows = conn.execute(
        "SELECT trip_no, total_tons, total_amount FROM tonnage WHERE gang_id = ? AND work_date = ?",
        (gang_id, work_date)
    ).fetchall()
    ton_by_trip = {
        safe_int(r["trip_no"], 1): {
            "has_tonnage": safe_float(r["total_tons"]) > 0,
            "total_amount": whole_rupees(r["total_amount"]) if safe_float(r["total_tons"]) > 0 else 0
        } for r in ton_rows
    }
    att_rows = conn.execute("""
        SELECT a.worker_id, a.trip_no, a.sessions
        FROM attendance a
        JOIN workers w ON w.id = a.worker_id
        WHERE w.gang_id = ? AND a.work_date = ? AND w.is_active = 1
    """, (gang_id, work_date)).fetchall()
    active_workers = conn.execute(
        "SELECT id FROM workers WHERE gang_id = ? AND is_active = 1", (gang_id,)
    ).fetchall()

    trip_session_totals = {t: 0 for t in range(1, trip_count + 1)}
    att_map = {}
    for r in att_rows:
        wid, tno, sess = safe_int(r["worker_id"]), safe_int(r["trip_no"], 1), safe_int(r["sessions"])
        att_map[(wid, tno)] = sess
        if tno in trip_session_totals:
            trip_session_totals[tno] += sess

    per_trip_info = {}
    for tno in range(1, trip_count + 1):
        t_info = ton_by_trip.get(tno, {"has_tonnage": False, "total_amount": 0})
        t_sess = trip_session_totals.get(tno, 0)
        per_sess = whole_rupees(safe_float(t_info["total_amount"]) / t_sess) if (t_info["has_tonnage"] and t_sess > 0) else 0
        per_trip_info[tno] = {
            "has_tonnage": t_info["has_tonnage"],
            "total_amount": t_info["total_amount"],
            "trip_sessions": t_sess,
            "per_session": per_sess
        }

    worker_ids = [int(w["id"]) for w in active_workers]
    allocated = {}
    for tno in range(1, trip_count + 1):
        if per_trip_info[tno]["has_tonnage"]:
            allocated[tno] = allocate_whole_rupees(
                per_trip_info[tno]["total_amount"],
                [(wid, att_map.get((wid, tno), 0)) for wid in worker_ids]
            )
        else:
            allocated[tno] = {wid: 0 for wid in worker_ids}
    worker_trip_wages = {}
    for wid in worker_ids:
        worker_trip_wages[wid] = {}
        for tno in range(1, trip_count + 1):
            worker_trip_wages[wid][tno] = {
                "sessions": att_map.get((wid, tno), 0),
                "wage": allocated[tno].get(wid, 0),
                "has_tonnage": per_trip_info[tno]["has_tonnage"]
            }
    return per_trip_info, worker_trip_wages


def compute_range_trip_wages(conn, gang_id, date_list, active_worker_ids):
    """Fetch daily_trips, tonnage, and attendance for an entire date range in 3 queries
    instead of per-day queries (prevents Turso HTTP timeouts on Render)."""
    if not date_list:
        return {}, {}, {}, {}, set()

    from_d, to_d = date_list[0], date_list[-1]

    dt_rows = conn.execute("""
        SELECT work_date, trip_count
        FROM daily_trips
        WHERE gang_id = ? AND work_date >= ? AND work_date <= ?
    """, (gang_id, from_d, to_d)).fetchall()
    dt_map = {r["work_date"]: safe_int(r["trip_count"], 1) for r in dt_rows}

    ton_rows = conn.execute("""
        SELECT work_date, trip_no, total_tons, total_amount
        FROM tonnage
        WHERE gang_id = ? AND work_date >= ? AND work_date <= ?
    """, (gang_id, from_d, to_d)).fetchall()

    ton_map = {}
    max_ton_trip = {}
    for r in ton_rows:
        wd = r["work_date"]
        tno = safe_int(r["trip_no"], 1)
        if tno > max_ton_trip.get(wd, 1):
            max_ton_trip[wd] = tno
        t_tons = safe_float(r["total_tons"])
        has_ton = t_tons > 0
        ton_map[(wd, tno)] = {
            "has_tonnage": has_ton,
            "total_tons": round(t_tons, 3) if has_ton else 0.0,
            "total_amount": whole_rupees(r["total_amount"]) if has_ton else 0
        }

    att_rows = conn.execute("""
        SELECT a.worker_id, a.work_date, a.trip_no, a.sessions, w.is_active
        FROM attendance a
        JOIN workers w ON w.id = a.worker_id
        WHERE w.gang_id = ? AND a.work_date >= ? AND a.work_date <= ?
    """, (gang_id, from_d, to_d)).fetchall()

    att_map = {}
    max_att_trip = {}
    has_att_date = set()
    for r in att_rows:
        wd = r["work_date"]
        tno = safe_int(r["trip_no"], 1)
        if tno > max_att_trip.get(wd, 1):
            max_att_trip[wd] = tno
        if safe_int(r["is_active"], 0) == 1:
            wid = safe_int(r["worker_id"])
            att_map[(wid, wd, tno)] = safe_int(r["sessions"])
            has_att_date.add((wid, wd))

    trip_counts = {}
    allocated_wages = {}
    for iso_d in date_list:
        tc = max(dt_map.get(iso_d, 1), max_att_trip.get(iso_d, 1), max_ton_trip.get(iso_d, 1), 1)
        trip_counts[iso_d] = tc
        for tno in range(1, tc + 1):
            t_info = ton_map.get((iso_d, tno), {"has_tonnage": False, "total_tons": 0.0, "total_amount": 0})
            if t_info["has_tonnage"]:
                allocated_wages[(iso_d, tno)] = allocate_whole_rupees(
                    t_info["total_amount"],
                    [(wid, att_map.get((wid, iso_d, tno), 0)) for wid in active_worker_ids]
                )
            else:
                allocated_wages[(iso_d, tno)] = {wid: 0 for wid in active_worker_ids}

    return trip_counts, ton_map, att_map, allocated_wages, has_att_date


def build_enriched_workers_for_date(conn, gang_id, selected_date, order_by="w.id DESC"):
    worker_list = conn.execute(f"""
        SELECT w.*, a.attendance_id, COALESCE(a.present_sessions, 0) AS present_sessions
        FROM workers w
        LEFT JOIN (
            SELECT worker_id, COUNT(id) AS attendance_id, SUM(sessions) AS present_sessions
            FROM attendance
            WHERE work_date = ?
            GROUP BY worker_id
        ) a ON w.id = a.worker_id
        WHERE w.gang_id = ? AND w.is_active = 1
        ORDER BY {order_by}
    """, (selected_date, gang_id)).fetchall()

    trip_count = get_trip_count(conn, gang_id, selected_date)
    per_trip_info, worker_trip_wages = compute_date_trip_wages(conn, gang_id, selected_date, trip_count)

    enriched_workers = []
    for w in worker_list:
        wid = int(w["id"])
        trips_data, total_wage, any_tonnage = [], 0, False
        for tno in range(1, trip_count + 1):
            td = worker_trip_wages.get(wid, {}).get(tno, {"sessions": 0, "wage": 0, "has_tonnage": False})
            if td["has_tonnage"]:
                any_tonnage = True
            total_wage += td["wage"]
            trips_data.append({
                "trip_no": tno, "sessions": td["sessions"],
                "wage": td["wage"], "has_tonnage": td["has_tonnage"]
            })
        enriched_workers.append({
            "id": w["id"], "english_name": w["english_name"], "kannada_name": w["kannada_name"],
            "mobile": w["mobile"], "profile_pic": w["profile_pic"],
            "attendance_id": w["attendance_id"], "present_sessions": safe_int(w["present_sessions"]),
            "trips_data": trips_data, "total_wage": whole_rupees(total_wage), "any_tonnage": any_tonnage
        })
    return enriched_workers, trip_count, per_trip_info


# =====================================
# SIGNUP, LOGIN, LOGOUT & GANG SETTINGS
# =====================================

@app.route('/signup', methods=['GET', 'POST'])
def signup():
    if session.get("supervisor_logged_in") and session.get("gang_id"):
        return redirect(url_for("home"))

    if request.method == 'POST':
        mobile = "".join(ch for ch in request.form.get("mobile", "") if ch.isdigit())
        pin = (request.form.get("password") or request.form.get("pin") or "").strip()
        confirm_pin = (request.form.get("confirm_password") or request.form.get("confirm_pin") or "").strip()
        recovery_pin = request.form.get("recovery_pin", "").strip()
        gang_name_en = request.form.get("gang_name_en", "").strip()
        gang_name_kn = request.form.get("gang_name_kn", "").strip()

        if len(mobile) != 10:
            flash("Please enter a valid 10-digit mobile number.", "error")
            return render_template("signup.html")
        if not is_strong_password(pin):
            flash("Password must be at least 8 characters and include at least 1 number and 1 symbol (e.g., Gang@2026).", "error")
            return render_template("signup.html")
        if pin != confirm_pin:
            flash("Password and Confirm Password do not match.", "error")
            return render_template("signup.html")
        if not (recovery_pin.isdigit() and len(recovery_pin) == 8):
            flash("Recovery PIN must be exactly 8 digits.", "error")
            return render_template("signup.html")
        if not gang_name_en or not gang_name_kn:
            flash("Please enter your Gang Name in both English and Kannada.", "error")
            return render_template("signup.html")

        conn = get_db()
        existing = conn.execute(
            "SELECT id FROM gangs WHERE supervisor_mobile = ?", (mobile,)
        ).fetchone()
        if existing:
            conn.close()
            flash("This mobile number is already registered. Please log in.", "error")
            return redirect(url_for("login"))

        conn.execute("""
            INSERT INTO gangs (supervisor_mobile, pin_hash, recovery_pin_hash, gang_name_en, gang_name_kn)
            VALUES (?, ?, ?, ?, ?)
        """, (
            mobile,
            generate_password_hash(pin),
            generate_password_hash(recovery_pin),
            gang_name_en,
            gang_name_kn
        ))
        conn.commit()
        new_gang = conn.execute(
            "SELECT * FROM gangs WHERE supervisor_mobile = ?", (mobile,)
        ).fetchone()
        conn.close()

        session["supervisor_logged_in"] = True
        session["gang_id"] = int(new_gang["id"])
        session["supervisor_mobile"] = mobile
        session["gang_name_en"] = new_gang["gang_name_en"]
        session["gang_name_kn"] = new_gang["gang_name_kn"]

        flash("Gang created successfully! Welcome.", "success")
        return redirect(url_for("home"))

    return render_template("signup.html")


@app.route('/ping')
def ping():
    return "OK", 200


@app.route('/login', methods=['GET', 'POST'])
def login():
    if request.method == 'GET' and session.get("supervisor_logged_in") and session.get("gang_id"):
        return redirect(url_for("home"))

    if request.method == 'POST':
        mobile = "".join(ch for ch in request.form.get("mobile", "") if ch.isdigit())
        pin = (request.form.get("password") or request.form.get("pin") or "").strip()

        if len(mobile) != 10 or not pin:
            flash("Enter your 10-digit mobile number and password.", "error")
            return render_template("login.html", pending_mobile=mobile)

        conn = get_db()
        gang = conn.execute(
            "SELECT * FROM gangs WHERE supervisor_mobile = ?", (mobile,)
        ).fetchone()
        conn.close()

        if not gang or not check_password_hash(gang["pin_hash"], pin):
            flash("Invalid mobile number or password.", "error")
            return render_template("login.html", pending_mobile=mobile)

        session.permanent = True
        session["supervisor_logged_in"] = True
        session["gang_id"] = int(gang["id"])
        session["supervisor_mobile"] = gang["supervisor_mobile"]
        session["gang_name_en"] = gang["gang_name_en"]
        session["gang_name_kn"] = gang["gang_name_kn"]
        next_url = request.args.get("next") or url_for("home")
        if not next_url.startswith("/") or next_url.startswith("/login"):
            next_url = url_for("home")
        flash(f"Logged in to {gang['gang_name_en']}.", "success")
        return redirect(next_url)

    return render_template("login.html", pending_mobile="")


@app.route('/logout')
def logout():
    session.clear()
    flash("Logged out successfully.", "success")
    return redirect(url_for("login"))


@app.route('/forgot-password', methods=['GET', 'POST'])
def forgot_password():
    if session.get("supervisor_logged_in") and session.get("gang_id"):
        return redirect(url_for("home"))

    if request.method == 'POST':
        mobile = "".join(ch for ch in (request.form.get("mobile") or request.form.get("phone") or "") if ch.isdigit())
        recovery_pin = request.form.get("recovery_pin", "").strip()
        new_password = (request.form.get("new_password") or "").strip()
        confirm_password = (request.form.get("confirm_password") or "").strip()

        if len(mobile) != 10:
            flash("Please enter a valid 10-digit mobile number.", "error")
            return render_template("forgot_password.html", pending_mobile=mobile)

        if not (recovery_pin.isdigit() and len(recovery_pin) == 8):
            flash("Recovery PIN must be exactly 8 digits.", "error")
            return render_template("forgot_password.html", pending_mobile=mobile)

        if not is_strong_password(new_password):
            flash("New password must be at least 8 characters and include at least 1 number and 1 symbol (e.g., Gang@2026).", "error")
            return render_template("forgot_password.html", pending_mobile=mobile)

        if new_password != confirm_password:
            flash("New password and Confirm password do not match.", "error")
            return render_template("forgot_password.html", pending_mobile=mobile)

        conn = get_db()
        gang = conn.execute(
            "SELECT id, recovery_pin_hash FROM gangs WHERE supervisor_mobile = ?",
            (mobile,)
        ).fetchone()

        if not gang or not gang["recovery_pin_hash"] or not check_password_hash(gang["recovery_pin_hash"], recovery_pin):
            conn.close()
            flash("Invalid mobile number or recovery PIN.", "error")
            return render_template("forgot_password.html", pending_mobile=mobile)

        conn.execute(
            "UPDATE gangs SET pin_hash = ? WHERE id = ?",
            (generate_password_hash(new_password), gang["id"])
        )
        conn.commit()
        conn.close()

        flash("Password reset successful! You can now log in with your new password.", "success")
        return redirect(url_for("login"))

    return render_template("forgot_password.html", pending_mobile="")


@app.route('/settings', methods=['GET', 'POST'])
@login_required
def settings_page():
    gid = current_gang_id()
    conn = get_db()
    gang = get_gang(conn, gid)

    if request.method == 'POST':
        gang_name_en = request.form.get("gang_name_en", "").strip()
        gang_name_kn = request.form.get("gang_name_kn", "").strip()
        sms_token = request.form.get("sms_token", "").strip()
        new_pin = (request.form.get("new_password") or request.form.get("new_pin") or "").strip()
        new_recovery_pin = request.form.get("new_recovery_pin", "").strip()

        if not gang_name_en or not gang_name_kn:
            conn.close()
            flash("Gang Name (English and Kannada) cannot be empty.", "error")
            return redirect(url_for("settings_page"))

        if new_pin and not is_strong_password(new_pin):
            conn.close()
            flash("New password must be at least 8 characters with at least 1 number and 1 symbol.", "error")
            return redirect(url_for("settings_page"))

        if new_recovery_pin and not (new_recovery_pin.isdigit() and len(new_recovery_pin) == 8):
            conn.close()
            flash("Recovery PIN must be exactly 8 digits.", "error")
            return redirect(url_for("settings_page"))

        updates = ["gang_name_en = ?", "gang_name_kn = ?", "sms_token = ?"]
        params = [gang_name_en, gang_name_kn, sms_token]

        if new_pin:
            updates.append("pin_hash = ?")
            params.append(generate_password_hash(new_pin))

        if new_recovery_pin:
            updates.append("recovery_pin_hash = ?")
            params.append(generate_password_hash(new_recovery_pin))

        params.append(gid)
        conn.execute(f"UPDATE gangs SET {', '.join(updates)} WHERE id = ?", tuple(params))
        conn.commit()
        conn.close()

        session["gang_name_en"] = gang_name_en
        session["gang_name_kn"] = gang_name_kn
        flash("Gang settings updated successfully.", "success")
        return redirect(url_for("settings_page"))

    conn.close()
    return render_template("settings.html", gang=gang)


# =====================================
# DASHBOARD
# =====================================

@app.route('/')
@login_required
def home():
    gid = current_gang_id()
    conn = get_db()
    total_workers = conn.execute(
        "SELECT COUNT(*) FROM workers WHERE gang_id = ? AND is_active = 1", (gid,)
    ).fetchone()[0]
    pending_tonnage = get_pending_tonnage_trips(conn, gid, limit=6)
    gang = get_gang(conn, gid)
    conn.close()
    return render_template(
        "index.html",
        total_workers=total_workers,
        pending_tonnage=pending_tonnage,
        gang=gang
    )


# =====================================
# ADVANCE FEATURE
# =====================================

@app.route('/advance')
@login_required
def advance():
    gid = current_gang_id()
    conn = get_db()
    rows = conn.execute("""
        SELECT w.id, w.english_name, w.kannada_name, w.mobile,
               COALESCE(SUM(av.amount_added), 0) AS total_added,
               COALESCE(SUM(av.amount_returned), 0) AS total_returned
        FROM workers w
        LEFT JOIN advances av ON w.id = av.worker_id
        WHERE w.gang_id = ? AND w.is_active = 1
        GROUP BY w.id
        ORDER BY w.id DESC
    """, (gid,)).fetchall()
    conn.close()

    workers_advance, total_gang_remaining = [], 0.0
    for r in rows:
        added, returned = float(r["total_added"]), float(r["total_returned"])
        remaining = round(added - returned, 2)
        total_gang_remaining += remaining
        workers_advance.append({
            "id": r["id"], "english_name": r["english_name"],
            "kannada_name": r["kannada_name"], "mobile": r["mobile"],
            "total_added": added, "total_returned": returned, "remaining": remaining
        })
    return render_template("advance.html", workers=workers_advance, total_gang_remaining=round(total_gang_remaining, 2))


@app.route('/advance/<int:worker_id>')
@login_required
def worker_advance(worker_id):
    gid = current_gang_id()
    conn = get_db()
    worker = conn.execute(
        "SELECT * FROM workers WHERE id = ? AND gang_id = ? AND is_active = 1", (worker_id, gid)
    ).fetchone()
    if worker is None:
        conn.close()
        flash("Worker not found.", "error")
        return redirect(url_for("advance"))

    tx_rows = conn.execute("""
        SELECT id, tx_date, amount_added, amount_returned, created_at
        FROM advances WHERE worker_id = ? ORDER BY tx_date DESC, id DESC
    """, (worker_id,)).fetchall()
    conn.close()

    transactions, total_added, total_returned = [], 0.0, 0.0
    for tx in tx_rows:
        added, returned = float(tx["amount_added"]), float(tx["amount_returned"])
        total_added += added
        total_returned += returned
        transactions.append({
            "id": tx["id"], "tx_date": tx["tx_date"],
            "display_date": format_display_date(tx["tx_date"]),
            "amount_added": added, "amount_returned": returned
        })
    return render_template(
        "worker_advance.html", worker=worker, today_date=date.today().isoformat(),
        transactions=transactions, total_added=round(total_added, 2),
        total_returned=round(total_returned, 2), remaining_advance=round(total_added - total_returned, 2)
    )


@app.route('/add-advance/<int:worker_id>', methods=['POST'])
@login_required
def add_advance(worker_id):
    gid = current_gang_id()
    tx_date = normalize_date(request.form.get("tx_date"))
    try:
        amount_added = float(request.form.get("amount_added", "").strip() or 0)
        amount_returned = float(request.form.get("amount_returned", "").strip() or 0)
    except ValueError:
        flash("Please enter valid numbers for advance amounts.", "error")
        return redirect(url_for("worker_advance", worker_id=worker_id))

    if amount_added < 0 or amount_returned < 0 or (amount_added == 0 and amount_returned == 0):
        flash("Enter a valid positive amount.", "error")
        return redirect(url_for("worker_advance", worker_id=worker_id))

    conn = get_db()
    if not conn.execute("SELECT id FROM workers WHERE id = ? AND gang_id = ? AND is_active = 1", (worker_id, gid)).fetchone():
        conn.close()
        flash("Worker not found.", "error")
        return redirect(url_for("advance"))

    conn.execute(
        "INSERT INTO advances (worker_id, tx_date, amount_added, amount_returned) VALUES (?, ?, ?, ?)",
        (worker_id, tx_date, amount_added, amount_returned)
    )
    conn.commit()
    conn.close()
    flash("Advance transaction saved.", "success")
    return redirect(url_for("worker_advance", worker_id=worker_id))


@app.route('/delete-advance/<int:tx_id>', methods=['POST'])
@login_required
def delete_advance(tx_id):
    gid = current_gang_id()
    conn = get_db()
    tx = conn.execute("""
        SELECT a.worker_id FROM advances a
        JOIN workers w ON w.id = a.worker_id
        WHERE a.id = ? AND w.gang_id = ?
    """, (tx_id, gid)).fetchone()
    if tx is None:
        conn.close()
        flash("Transaction not found.", "error")
        return redirect(url_for("advance"))
    worker_id = tx["worker_id"]
    conn.execute("DELETE FROM advances WHERE id = ?", (tx_id,))
    conn.commit()
    conn.close()
    flash("Transaction deleted.", "success")
    return redirect(url_for("worker_advance", worker_id=worker_id))


# =====================================
# MIDDLE TAKEN FEATURE (DEDUCTED IN TRIP PAYMENT + UNPAID CARRY-FORWARD)
# =====================================

@app.route('/middle-taken')
@login_required
def middle_taken():
    gid = current_gang_id()
    conn = get_db()
    rows = conn.execute("""
        SELECT w.id, w.english_name, w.kannada_name, w.mobile,
               COALESCE(SUM(mt.amount_added), 0) AS total_added,
               COALESCE(SUM(mt.amount_returned), 0) AS total_returned,
               COALESCE(SUM(
                   CASE WHEN COALESCE(mt.is_paid, 0) = 1
                        THEN (COALESCE(mt.amount_added, 0) - COALESCE(mt.amount_returned, 0))
                        ELSE 0
                   END
               ), 0) AS total_deducted
        FROM workers w
        LEFT JOIN middle_taken mt ON w.id = mt.worker_id
        WHERE w.gang_id = ? AND w.is_active = 1
        GROUP BY w.id
        ORDER BY w.id DESC
    """, (gid,)).fetchall()
    conn.close()

    workers_middle, total_gang_remaining, total_gang_deducted = [], 0.0, 0.0
    for r in rows:
        added = round(float(r["total_added"]), 2)
        returned = round(float(r["total_returned"]), 2)
        deducted = max(0.0, round(float(r["total_deducted"]), 2))
        remaining = round(added - returned - deducted, 2)
        total_gang_remaining += remaining
        total_gang_deducted += deducted
        workers_middle.append({
            "id": r["id"],
            "english_name": r["english_name"],
            "kannada_name": r["kannada_name"],
            "mobile": r["mobile"],
            "total_added": added,
            "total_returned": returned,
            "deducted": deducted,
            "remaining": remaining
        })
    return render_template(
        "middle_taken.html",
        workers=workers_middle,
        total_gang_remaining=round(total_gang_remaining, 2),
        total_gang_deducted=round(total_gang_deducted, 2)
    )


@app.route('/middle-taken/<int:worker_id>')
@login_required
def worker_middle_taken(worker_id):
    gid = current_gang_id()
    conn = get_db()
    worker = conn.execute(
        "SELECT * FROM workers WHERE id = ? AND gang_id = ? AND is_active = 1", (worker_id, gid)
    ).fetchone()
    if worker is None:
        conn.close()
        flash("Worker not found.", "error")
        return redirect(url_for("middle_taken"))

    tx_rows = conn.execute("""
        SELECT id, tx_date, amount_added, amount_returned,
               COALESCE(note, '') AS note,
               COALESCE(is_paid, 0) AS is_paid,
               COALESCE(paid_date, '') AS paid_date,
               COALESCE(carry_after_date, '') AS carry_after_date,
               created_at
        FROM middle_taken
        WHERE worker_id = ?
        ORDER BY COALESCE(is_paid, 0) ASC, tx_date DESC, id DESC
    """, (worker_id,)).fetchall()
    conn.close()

    transactions, total_added, total_returned, total_deducted = [], 0.0, 0.0, 0.0
    for tx in tx_rows:
        added = round(float(tx["amount_added"]), 2)
        returned = round(float(tx["amount_returned"]), 2)
        is_paid = int(tx["is_paid"]) == 1
        paid_date_raw = (tx["paid_date"] or "").strip()
        display_paid = format_display_date(paid_date_raw) if paid_date_raw else ""

        total_added += added
        total_returned += returned
        if is_paid:
            total_deducted += (added - returned)

        transactions.append({
            "id": int(tx["id"]),
            "tx_date": tx["tx_date"],
            "display_date": format_display_date(tx["tx_date"]),
            "amount_added": added,
            "amount_returned": returned,
            "amount": added,
            "returned_amount": returned,
            "note": tx["note"],
            "is_paid": is_paid,
            "paid_date": display_paid,
            "display_paid_date": display_paid,
            "carry_after_date": (tx["carry_after_date"] or "").strip()
        })

    total_deducted = max(0.0, round(total_deducted, 2))
    remaining = round(total_added - total_returned - total_deducted, 2)
    today_iso = date.today().isoformat()

    return render_template(
        "worker_middle_taken.html",
        worker=worker,
        today=today_iso,
        today_date=today_iso,
        transactions=transactions,
        total_added=round(total_added, 2),
        total_returned=round(total_returned, 2),
        total_deducted=total_deducted,
        remaining=remaining,
        remaining_middle=remaining
    )


@app.route('/add-middle-taken/<int:worker_id>', methods=['POST'])
@app.route('/middle-taken/<int:worker_id>/add', methods=['POST'])
@login_required
def add_middle_taken(worker_id):
    gid = current_gang_id()
    tx_date = normalize_date(request.form.get("tx_date"))
    note = (request.form.get("note") or "").strip()[:120]

    try:
        if "amount_added" in request.form or "amount_returned" in request.form:
            amount_added = float(request.form.get("amount_added", "").strip() or 0)
            amount_returned = float(request.form.get("amount_returned", "").strip() or 0)
        else:
            val = float(request.form.get("amount", "").strip() or 0)
            action = (request.form.get("action") or "add").strip().lower()
            if action == "return":
                amount_added, amount_returned = 0.0, val
            else:
                amount_added, amount_returned = val, 0.0
    except ValueError:
        flash("Please enter valid numbers for amounts.", "error")
        return redirect(url_for("worker_middle_taken", worker_id=worker_id))

    if amount_added < 0 or amount_returned < 0 or (amount_added == 0 and amount_returned == 0):
        flash("Enter a valid positive amount.", "error")
        return redirect(url_for("worker_middle_taken", worker_id=worker_id))

    conn = get_db()
    if not conn.execute("SELECT id FROM workers WHERE id = ? AND gang_id = ? AND is_active = 1", (worker_id, gid)).fetchone():
        conn.close()
        flash("Worker not found.", "error")
        return redirect(url_for("middle_taken"))

    conn.execute("""
        INSERT INTO middle_taken (worker_id, tx_date, amount_added, amount_returned, note, is_paid)
        VALUES (?, ?, ?, ?, ?, 0)
    """, (worker_id, tx_date, amount_added, amount_returned, note))
    conn.commit()
    conn.close()
    flash("Middle taken transaction saved.", "success")
    return redirect(url_for("worker_middle_taken", worker_id=worker_id))


@app.route('/middle-taken/unpaid/<int:tx_id>', methods=['POST'])
@login_required
def toggle_middle_taken_unpaid(tx_id):
    gid = current_gang_id()
    conn = get_db()
    row = conn.execute("""
        SELECT mt.id, mt.worker_id, mt.tx_date, mt.amount_added,
               COALESCE(mt.paid_to_date, '') AS paid_to_date
        FROM middle_taken mt
        JOIN workers w ON w.id = mt.worker_id
        WHERE mt.id = ? AND w.gang_id = ?
    """, (tx_id, gid)).fetchone()

    if row is None:
        conn.close()
        flash("Transaction not found.", "error")
        return redirect(url_for("middle_taken"))

    wid = int(row["worker_id"])
    if float(row["amount_added"] or 0) <= 0:
        conn.close()
        flash("Only taken entries can be marked Unpaid.", "error")
        return redirect(url_for("worker_middle_taken", worker_id=wid))

    tx_date_str = (row["tx_date"] or date.today().isoformat()).strip()
    paid_to_str = (row["paid_to_date"] or "").strip()

    saved_range = conn.execute(
        "SELECT last_from_date, last_to_date FROM gangs WHERE id = ?", (gid,)
    ).fetchone()
    last_from = (saved_range["last_from_date"] or "").strip() if saved_range else ""
    last_to = (saved_range["last_to_date"] or "").strip() if saved_range else ""

    if paid_to_str:
        skip_until = paid_to_str
    elif last_from and last_to and last_from <= tx_date_str <= last_to:
        skip_until = last_to
    else:
        try:
            tx_d = date.fromisoformat(tx_date_str)
        except ValueError:
            tx_d = date.today()
        skip_until = (tx_d + timedelta(days=6 - tx_d.weekday())).isoformat()

    conn.execute("""
        UPDATE middle_taken
        SET is_paid = 0,
            paid_date = '',
            paid_from_date = '',
            paid_to_date = '',
            carry_after_date = ?
        WHERE id = ?
    """, (skip_until, tx_id))
    conn.commit()
    conn.close()
    flash("Marked Unpaid — amount will deduct in next week's Trip Payment.", "success")
    return redirect(url_for("worker_middle_taken", worker_id=wid))


@app.route('/delete-middle-taken/<int:tx_id>', methods=['POST'])
@app.route('/middle-taken/delete/<int:tx_id>', methods=['POST'])
@login_required
def delete_middle_taken(tx_id):
    gid = current_gang_id()
    conn = get_db()
    tx = conn.execute("""
        SELECT mt.worker_id, COALESCE(mt.is_paid, 0) AS is_paid
        FROM middle_taken mt
        JOIN workers w ON w.id = mt.worker_id
        WHERE mt.id = ? AND w.gang_id = ?
    """, (tx_id, gid)).fetchone()
    if tx is None:
        conn.close()
        flash("Transaction not found.", "error")
        return redirect(url_for("middle_taken"))
    worker_id = tx["worker_id"]
    if int(tx["is_paid"]) == 1:
        conn.close()
        flash("Cannot delete an already deducted transaction. Use Unpaid instead.", "error")
        return redirect(url_for("worker_middle_taken", worker_id=worker_id))
    conn.execute("DELETE FROM middle_taken WHERE id = ?", (tx_id,))
    conn.commit()
    conn.close()
    flash("Transaction deleted.", "success")
    return redirect(url_for("worker_middle_taken", worker_id=worker_id))


# =====================================
# WORKER NEEDS FEATURE
# =====================================

@app.route('/worker-needs')
@login_required
def worker_needs():
    gid = current_gang_id()
    conn = get_db()
    rows = conn.execute("""
        SELECT w.id, w.english_name, w.kannada_name, w.mobile,
               COALESCE(SUM(CASE WHEN wn.is_paid = 0 THEN wn.amount ELSE 0 END), 0) AS remaining_amount,
               COALESCE(SUM(wn.amount), 0) AS total_taken
        FROM workers w
        LEFT JOIN worker_needs wn ON w.id = wn.worker_id
        WHERE w.gang_id = ? AND w.is_active = 1
        GROUP BY w.id
        ORDER BY w.id DESC
    """, (gid,)).fetchall()
    conn.close()

    workers_list, total_gang_remaining = [], 0.0
    for r in rows:
        remaining = round(float(r["remaining_amount"]), 2)
        total_gang_remaining += remaining
        workers_list.append({
            "id": r["id"], "english_name": r["english_name"],
            "kannada_name": r["kannada_name"], "mobile": r["mobile"],
            "remaining": remaining, "total_taken": round(float(r["total_taken"]), 2)
        })
    return render_template("worker_needs.html", workers=workers_list, total_gang_remaining=round(total_gang_remaining, 2))


@app.route('/worker-needs/<int:worker_id>')
@login_required
def worker_needs_detail(worker_id):
    gid = current_gang_id()
    conn = get_db()
    worker = conn.execute(
        "SELECT * FROM workers WHERE id = ? AND gang_id = ? AND is_active = 1", (worker_id, gid)
    ).fetchone()
    if worker is None:
        conn.close()
        flash("Worker not found.", "error")
        return redirect(url_for("worker_needs"))

    tx_rows = conn.execute("""
        SELECT id, tx_date, amount, is_paid, paid_date
        FROM worker_needs WHERE worker_id = ? ORDER BY tx_date DESC, id DESC
    """, (worker_id,)).fetchall()
    conn.close()

    transactions, remaining_amount, total_paid = [], 0.0, 0.0
    for tx in tx_rows:
        amt = float(tx["amount"])
        is_paid = int(tx["is_paid"]) == 1
        if is_paid:
            total_paid += amt
        else:
            remaining_amount += amt
        transactions.append({
            "id": tx["id"], "tx_date": tx["tx_date"],
            "display_date": format_display_date(tx["tx_date"]),
            "amount": amt, "is_paid": is_paid,
            "paid_date": format_display_date(tx["paid_date"]) if tx["paid_date"] else ""
        })
    return render_template(
        "worker_needs_detail.html", worker=worker, today_date=date.today().isoformat(),
        transactions=transactions, remaining_amount=round(remaining_amount, 2), total_paid=round(total_paid, 2)
    )


@app.route('/add-worker-need/<int:worker_id>', methods=['POST'])
@login_required
def add_worker_need(worker_id):
    gid = current_gang_id()
    tx_date = normalize_date(request.form.get("tx_date"))
    try:
        amount = float(request.form.get("amount", "").strip())
    except ValueError:
        flash("Please enter a valid amount.", "error")
        return redirect(url_for("worker_needs_detail", worker_id=worker_id))
    if amount <= 0:
        flash("Amount must be greater than 0.", "error")
        return redirect(url_for("worker_needs_detail", worker_id=worker_id))

    conn = get_db()
    if not conn.execute("SELECT id FROM workers WHERE id = ? AND gang_id = ? AND is_active = 1", (worker_id, gid)).fetchone():
        conn.close()
        flash("Worker not found.", "error")
        return redirect(url_for("worker_needs"))

    conn.execute(
        "INSERT INTO worker_needs (worker_id, tx_date, amount, is_paid) VALUES (?, ?, ?, 0)",
        (worker_id, tx_date, amount)
    )
    conn.commit()
    conn.close()
    flash("Worker need amount added.", "success")
    return redirect(url_for("worker_needs_detail", worker_id=worker_id))


@app.route('/delete-worker-need/<int:tx_id>', methods=['POST'])
@login_required
def delete_worker_need(tx_id):
    gid = current_gang_id()
    conn = get_db()
    tx = conn.execute("""
        SELECT wn.worker_id, wn.is_paid FROM worker_needs wn
        JOIN workers w ON w.id = wn.worker_id
        WHERE wn.id = ? AND w.gang_id = ?
    """, (tx_id, gid)).fetchone()
    if tx is None:
        conn.close()
        flash("Transaction not found.", "error")
        return redirect(url_for("worker_needs"))
    worker_id = tx["worker_id"]
    if int(tx["is_paid"]) == 1:
        conn.close()
        flash("Cannot delete an already paid transaction.", "error")
        return redirect(url_for("worker_needs_detail", worker_id=worker_id))
    conn.execute("DELETE FROM worker_needs WHERE id = ?", (tx_id,))
    conn.commit()
    conn.close()
    flash("Transaction deleted.", "success")
    return redirect(url_for("worker_needs_detail", worker_id=worker_id))


# =====================================
# REMAINING AMOUNT OF EVERY TRIP
# =====================================

@app.route('/remaining-amount')
@login_required
def remaining_amount():
    gid = current_gang_id()
    raw_date = request.args.get('date', '').strip()
    show_all = request.args.get('all', '') == '1'
    selected_date = ''
    if not show_all and raw_date:
        try:
            date.fromisoformat(raw_date)
            selected_date = raw_date
        except ValueError:
            selected_date = ''

    conn = get_db()
    try:
        query = """
            SELECT t.id, t.work_date, t.trip_no, t.total_tons, t.total_amount,
                   COALESCE(SUM(CASE WHEN w.is_active = 1 AND w.gang_id = t.gang_id THEN a.sessions ELSE 0 END), 0) AS total_sessions
            FROM tonnage t
            LEFT JOIN attendance a ON a.work_date = t.work_date AND a.trip_no = t.trip_no
            LEFT JOIN workers w ON w.id = a.worker_id
            WHERE t.gang_id = ? AND t.total_tons > 0 AND COALESCE(t.remaining_deleted, 0) = 0
        """
        params = [gid]
        if selected_date:
            query += " AND t.work_date = ?"
            params.append(selected_date)
        query += " GROUP BY t.id, t.work_date, t.trip_no ORDER BY t.work_date DESC, t.trip_no DESC"

        rows = conn.execute(query, params).fetchall()
        conn.execute("""
            CREATE TABLE IF NOT EXISTS remaining_paid_trips (
                tonnage_id INTEGER PRIMARY KEY,
                gang_id INTEGER NOT NULL,
                paid_at TEXT DEFAULT CURRENT_TIMESTAMP
            )
        """)
        paid_ids = {
            r["tonnage_id"]
            for r in conn.execute(
                "SELECT tonnage_id FROM remaining_paid_trips WHERE gang_id = ?",
                (gid,)
            ).fetchall()
        }
        conn.commit()
    finally:
        conn.close()

    trips, grand_total_amount, grand_total_payout = [], 0, 0
    for r in rows:
        total_amount_int = whole_rupees(r["total_amount"])
        total_sessions = safe_int(r["total_sessions"])
        per_session = whole_rupees(total_amount_int / total_sessions) if total_sessions > 0 else 0
        workers_payout = total_amount_int if total_sessions > 0 else 0
        remaining = total_amount_int - workers_payout
        grand_total_amount += total_amount_int
        grand_total_payout += workers_payout
        trips.append({
            "id": r["id"], "work_date": r["work_date"],
            "display_date": format_display_date(r["work_date"]),
            "trip_no": safe_int(r["trip_no"], 1), "total_tons": safe_float(r["total_tons"]),
            "total_amount": total_amount_int, "total_sessions": total_sessions,
            "per_session": per_session, "workers_payout": workers_payout,
            "remaining": remaining, "is_paid": r["id"] in paid_ids
        })

    grand_total_remaining = sum(t["remaining"] for t in trips if not t["is_paid"])

    return render_template(
        "remaining_amount.html", trips=trips, selected_date=selected_date,
        today_date=date.today().isoformat(), grand_total_amount=grand_total_amount,
        grand_total_payout=grand_total_payout, grand_total_remaining=grand_total_remaining
    )


@app.route('/remaining-amount/paid/<int:tonnage_id>', methods=['POST'])
@login_required
def mark_remaining_paid(tonnage_id):
    gid = current_gang_id()
    selected_date = request.form.get("selected_date", "").strip()

    conn = get_db()
    conn.execute("""
        CREATE TABLE IF NOT EXISTS remaining_paid_trips (
            tonnage_id INTEGER PRIMARY KEY,
            gang_id INTEGER NOT NULL,
            paid_at TEXT DEFAULT CURRENT_TIMESTAMP
        )
    """)
    existing = conn.execute(
        "SELECT 1 FROM remaining_paid_trips WHERE tonnage_id = ? AND gang_id = ?",
        (tonnage_id, gid)
    ).fetchone()

    if existing:
        conn.execute(
            "DELETE FROM remaining_paid_trips WHERE tonnage_id = ? AND gang_id = ?",
            (tonnage_id, gid)
        )
        flash("Trip marked as Unpaid.", "success")
    else:
        conn.execute(
            "INSERT OR IGNORE INTO remaining_paid_trips (tonnage_id, gang_id) VALUES (?, ?)",
            (tonnage_id, gid)
        )
        flash("Trip marked as Paid!", "success")

    conn.commit()
    conn.close()

    if selected_date:
        return redirect(url_for("remaining_amount", date=selected_date))
    return redirect(url_for("remaining_amount", all=1))


@app.route('/delete-remaining-amount/<int:tonnage_id>', methods=['POST'])
@login_required
def delete_remaining_amount(tonnage_id):
    gid = current_gang_id()
    selected_date = request.form.get('selected_date', '').strip()
    conn = get_db()
    if not conn.execute("SELECT id FROM tonnage WHERE id = ? AND gang_id = ?", (tonnage_id, gid)).fetchone():
        conn.close()
        flash("Trip record not found.", "error")
        return redirect(url_for("remaining_amount"))
    conn.execute("UPDATE tonnage SET remaining_deleted = 1 WHERE id = ? AND gang_id = ?", (tonnage_id, gid))
    conn.commit()
    conn.close()
    flash("Remaining amount entry deleted.", "success")
    return redirect(url_for("remaining_amount", date=selected_date) if selected_date else url_for("remaining_amount", all=1))


# =====================================
# TRIP PAYMENT (DEDUCTS WORKER NEEDS, PREVIOUS HECCHAD & MIDDLE TAKEN)
# =====================================

@app.route('/trip-payment')
@login_required
def trip_payment():
    gid = current_gang_id()
    today_str = date.today().isoformat()
    payment_date_str = normalize_date(request.args.get('payment_date') or today_str)
    raw_from = request.args.get('from_date', '').strip()
    raw_to = request.args.get('to_date', '').strip()

    conn = get_db()
    if not raw_from or not raw_to:
        saved = conn.execute("SELECT last_from_date, last_to_date FROM gangs WHERE id = ?", (gid,)).fetchone()
        if saved and saved["last_from_date"] and saved["last_to_date"]:
            raw_from, raw_to = saved["last_from_date"], saved["last_to_date"]

    from_date_str, to_date_str, range_selected = '', '', False
    d_from, d_to = None, None
    if raw_from and raw_to:
        try:
            d_from, d_to = date.fromisoformat(raw_from), date.fromisoformat(raw_to)
            if d_from.year < 2000 or d_to.year < 2000 or d_from.year > 2100 or d_to.year > 2100:
                raise ValueError("Out of range year")
            if d_from > d_to:
                d_from, d_to = d_to, d_from
            if (d_to - d_from).days > 30:
                d_to = d_from + timedelta(days=30)
                flash("Date range capped at 31 days.", "error")
            from_date_str, to_date_str, range_selected = d_from.isoformat(), d_to.isoformat(), True
            conn.execute(
                "UPDATE gangs SET last_from_date = ?, last_to_date = ? WHERE id = ?",
                (from_date_str, to_date_str, gid)
            )
            conn.commit()
        except ValueError:
            flash("Please select valid From and To dates.", "error")

    if not range_selected:
        conn.close()
        return render_template(
            "trip_payment.html", payment_date=payment_date_str, from_date='', to_date='',
            range_selected=False, display_from='', display_to='', total_days=0,
            date_headers=[], workers_rows=[], grand_gross_payment=0,
            grand_worker_needs=0, grand_middle_taken=0,
            grand_prev_hecchad_applied=0, grand_net_payment=0,
            grand_remaining=0, any_unpaid=False
        )

    date_list, curr = [], d_from
    while curr <= d_to:
        date_list.append(curr.isoformat())
        curr += timedelta(days=1)

    active_workers = conn.execute(
        "SELECT id, english_name, kannada_name, mobile FROM workers WHERE gang_id = ? AND is_active = 1 ORDER BY id DESC",
        (gid,)
    ).fetchall()
    active_worker_ids = [int(w["id"]) for w in active_workers]

    paid_date_rows = conn.execute("""
        SELECT p.worker_id, p.work_date
        FROM paid_work_dates p
        JOIN workers w ON w.id = p.worker_id
        WHERE w.gang_id = ? AND p.work_date >= ? AND p.work_date <= ?
    """, (gid, from_date_str, to_date_str)).fetchall()
    paid_dates_set = {(int(r["worker_id"]), r["work_date"]): True for r in paid_date_rows}

    unpaid_needs_rows = conn.execute("""
        SELECT wn.worker_id, COALESCE(SUM(wn.amount), 0) AS total_needs
        FROM worker_needs wn
        JOIN workers w ON w.id = wn.worker_id
        WHERE w.gang_id = ? AND wn.tx_date >= ? AND wn.tx_date <= ? AND wn.is_paid = 0
        GROUP BY wn.worker_id
    """, (gid, from_date_str, to_date_str)).fetchall()
    unpaid_needs_map = {int(r["worker_id"]): whole_rupees(r["total_needs"]) for r in unpaid_needs_rows}

    middle_rows = conn.execute("""
        SELECT mt.worker_id,
               COALESCE(SUM(COALESCE(mt.amount_added, 0) - COALESCE(mt.amount_returned, 0)), 0) AS middle_bal
        FROM middle_taken mt
        JOIN workers w ON w.id = mt.worker_id
        WHERE w.gang_id = ?
          AND COALESCE(mt.is_paid, 0) = 0
          AND (
              (COALESCE(mt.carry_after_date, '') = '' AND mt.tx_date >= ? AND mt.tx_date <= ?)
              OR
              (COALESCE(mt.carry_after_date, '') != '' AND mt.carry_after_date < ?)
          )
        GROUP BY mt.worker_id
    """, (gid, from_date_str, to_date_str, to_date_str)).fetchall()
    middle_taken_map = {int(r["worker_id"]): max(0, whole_rupees(r["middle_bal"])) for r in middle_rows}

    prev_hecchad_rows = conn.execute("""
        SELECT h.worker_id, COALESCE(SUM(h.amount), 0) AS prev_hecchad
        FROM hecchad_amounts h
        JOIN workers w ON w.id = h.worker_id
        WHERE w.gang_id = ?
          AND h.is_deducted = 0
          AND NOT (h.from_date = ? AND h.to_date = ?)
          AND h.to_date < ?
        GROUP BY h.worker_id
    """, (gid, from_date_str, to_date_str, to_date_str)).fetchall()
    prev_hecchad_map = {
        int(r["worker_id"]): whole_rupees(r["prev_hecchad"])
        for r in prev_hecchad_rows
    }

    owner_rows = conn.execute("""
        SELECT work_date, trip_no, trolley_no, owner_name
        FROM tonnage_trolleys
        WHERE gang_id = ? AND work_date >= ? AND work_date <= ? AND TRIM(owner_name) != ''
        ORDER BY work_date ASC, trip_no ASC, trolley_no ASC
    """, (gid, from_date_str, to_date_str)).fetchall()

    owner_map = {}
    for r in owner_rows:
        key = (r["work_date"], safe_int(r["trip_no"], 1))
        name = (r["owner_name"] or "").strip()
        owner_map.setdefault(key, [])
        if name not in owner_map[key]:
            owner_map[key].append(name)

    # Fetch entire date range in 3 bulk queries instead of per-day queries
    trip_counts, ton_map, att_map, allocated_wages, has_att_date = compute_range_trip_wages(
        conn, gid, date_list, active_worker_ids
    )
    conn.close()

    date_headers = []
    worker_trip_cells = {wid: {} for wid in active_worker_ids}
    for iso_d in date_list:
        tc = trip_counts.get(iso_d, 1)
        for tno in range(1, tc + 1):
            t_info = ton_map.get((iso_d, tno), {"has_tonnage": False, "total_tons": 0.0, "total_amount": 0})
            col_key = (iso_d, tno)
            trip_total_sessions, trip_total_payout = 0, 0
            alloc_map = allocated_wages.get(col_key, {})
            for wid in active_worker_ids:
                sess = att_map.get((wid, iso_d, tno), 0)
                wage = whole_rupees(alloc_map.get(wid, 0)) if t_info["has_tonnage"] else 0
                trip_total_sessions += sess
                trip_total_payout += wage
                worker_trip_cells[wid][col_key] = {
                    "sessions": sess,
                    "wage": wage,
                    "has_data": bool((wid, iso_d) in has_att_date or t_info["has_tonnage"]),
                    "is_date_paid": (wid, iso_d) in paid_dates_set
                }
            label = f"{format_display_date(iso_d)} (T{tno})" if tc > 1 else format_display_date(iso_d)
            date_headers.append({
                "col_key": col_key, "iso_date": iso_d, "trip_no": tno, "display_date": label,
                "owner_name": " / ".join(owner_map.get(col_key, [])),
                "total_tons": t_info["total_tons"], "total_amount": t_info["total_amount"],
                "total_sessions": trip_total_sessions, "total_payout": trip_total_payout,
                "remaining": (whole_rupees(t_info["total_amount"]) - trip_total_payout) if safe_float(t_info["total_amount"]) > 0 else 0
            })

    workers_rows = []
    grand_gross_payment, grand_worker_needs, grand_middle_taken = 0, 0, 0
    grand_prev_hecchad_applied, grand_net_payment = 0, 0
    any_unpaid = False
    for w in active_workers:
        wid = int(w["id"])
        cells, unpaid_gross_payment, unpaid_wage_cols = [], 0, 0
        for h in date_headers:
            c = worker_trip_cells[wid].get(h["col_key"], {
                "sessions": 0, "wage": 0, "has_data": False,
                "is_date_paid": (wid, h["iso_date"]) in paid_dates_set
            })
            if not c["is_date_paid"] and c["wage"] > 0:
                unpaid_gross_payment += c["wage"]
                unpaid_wage_cols += 1
            cells.append(c)

        needs_amt = unpaid_needs_map.get(wid, 0)
        middle_amt = middle_taken_map.get(wid, 0)
        prev_hecchad_amt = prev_hecchad_map.get(wid, 0)

        has_settlement = (unpaid_wage_cols > 0 or needs_amt > 0 or middle_amt > 0)
        hecchad_applied = has_settlement and prev_hecchad_amt > 0

        if has_settlement:
            net_payment = whole_rupees(unpaid_gross_payment - needs_amt - prev_hecchad_amt - middle_amt)
            grand_prev_hecchad_applied += prev_hecchad_amt
            any_unpaid = True
        else:
            net_payment = 0

        grand_gross_payment += unpaid_gross_payment
        grand_worker_needs += needs_amt
        grand_middle_taken += middle_amt
        grand_net_payment += net_payment
        workers_rows.append({
            "id": wid,
            "english_name": w["english_name"],
            "kannada_name": w["kannada_name"],
            "cells": cells,
            "gross_payment": unpaid_gross_payment,
            "worker_needs": needs_amt,
            "middle_taken": middle_amt,
            "prev_hecchad": prev_hecchad_amt,
            "hecchad_applied": hecchad_applied,
            "net_payment": net_payment
        })

    return render_template(
        "trip_payment.html",
        payment_date=payment_date_str,
        from_date=from_date_str,
        to_date=to_date_str,
        range_selected=True,
        display_from=format_display_date(from_date_str),
        display_to=format_display_date(to_date_str),
        total_days=len(date_list),
        date_headers=date_headers,
        workers_rows=workers_rows,
        grand_gross_payment=whole_rupees(grand_gross_payment),
        grand_worker_needs=whole_rupees(grand_worker_needs),
        grand_middle_taken=whole_rupees(grand_middle_taken),
        grand_prev_hecchad_applied=whole_rupees(grand_prev_hecchad_applied),
        grand_net_payment=whole_rupees(grand_net_payment),
        grand_remaining=sum(whole_rupees(d["remaining"]) for d in date_headers),
        any_unpaid=any_unpaid
    )


@app.route('/confirm-trip-payment', methods=['POST'])
@login_required
def confirm_trip_payment():
    gid = current_gang_id()
    paid_date_str = normalize_date(request.form.get("payment_date"))
    from_date_str = normalize_date(request.form.get("from_date"))
    to_date_str = normalize_date(request.form.get("to_date"))
    worker_id_raw = request.form.get("worker_id", "").strip()

    d_from, d_to = date.fromisoformat(from_date_str), date.fromisoformat(to_date_str)
    if d_from > d_to:
        d_from, d_to = d_to, d_from
        from_date_str, to_date_str = d_from.isoformat(), d_to.isoformat()
    if (d_to - d_from).days > 30:
        d_to = d_from + timedelta(days=30)
        to_date_str = d_to.isoformat()

    date_list, curr = [], d_from
    while curr <= d_to:
        date_list.append(curr.isoformat())
        curr += timedelta(days=1)

    conn = get_db()
    all_active_ids = [
        int(r["id"])
        for r in conn.execute("SELECT id FROM workers WHERE gang_id = ? AND is_active = 1", (gid,)).fetchall()
    ]

    if worker_id_raw == "all":
        target_ids = all_active_ids
    else:
        try:
            wid_int = int(worker_id_raw)
            if not conn.execute("SELECT id FROM workers WHERE id = ? AND gang_id = ?", (wid_int, gid)).fetchone():
                conn.close()
                flash("Invalid worker.", "error")
                return redirect(url_for("trip_payment", payment_date=paid_date_str, from_date=from_date_str, to_date=to_date_str))
            target_ids = [wid_int]
        except ValueError:
            conn.close()
            flash("Invalid worker.", "error")
            return redirect(url_for("trip_payment", payment_date=paid_date_str, from_date=from_date_str, to_date=to_date_str))

    existing_paid_rows = conn.execute("""
        SELECT p.worker_id, p.work_date FROM paid_work_dates p
        JOIN workers w ON w.id = p.worker_id
        WHERE w.gang_id = ? AND p.work_date >= ? AND p.work_date <= ?
    """, (gid, from_date_str, to_date_str)).fetchall()
    existing_paid_set = {(int(r["worker_id"]), r["work_date"]) for r in existing_paid_rows}

    needs_rows = conn.execute("""
        SELECT wn.worker_id, COALESCE(SUM(wn.amount), 0) AS total_needs
        FROM worker_needs wn
        JOIN workers w ON w.id = wn.worker_id
        WHERE w.gang_id = ? AND wn.tx_date >= ? AND wn.tx_date <= ? AND wn.is_paid = 0
        GROUP BY wn.worker_id
    """, (gid, from_date_str, to_date_str)).fetchall()
    needs_map = {int(r["worker_id"]): whole_rupees(r["total_needs"]) for r in needs_rows}

    middle_rows = conn.execute("""
        SELECT mt.worker_id,
               COALESCE(SUM(COALESCE(mt.amount_added, 0) - COALESCE(mt.amount_returned, 0)), 0) AS total_middle,
               COUNT(*) AS mt_count
        FROM middle_taken mt
        JOIN workers w ON w.id = mt.worker_id
        WHERE w.gang_id = ?
          AND COALESCE(mt.is_paid, 0) = 0
          AND (
              (COALESCE(mt.carry_after_date, '') = '' AND mt.tx_date >= ? AND mt.tx_date <= ?)
              OR
              (COALESCE(mt.carry_after_date, '') != '' AND mt.carry_after_date < ?)
          )
        GROUP BY mt.worker_id
    """, (gid, from_date_str, to_date_str, to_date_str)).fetchall()
    middle_map = {
        int(r["worker_id"]): (max(0, whole_rupees(r["total_middle"])), int(r["mt_count"] or 0) > 0)
        for r in middle_rows
    }

    prev_h_rows = conn.execute("""
        SELECT h.worker_id, COALESCE(SUM(h.amount), 0) AS prev_hecchad
        FROM hecchad_amounts h
        JOIN workers w ON w.id = h.worker_id
        WHERE w.gang_id = ?
          AND h.is_deducted = 0
          AND NOT (h.from_date = ? AND h.to_date = ?)
          AND h.to_date < ?
        GROUP BY h.worker_id
    """, (gid, from_date_str, to_date_str, to_date_str)).fetchall()
    prev_h_map = {int(r["worker_id"]): whole_rupees(r["prev_hecchad"]) for r in prev_h_rows}

    # Fetch wages for the entire range in 3 bulk queries
    trip_counts, ton_map, _, allocated_wages, _ = compute_range_trip_wages(
        conn, gid, date_list, all_active_ids
    )

    worker_date_wages = {wid: {} for wid in target_ids}
    for iso_d in date_list:
        tc = trip_counts.get(iso_d, 1)
        any_ton = any(ton_map.get((iso_d, tno), {}).get("has_tonnage", False) for tno in range(1, tc + 1))
        if not any_ton:
            continue
        for wid in target_ids:
            day_wage = sum(allocated_wages.get((iso_d, tno), {}).get(wid, 0) for tno in range(1, tc + 1))
            worker_date_wages[wid][iso_d] = whole_rupees(day_wage)

    write_stmts = []
    confirmed_count = 0
    for wid in target_ids:
        unpaid_dates_to_mark, newly_paid_gross = [], 0
        for iso_d in date_list:
            if (wid, iso_d) in existing_paid_set:
                continue
            wage_amt = worker_date_wages[wid].get(iso_d, 0)
            if wage_amt > 0:
                unpaid_dates_to_mark.append((iso_d, wage_amt))
                newly_paid_gross += wage_amt

        needs_amt = needs_map.get(wid, 0)
        middle_amt, has_unpaid_middle = middle_map.get(wid, (0, False))

        if not unpaid_dates_to_mark and needs_amt == 0 and not has_unpaid_middle:
            continue

        prev_hecchad_amt = prev_h_map.get(wid, 0)

        for iso_d, wage_amt in unpaid_dates_to_mark:
            write_stmts.append((
                "INSERT OR IGNORE INTO paid_work_dates (worker_id, work_date, wage_paid, paid_date) VALUES (?, ?, ?, ?)",
                (wid, iso_d, wage_amt, paid_date_str)
            ))

        net_amt = whole_rupees(newly_paid_gross - needs_amt - prev_hecchad_amt - middle_amt)
        write_stmts.append(("""
            INSERT INTO trip_payments (
                worker_id, from_date, to_date, gross_payment, worker_needs_deducted,
                middle_taken_deducted, hecchad_deducted, net_payment, paid_date
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(worker_id, from_date, to_date) DO UPDATE SET
                gross_payment = gross_payment + excluded.gross_payment,
                worker_needs_deducted = worker_needs_deducted + excluded.worker_needs_deducted,
                middle_taken_deducted = middle_taken_deducted + excluded.middle_taken_deducted,
                hecchad_deducted = hecchad_deducted + excluded.hecchad_deducted,
                net_payment = net_payment + excluded.net_payment,
                paid_date = excluded.paid_date
        """, (wid, from_date_str, to_date_str, newly_paid_gross, needs_amt, middle_amt, prev_hecchad_amt, net_amt, paid_date_str)))

        if needs_amt > 0:
            write_stmts.append(("""
                UPDATE worker_needs SET is_paid = 1, paid_date = ?
                WHERE worker_id = ? AND tx_date >= ? AND tx_date <= ? AND is_paid = 0
            """, (paid_date_str, wid, from_date_str, to_date_str)))

        if has_unpaid_middle:
            write_stmts.append(("""
                UPDATE middle_taken
                SET is_paid = 1, paid_date = ?, paid_from_date = ?, paid_to_date = ?
                WHERE worker_id = ?
                  AND COALESCE(is_paid, 0) = 0
                  AND (
                      (COALESCE(carry_after_date, '') = '' AND tx_date >= ? AND tx_date <= ?)
                      OR
                      (COALESCE(carry_after_date, '') != '' AND carry_after_date < ?)
                  )
            """, (paid_date_str, from_date_str, to_date_str, wid, from_date_str, to_date_str, to_date_str)))

        if prev_hecchad_amt > 0:
            write_stmts.append(("""
                UPDATE hecchad_amounts
                SET is_deducted = 1, deducted_date = ?, deducted_from_date = ?, deducted_to_date = ?
                WHERE worker_id = ?
                  AND is_deducted = 0
                  AND NOT (from_date = ? AND to_date = ?)
                  AND to_date < ?
            """, (paid_date_str, from_date_str, to_date_str, wid, from_date_str, to_date_str, to_date_str)))

        confirmed_count += 1

    execute_batch(conn, write_stmts)
    conn.commit()
    conn.close()
    flash(
        f"Payment confirmed for {confirmed_count} worker(s). Paid dates, Worker Needs, Middle Taken & Previous Hecchad settled."
        if confirmed_count > 0 else "No unpaid dates, worker needs, or middle taken left in this range.",
        "success"
    )
    return redirect(url_for("trip_payment", payment_date=paid_date_str, from_date=from_date_str, to_date=to_date_str))


@app.route('/undo-trip-payment', methods=['POST'])
@login_required
def undo_trip_payment():
    gid = current_gang_id()
    paid_date_str = normalize_date(request.form.get("payment_date"))
    from_date_str = normalize_date(request.form.get("from_date"))
    to_date_str = normalize_date(request.form.get("to_date"))
    try:
        worker_id = int(request.form.get("worker_id", "").strip())
    except ValueError:
        flash("Invalid worker.", "error")
        return redirect(url_for("trip_payment", payment_date=paid_date_str, from_date=from_date_str, to_date=to_date_str))

    conn = get_db()
    if not conn.execute("SELECT id FROM workers WHERE id = ? AND gang_id = ?", (worker_id, gid)).fetchone():
        conn.close()
        flash("Worker not found.", "error")
        return redirect(url_for("trip_payment", payment_date=paid_date_str, from_date=from_date_str, to_date=to_date_str))

    execute_batch(conn, [
        ("DELETE FROM paid_work_dates WHERE worker_id = ? AND work_date >= ? AND work_date <= ?", (worker_id, from_date_str, to_date_str)),
        ("UPDATE worker_needs SET is_paid = 0, paid_date = '' WHERE worker_id = ? AND tx_date >= ? AND tx_date <= ? AND is_paid = 1", (worker_id, from_date_str, to_date_str)),
        ("""
            UPDATE middle_taken
            SET is_paid = 0, paid_date = '', paid_from_date = '', paid_to_date = ''
            WHERE worker_id = ? AND paid_from_date = ? AND paid_to_date = ? AND COALESCE(is_paid, 0) = 1
        """, (worker_id, from_date_str, to_date_str)),
        ("""
            UPDATE hecchad_amounts
            SET is_deducted = 0, deducted_date = '', deducted_from_date = '', deducted_to_date = ''
            WHERE worker_id = ? AND deducted_from_date = ? AND deducted_to_date = ? AND is_deducted = 1
        """, (worker_id, from_date_str, to_date_str)),
        ("DELETE FROM trip_payments WHERE worker_id = ? AND from_date = ? AND to_date = ?", (worker_id, from_date_str, to_date_str)),
    ])
    conn.commit()
    conn.close()
    flash("Payment undone. Dates, Worker Needs, Middle Taken & Hecchad unlocked.", "success")
    return redirect(url_for("trip_payment", payment_date=paid_date_str, from_date=from_date_str, to_date=to_date_str))


# =====================================
# HECCHAD AMOUNT (EXTRA PAID -> NEXT WEEK DEDUCTION)
# =====================================

@app.route('/hecchad')
@login_required
def hecchad():
    gid = current_gang_id()
    today_str = date.today().isoformat()
    payment_date_str = normalize_date(request.args.get('payment_date') or today_str)
    raw_from = request.args.get('from_date', '').strip()
    raw_to = request.args.get('to_date', '').strip()

    conn = get_db()
    if not raw_from or not raw_to:
        saved = conn.execute(
            "SELECT last_from_date, last_to_date FROM gangs WHERE id = ?", (gid,)
        ).fetchone()
        if saved and saved["last_from_date"] and saved["last_to_date"]:
            raw_from, raw_to = saved["last_from_date"], saved["last_to_date"]

    from_date_str, to_date_str, range_selected = '', '', False
    d_from, d_to = None, None
    if raw_from and raw_to:
        try:
            d_from, d_to = date.fromisoformat(raw_from), date.fromisoformat(raw_to)
            if d_from.year < 2000 or d_to.year < 2000 or d_from.year > 2100 or d_to.year > 2100:
                raise ValueError("Out of range year")
            if d_from > d_to:
                d_from, d_to = d_to, d_from
            if (d_to - d_from).days > 30:
                d_to = d_from + timedelta(days=30)
                flash("Date range capped at 31 days.", "error")
            from_date_str, to_date_str, range_selected = d_from.isoformat(), d_to.isoformat(), True
            conn.execute(
                "UPDATE gangs SET last_from_date = ?, last_to_date = ? WHERE id = ?",
                (from_date_str, to_date_str, gid)
            )
            conn.commit()
        except ValueError:
            flash("Please select valid From and To dates.", "error")

    history_db_rows = conn.execute("""
        SELECT h.id, h.worker_id, h.from_date, h.to_date, h.amount,
               h.is_deducted, h.deducted_date,
               w.english_name, w.kannada_name
        FROM hecchad_amounts h
        JOIN workers w ON w.id = h.worker_id
        WHERE w.gang_id = ?
        ORDER BY h.is_deducted ASC, h.to_date DESC, h.id DESC
        LIMIT 100
    """, (gid,)).fetchall()

    history_rows = [{
        "id": safe_int(r["id"]),
        "english_name": r["english_name"],
        "kannada_name": r["kannada_name"],
        "display_from": format_display_date(r["from_date"]),
        "display_to": format_display_date(r["to_date"]),
        "amount": whole_rupees(r["amount"]),
        "is_deducted": safe_int(r["is_deducted"]) == 1,
        "deducted_date": format_display_date(r["deducted_date"]) if r["deducted_date"] else ""
    } for r in history_db_rows]

    pending_total_row = conn.execute("""
        SELECT COALESCE(SUM(h.amount), 0) AS total_pending
        FROM hecchad_amounts h
        JOIN workers w ON w.id = h.worker_id
        WHERE w.gang_id = ? AND h.is_deducted = 0
    """, (gid,)).fetchone()
    total_pending_all = whole_rupees(pending_total_row["total_pending"] if pending_total_row else 0)

    if not range_selected:
        conn.close()
        return render_template(
            "hecchad.html",
            payment_date=payment_date_str, from_date='', to_date='',
            range_selected=False, display_from='', display_to='',
            workers_rows=[], grand_current_hecchad=0,
            date_headers=[], gross_payment=0, worker_needs=0,
            grand_gross_payment=0, grand_worker_needs=0,
            grand_prev_hecchad_applied=0, grand_middle_taken=0,
            grand_net_payment=0,
            total_pending_all=total_pending_all, history_rows=history_rows
        )

    active_workers = conn.execute(
        "SELECT id, english_name, kannada_name FROM workers WHERE gang_id = ? AND is_active = 1 ORDER BY id DESC",
        (gid,)
    ).fetchall()
    active_worker_ids = [int(w["id"]) for w in active_workers]

    date_list, curr = [], d_from
    while curr <= d_to:
        date_list.append(curr.isoformat())
        curr += timedelta(days=1)

    paid_date_rows = conn.execute("""
        SELECT p.worker_id, p.work_date
        FROM paid_work_dates p
        JOIN workers w ON w.id = p.worker_id
        WHERE w.gang_id = ? AND p.work_date >= ? AND p.work_date <= ?
    """, (gid, from_date_str, to_date_str)).fetchall()
    paid_dates_set = {(safe_int(r["worker_id"]), r["work_date"]) for r in paid_date_rows}

    unpaid_needs_rows = conn.execute("""
        SELECT wn.worker_id, COALESCE(SUM(wn.amount), 0) AS total_needs
        FROM worker_needs wn
        JOIN workers w ON w.id = wn.worker_id
        WHERE w.gang_id = ? AND wn.tx_date >= ? AND wn.tx_date <= ? AND wn.is_paid = 0
        GROUP BY wn.worker_id
    """, (gid, from_date_str, to_date_str)).fetchall()
    unpaid_needs_map = {safe_int(r["worker_id"]): whole_rupees(r["total_needs"]) for r in unpaid_needs_rows}

    middle_rows = conn.execute("""
        SELECT mt.worker_id,
               COALESCE(SUM(COALESCE(mt.amount_added, 0) - COALESCE(mt.amount_returned, 0)), 0) AS middle_bal
        FROM middle_taken mt
        JOIN workers w ON w.id = mt.worker_id
        WHERE w.gang_id = ?
          AND COALESCE(mt.is_paid, 0) = 0
          AND (
              (COALESCE(mt.carry_after_date, '') = '' AND mt.tx_date >= ? AND mt.tx_date <= ?)
              OR
              (COALESCE(mt.carry_after_date, '') != '' AND mt.carry_after_date < ?)
          )
        GROUP BY mt.worker_id
    """, (gid, from_date_str, to_date_str, to_date_str)).fetchall()
    middle_taken_map = {safe_int(r["worker_id"]): max(0, whole_rupees(r["middle_bal"])) for r in middle_rows}

    prev_hecchad_rows = conn.execute("""
        SELECT h.worker_id, COALESCE(SUM(h.amount), 0) AS prev_hecchad
        FROM hecchad_amounts h
        JOIN workers w ON w.id = h.worker_id
        WHERE w.gang_id = ?
          AND h.is_deducted = 0
          AND NOT (h.from_date = ? AND h.to_date = ?)
          AND h.to_date < ?
        GROUP BY h.worker_id
    """, (gid, from_date_str, to_date_str, to_date_str)).fetchall()
    prev_hecchad_map = {safe_int(r["worker_id"]): whole_rupees(r["prev_hecchad"]) for r in prev_hecchad_rows}

    curr_hecchad_rows = conn.execute("""
        SELECT h.worker_id, h.amount, h.is_deducted, h.deducted_date
        FROM hecchad_amounts h
        JOIN workers w ON w.id = h.worker_id
        WHERE w.gang_id = ? AND h.from_date = ? AND h.to_date = ?
    """, (gid, from_date_str, to_date_str)).fetchall()
    curr_hecchad_map = {
        safe_int(r["worker_id"]): {
            "amount": whole_rupees(r["amount"]),
            "is_deducted": safe_int(r["is_deducted"]) == 1,
            "deducted_date": format_display_date(r["deducted_date"]) if r["deducted_date"] else ""
        } for r in curr_hecchad_rows
    }

    tp_rows = conn.execute("""
        SELECT tp.worker_id, tp.net_payment
        FROM trip_payments tp
        JOIN workers w ON w.id = tp.worker_id
        WHERE w.gang_id = ? AND tp.from_date = ? AND tp.to_date = ?
    """, (gid, from_date_str, to_date_str)).fetchall()
    tp_net_map = {safe_int(r["worker_id"]): whole_rupees(r["net_payment"]) for r in tp_rows}

    # Fetch wages for the entire range in 3 bulk queries
    trip_counts, ton_map, _, allocated_wages, _ = compute_range_trip_wages(
        conn, gid, date_list, active_worker_ids
    )
    conn.close()

    worker_unpaid_gross = {wid: 0 for wid in active_worker_ids}
    worker_has_unpaid_wage = {wid: False for wid in active_worker_ids}
    for iso_d in date_list:
        tc = trip_counts.get(iso_d, 1)
        any_ton_day = any(ton_map.get((iso_d, tno), {}).get("has_tonnage", False) for tno in range(1, tc + 1))
        if not any_ton_day:
            continue
        for wid in active_worker_ids:
            if (wid, iso_d) in paid_dates_set:
                continue
            day_wage = sum(allocated_wages.get((iso_d, tno), {}).get(wid, 0) for tno in range(1, tc + 1))
            if day_wage > 0:
                worker_unpaid_gross[wid] += whole_rupees(day_wage)
                worker_has_unpaid_wage[wid] = True

    workers_rows = []
    grand_current_hecchad = 0
    grand_gross_payment = 0
    grand_worker_needs = 0
    grand_middle_taken = 0
    grand_net_payment = 0
    grand_prev_hecchad_applied = 0
    for w in active_workers:
        wid = int(w["id"])
        unpaid_gross = worker_unpaid_gross.get(wid, 0)
        needs_amt = unpaid_needs_map.get(wid, 0)
        middle_amt = middle_taken_map.get(wid, 0)
        prev_hecchad_amt = prev_hecchad_map.get(wid, 0)
        curr_h = curr_hecchad_map.get(wid, {"amount": 0, "is_deducted": False, "deducted_date": ""})
        has_settlement = worker_has_unpaid_wage.get(wid, False) or needs_amt > 0 or middle_amt > 0

        if has_settlement:
            ref_payable = whole_rupees(unpaid_gross - needs_amt - prev_hecchad_amt - middle_amt)
            is_confirmed_range = False
        else:
            ref_payable = tp_net_map.get(wid, 0)
            is_confirmed_range = wid in tp_net_map

        grand_current_hecchad += curr_h["amount"]
        workers_rows.append({
            "id": wid,
            "english_name": w["english_name"],
            "kannada_name": w["kannada_name"],
            "prev_hecchad": prev_hecchad_amt,
            "current_hecchad": curr_h["amount"],
            "current_hecchad_deducted": curr_h["is_deducted"],
            "current_hecchad_deducted_date": curr_h["deducted_date"],
            "hecchad_ref_payable": ref_payable,
            "is_confirmed_range": is_confirmed_range,
            "cells": [],
            "gross_payment": unpaid_gross,
            "worker_needs": needs_amt,
            "middle_taken": middle_amt,
            "net_payment": ref_payable
        })
        grand_gross_payment += unpaid_gross
        grand_worker_needs += needs_amt
        grand_middle_taken += middle_amt
        grand_net_payment += ref_payable
        grand_prev_hecchad_applied += prev_hecchad_amt

    return render_template(
        "hecchad.html",
        payment_date=payment_date_str, from_date=from_date_str, to_date=to_date_str,
        range_selected=True, display_from=format_display_date(from_date_str),
        display_to=format_display_date(to_date_str), workers_rows=workers_rows,
        grand_current_hecchad=whole_rupees(grand_current_hecchad),
        date_headers=[], gross_payment=0, worker_needs=0,
        grand_gross_payment=whole_rupees(grand_gross_payment),
        grand_worker_needs=whole_rupees(grand_worker_needs),
        grand_prev_hecchad_applied=whole_rupees(grand_prev_hecchad_applied),
        grand_middle_taken=whole_rupees(grand_middle_taken),
        grand_net_payment=whole_rupees(grand_net_payment),
        total_pending_all=total_pending_all, history_rows=history_rows
    )


@app.route('/save-hecchad', methods=['POST'])
@login_required
def save_hecchad():
    gid = current_gang_id()
    paid_date_str = normalize_date(request.form.get("payment_date"))
    from_date_str = normalize_date(request.form.get("from_date"))
    to_date_str = normalize_date(request.form.get("to_date"))

    d_from, d_to = date.fromisoformat(from_date_str), date.fromisoformat(to_date_str)
    if d_from > d_to:
        d_from, d_to = d_to, d_from
        from_date_str, to_date_str = d_from.isoformat(), d_to.isoformat()

    conn = get_db()
    active_workers = conn.execute(
        "SELECT id FROM workers WHERE gang_id = ? AND is_active = 1 ORDER BY id DESC", (gid,)
    ).fetchall()
    existing_rows = conn.execute("""
        SELECT h.id, h.worker_id, h.is_deducted
        FROM hecchad_amounts h
        JOIN workers w ON w.id = h.worker_id
        WHERE w.gang_id = ? AND h.from_date = ? AND h.to_date = ?
    """, (gid, from_date_str, to_date_str)).fetchall()
    existing_map = {
        int(r["worker_id"]): (int(r["id"]), safe_int(r["is_deducted"]) == 1)
        for r in existing_rows
    }

    write_stmts = []
    saved_count = 0
    for w in active_workers:
        wid = int(w["id"])
        raw_val = request.form.get(f"hecchad_{wid}", "").strip()
        existing = existing_map.get(wid)

        if raw_val == "":
            if existing and not existing[1]:
                write_stmts.append(("DELETE FROM hecchad_amounts WHERE id = ?", (existing[0],)))
            continue

        try:
            amt = whole_rupees(float(raw_val))
        except ValueError:
            conn.close()
            flash("Please enter valid numbers for Hecchad amount.", "error")
            return redirect(url_for("hecchad", payment_date=paid_date_str, from_date=from_date_str, to_date=to_date_str))

        if amt < 0:
            conn.close()
            flash("Hecchad amount cannot be negative.", "error")
            return redirect(url_for("hecchad", payment_date=paid_date_str, from_date=from_date_str, to_date=to_date_str))

        if existing and existing[1]:
            continue

        if amt == 0:
            if existing:
                write_stmts.append(("DELETE FROM hecchad_amounts WHERE id = ?", (existing[0],)))
        else:
            write_stmts.append(("""
                INSERT INTO hecchad_amounts (worker_id, from_date, to_date, tx_date, amount, is_deducted)
                VALUES (?, ?, ?, ?, ?, 0)
                ON CONFLICT(worker_id, from_date, to_date) DO UPDATE SET
                    tx_date = excluded.tx_date,
                    amount = excluded.amount
            """, (wid, from_date_str, to_date_str, paid_date_str, amt)))
            saved_count += 1

    execute_batch(conn, write_stmts)
    conn.commit()
    conn.close()
    flash(
        f"Hecchad amount saved for {saved_count} worker(s). It will be deducted from the next week's payment."
        if saved_count > 0 else "Hecchad amounts updated (cleared).",
        "success"
    )
    return redirect(url_for("hecchad", payment_date=paid_date_str, from_date=from_date_str, to_date=to_date_str))


@app.route('/delete-hecchad/<int:hecchad_id>', methods=['POST'])
@login_required
def delete_hecchad(hecchad_id):
    gid = current_gang_id()
    paid_date_str = normalize_date(request.form.get("payment_date"))
    raw_from = request.form.get("from_date", "").strip()
    raw_to = request.form.get("to_date", "").strip()

    conn = get_db()
    row = conn.execute("""
        SELECT h.id, h.is_deducted
        FROM hecchad_amounts h
        JOIN workers w ON w.id = h.worker_id
        WHERE h.id = ? AND w.gang_id = ?
    """, (hecchad_id, gid)).fetchone()

    if not row:
        flash("Hecchad entry not found.", "error")
    elif safe_int(row["is_deducted"]) == 1:
        flash("Cannot delete a Hecchad entry that is already deducted.", "error")
    else:
        conn.execute("DELETE FROM hecchad_amounts WHERE id = ?", (hecchad_id,))
        conn.commit()
        flash("Pending Hecchad entry deleted.", "success")

    conn.close()
    if raw_from and raw_to:
        return redirect(url_for("hecchad", payment_date=paid_date_str, from_date=raw_from, to_date=raw_to))
    return redirect(url_for("hecchad", payment_date=paid_date_str))


# =====================================
# REPORT & DAILY REPORT
# =====================================

def build_report_data(conn, gang_id, from_date_str='', to_date_str=''):
    has_range = bool(from_date_str and to_date_str)
    active_workers = conn.execute(
        "SELECT id, english_name, kannada_name, mobile FROM workers WHERE gang_id = ? AND is_active = 1 ORDER BY id DESC",
        (gang_id,)
    ).fetchall()

    ton_query = "SELECT work_date, trip_no, total_tons, total_amount FROM tonnage WHERE gang_id = ? AND total_tons > 0"
    ton_params = [gang_id]
    if has_range:
        ton_query += " AND work_date >= ? AND work_date <= ?"
        ton_params.extend([from_date_str, to_date_str])
    ton_rows = conn.execute(ton_query, ton_params).fetchall()

    ton_map, total_tons, total_trip_amount = {}, 0.0, 0
    for r in ton_rows:
        ton_map[(r["work_date"], safe_int(r["trip_no"], 1))] = whole_rupees(r["total_amount"])
        total_tons += safe_float(r["total_tons"])
        total_trip_amount += whole_rupees(r["total_amount"])

    att_query = """
        SELECT a.worker_id, a.work_date, a.trip_no, a.sessions
        FROM attendance a JOIN workers w ON w.id = a.worker_id
        WHERE w.gang_id = ? AND w.is_active = 1 AND a.sessions > 0
    """
    att_params = [gang_id]
    if has_range:
        att_query += " AND a.work_date >= ? AND a.work_date <= ?"
        att_params.extend([from_date_str, to_date_str])
    att_rows = conn.execute(att_query, att_params).fetchall()

    trip_sessions, worker_sessions, worker_trip_att = {}, {int(w["id"]): 0 for w in active_workers}, []
    for r in att_rows:
        wid, key, sess = safe_int(r["worker_id"]), (r["work_date"], safe_int(r["trip_no"], 1)), safe_int(r["sessions"])
        trip_sessions[key] = trip_sessions.get(key, 0) + sess
        if wid in worker_sessions:
            worker_sessions[wid] += sess
        worker_trip_att.append((wid, key, sess))

    worker_payment = {int(w["id"]): 0 for w in active_workers}
    att_by_trip = {}
    for wid, key, sess in worker_trip_att:
        if wid in worker_payment and key in ton_map:
            att_by_trip.setdefault(key, {})
            att_by_trip[key][wid] = att_by_trip[key].get(wid, 0) + sess
    for key, shares in att_by_trip.items():
        for wid, wage in allocate_whole_rupees(ton_map[key], list(shares.items())).items():
            worker_payment[wid] += wage

    needs_q = "SELECT wn.worker_id, COALESCE(SUM(wn.amount), 0) AS total_needs FROM worker_needs wn JOIN workers w ON w.id = wn.worker_id WHERE w.gang_id = ?"
    needs_p = [gang_id]
    if has_range:
        needs_q += " AND wn.tx_date >= ? AND wn.tx_date <= ?"
        needs_p.extend([from_date_str, to_date_str])
    needs_map = {
        int(r["worker_id"]): whole_rupees(r["total_needs"])
        for r in conn.execute(needs_q + " GROUP BY wn.worker_id", needs_p).fetchall()
    }

    if has_range:
        mid_rows = conn.execute("""
            SELECT mt.worker_id,
                   COALESCE(SUM(COALESCE(mt.amount_added, 0) - COALESCE(mt.amount_returned, 0)), 0) AS total_middle
            FROM middle_taken mt
            JOIN workers w ON w.id = mt.worker_id
            WHERE w.gang_id = ?
              AND (
                  (COALESCE(mt.is_paid, 0) = 1 AND mt.paid_from_date = ? AND mt.paid_to_date = ?)
                  OR
                  (COALESCE(mt.is_paid, 0) = 1 AND COALESCE(mt.paid_from_date, '') = '' AND mt.tx_date >= ? AND mt.tx_date <= ?)
                  OR
                  (COALESCE(mt.is_paid, 0) = 0 AND (
                      (COALESCE(mt.carry_after_date, '') = '' AND mt.tx_date >= ? AND mt.tx_date <= ?)
                      OR
                      (COALESCE(mt.carry_after_date, '') != '' AND mt.carry_after_date < ?)
                  ))
              )
            GROUP BY mt.worker_id
        """, (
            gang_id,
            from_date_str, to_date_str,
            from_date_str, to_date_str,
            from_date_str, to_date_str, to_date_str
        )).fetchall()
    else:
        mid_rows = conn.execute("""
            SELECT mt.worker_id,
                   COALESCE(SUM(COALESCE(mt.amount_added, 0) - COALESCE(mt.amount_returned, 0)), 0) AS total_middle
            FROM middle_taken mt
            JOIN workers w ON w.id = mt.worker_id
            WHERE w.gang_id = ?
            GROUP BY mt.worker_id
        """, (gang_id,)).fetchall()
    mid_map = {safe_int(r["worker_id"]): max(0, whole_rupees(r["total_middle"])) for r in mid_rows}

    if has_range:
        hecchad_rows = conn.execute("""
            SELECT h.worker_id, COALESCE(SUM(h.amount), 0) AS total_hecchad
            FROM hecchad_amounts h
            JOIN workers w ON w.id = h.worker_id
            WHERE w.gang_id = ?
              AND (
                  (h.is_deducted = 1 AND h.deducted_from_date = ? AND h.deducted_to_date = ?)
                  OR
                  (h.is_deducted = 0 AND NOT (h.from_date = ? AND h.to_date = ?) AND h.to_date < ?)
              )
            GROUP BY h.worker_id
        """, (gang_id, from_date_str, to_date_str, from_date_str, to_date_str, to_date_str)).fetchall()
    else:
        hecchad_rows = conn.execute("""
            SELECT h.worker_id, COALESCE(SUM(h.amount), 0) AS total_hecchad
            FROM hecchad_amounts h
            JOIN workers w ON w.id = h.worker_id
            WHERE w.gang_id = ?
            GROUP BY h.worker_id
        """, (gang_id,)).fetchall()
    hecchad_map = {safe_int(r["worker_id"]): whole_rupees(r["total_hecchad"]) for r in hecchad_rows}

    workers_report = []
    grand_sessions, grand_payment, grand_needs, grand_middle, grand_hecchad, grand_net = 0, 0, 0, 0, 0, 0
    for w in active_workers:
        wid = int(w["id"])
        sess = worker_sessions.get(wid, 0)
        payment = worker_payment.get(wid, 0)
        needs = needs_map.get(wid, 0)
        middle = mid_map.get(wid, 0)
        hecchad_amt = hecchad_map.get(wid, 0)
        net = whole_rupees(payment - needs - middle - hecchad_amt)

        grand_sessions += sess
        grand_payment += payment
        grand_needs += needs
        grand_middle += middle
        grand_hecchad += hecchad_amt
        grand_net += net
        workers_report.append({
            "id": wid,
            "english_name": w["english_name"],
            "kannada_name": w["kannada_name"],
            "mobile": w["mobile"],
            "sessions": sess,
            "payment": payment,
            "needs": needs,
            "middle": middle,
            "hecchad": hecchad_amt,
            "net": net
        })
    return {
        "workers_report": workers_report,
        "total_trips": len(ton_rows),
        "total_tons": round(total_tons, 3),
        "total_trip_amount": total_trip_amount,
        "grand_sessions": grand_sessions,
        "grand_payment": whole_rupees(grand_payment),
        "grand_needs": whole_rupees(grand_needs),
        "grand_middle": whole_rupees(grand_middle),
        "grand_hecchad": whole_rupees(grand_hecchad),
        "grand_net": whole_rupees(grand_net)
    }


@app.route('/report')
@login_required
def report():
    gid = current_gang_id()
    raw_from, raw_to = request.args.get('from_date', '').strip(), request.args.get('to_date', '').strip()
    conn = get_db()
    if not raw_from or not raw_to:
        saved = conn.execute("SELECT last_from_date, last_to_date FROM gangs WHERE id = ?", (gid,)).fetchone()
        if saved and saved["last_from_date"] and saved["last_to_date"]:
            raw_from, raw_to = saved["last_from_date"], saved["last_to_date"]

    from_date_str, to_date_str, range_selected = '', '', False
    if raw_from and raw_to:
        try:
            d_from, d_to = date.fromisoformat(raw_from), date.fromisoformat(raw_to)
            if d_from.year < 2000 or d_to.year < 2000 or d_from.year > 2100 or d_to.year > 2100:
                raise ValueError("Out of range year")
            if d_from > d_to:
                d_from, d_to = d_to, d_from
            from_date_str, to_date_str, range_selected = d_from.isoformat(), d_to.isoformat(), True
            conn.execute(
                "UPDATE gangs SET last_from_date = ?, last_to_date = ? WHERE id = ?",
                (from_date_str, to_date_str, gid)
            )
            conn.commit()
        except ValueError:
            flash("Please select valid From and To dates.", "error")

    if not range_selected:
        conn.close()
        return render_template(
            "report.html", from_date='', to_date='', range_selected=False, display_from='', display_to='',
            workers_report=[], total_trips=0, total_tons=0.0, total_trip_amount=0,
            grand_sessions=0, grand_payment=0, grand_needs=0, grand_middle=0,
            grand_hecchad=0, grand_net=0
        )

    data = build_report_data(conn, gid, from_date_str, to_date_str)
    conn.close()
    return render_template(
        "report.html", from_date=from_date_str, to_date=to_date_str, range_selected=True,
        display_from=format_display_date(from_date_str), display_to=format_display_date(to_date_str), **data
    )


@app.route('/report/export-csv')
@login_required
def export_report_csv():
    gid = current_gang_id()
    raw_from, raw_to = request.args.get('from_date', '').strip(), request.args.get('to_date', '').strip()
    from_date_str, to_date_str = '', ''
    if raw_from and raw_to:
        try:
            d_from, d_to = date.fromisoformat(raw_from), date.fromisoformat(raw_to)
            if d_from > d_to:
                d_from, d_to = d_to, d_from
            from_date_str, to_date_str = d_from.isoformat(), d_to.isoformat()
        except ValueError:
            pass

    conn = get_db()
    data = build_report_data(conn, gid, from_date_str, to_date_str)
    conn.close()

    output = io.StringIO()
    output.write('\ufeff')
    writer = csv.writer(output)
    writer.writerow([f"{session.get('gang_name_en', 'Sugarcane Gang')} - Worker Report", f"{from_date_str} to {to_date_str}" if from_date_str else "All-Time"])
    writer.writerow([])
    writer.writerow([
        "Sl No", "Worker Name (English)", "Worker Name (Kannada)",
        "Sessions", "Payment (INR)", "Worker Needs (- INR)",
        "Hecchad (- INR)", "Middle Taken (- INR)", "Total Payment (INR)"
    ])
    for idx, w in enumerate(data["workers_report"], start=1):
        writer.writerow([
            idx, w["english_name"], w["kannada_name"], w["sessions"],
            w["payment"], -w["needs"], -w["hecchad"], -w["middle"], w["net"]
        ])
    writer.writerow([
        "", "TOTAL", "", data["grand_sessions"], data["grand_payment"],
        -data["grand_needs"], -data["grand_hecchad"], -data["grand_middle"], data["grand_net"]
    ])

    filename = f"sugarcane_report_{from_date_str}_to_{to_date_str}.csv" if from_date_str else "sugarcane_report.csv"
    return Response(output.getvalue(), mimetype="text/csv; charset=utf-8", headers={"Content-Disposition": f"attachment; filename={filename}"})


@app.route('/daily-report')
@login_required
def daily_report():
    gid = current_gang_id()
    selected_date = normalize_date(request.args.get('date'))
    conn = get_db()
    enriched_workers, trip_count, per_trip_info = build_enriched_workers_for_date(conn, gid, selected_date, order_by="w.id DESC")
    ton_rows = conn.execute("""
        SELECT trip_no, tons, kg, total_tons, rate_per_ton, commission, tonnage_amount, total_amount
        FROM tonnage WHERE gang_id = ? AND work_date = ? AND total_tons > 0 ORDER BY trip_no ASC
    """, (gid, selected_date)).fetchall()
    conn.close()

    tonnage_entries = []
    for r in ton_rows:
        total_amt = whole_rupees(r["total_amount"])
        comm = whole_rupees(r["commission"])
        tonnage_entries.append({
            "trip_no": safe_int(r["trip_no"], 1), "tons": safe_int(r["tons"]), "kg": safe_int(r["kg"]),
            "total_tons": safe_float(r["total_tons"]), "rate_per_ton": whole_rupees(r["rate_per_ton"]),
            "commission": comm, "tonnage_amount": total_amt - comm,
            "total_amount": total_amt
        })
    return render_template(
        "daily_report.html", selected_date=selected_date, display_date=format_display_date(selected_date),
        workers=enriched_workers, trip_count=trip_count, per_trip_info=per_trip_info,
        tonnage_entries=tonnage_entries,
        total_tons_day=round(sum(t["total_tons"] for t in tonnage_entries), 3),
        total_tonnage_amount_day=sum(t["tonnage_amount"] for t in tonnage_entries),
        total_commission_day=sum(t["commission"] for t in tonnage_entries),
        total_amount_day=sum(t["total_amount"] for t in tonnage_entries),
        total_gang_sessions=sum(w["present_sessions"] for w in enriched_workers),
        total_gang_payout=sum(whole_rupees(w["total_wage"]) for w in enriched_workers)
    )


# =====================================
# WORKERS, DAILY WAGES & PER-GANG SMS
# =====================================

@app.route('/workers')
@login_required
def workers():
    gid = current_gang_id()
    selected_date = normalize_date(request.args.get('date'))
    conn = get_db()
    enriched_workers, trip_count, _ = build_enriched_workers_for_date(conn, gid, selected_date, order_by="w.id DESC")
    conn.close()
    return render_template("workers.html", workers=enriched_workers, selected_date=selected_date, trip_count=trip_count)


@app.route('/daily-wages')
@login_required
def daily_wages():
    gid = current_gang_id()
    selected_date = normalize_date(request.args.get('date'))
    conn = get_db()
    enriched_workers, trip_count, per_trip_info = build_enriched_workers_for_date(
        conn, gid, selected_date, order_by="w.id DESC"
    )
    conn.close()
    return render_template(
        "daily_wages.html", workers=enriched_workers, selected_date=selected_date,
        trip_count=trip_count, per_trip_info=per_trip_info,
        total_gang_sessions=sum(w["present_sessions"] for w in enriched_workers),
        total_gang_payout=sum(whole_rupees(w["total_wage"]) for w in enriched_workers)
    )


def send_sms_message(mobile, message, sms_token):
    clean_mobile = "".join(ch for ch in str(mobile) if ch.isdigit())
    if len(clean_mobile) != 10:
        print(f"[SMS ERROR] Invalid 10-digit mobile: {mobile}")
        return False, "Invalid 10-digit mobile number"

    url = PHONE_SMS_URL.strip()
    token = sms_token.strip()

    if not url or not token:
        print(f"\n--- [SMS PREPARED - NO TOKEN] TO +91{clean_mobile} ---\n{message}\n--------------------------------")
        return False, "prepared_no_token"

    masked_token = f"{token[:6]}...{token[-4:]}" if len(token) > 10 else "***"
    print(f"\n[TRACCAR SMS] Sending to +91{clean_mobile} | URL: {url} | Token: {masked_token}")

    try:
        payload = json.dumps({"to": f"+91{clean_mobile}", "message": message}).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=payload,
            headers={
                "Authorization": token,
                "Content-Type": "application/json"
            },
            method="POST"
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            body = resp.read().decode("utf-8", errors="replace")
            print(f"[TRACCAR SMS] HTTP Status: {resp.status}")
            print(f"[TRACCAR SMS] Response Body: {body or '(empty)'}")
            return (True, "sent") if 200 <= resp.status < 300 else (False, f"HTTP {resp.status}")

    except urllib.error.HTTPError as e:
        err_body = e.read().decode("utf-8", errors="replace")
        print(f"[TRACCAR SMS] HTTP ERROR: {e.code} {e.reason}")
        print(f"[TRACCAR SMS] Error Body: {err_body or '(empty)'}")
        return False, f"HTTP {e.code}: {err_body}"

    except Exception as e:
        print(f"[TRACCAR SMS] EXCEPTION: {type(e).__name__}: {e}")
        return False, str(e)


@app.route('/send-daily-sms', methods=['POST'])
@login_required
def send_daily_sms():
    gid = current_gang_id()
    selected_date = normalize_date(request.form.get('work_date'))
    disp_date = format_display_date(selected_date)

    selected_ids = {int(x) for x in request.form.getlist('worker_ids') if x.isdigit()}

    conn = get_db()
    gang = get_gang(conn, gid)
    enriched_workers, _, _ = build_enriched_workers_for_date(
        conn, gid, selected_date, order_by="w.id DESC"
    )
    conn.close()

    sms_token = (gang["sms_token"] or "").strip() or (PHONE_SMS_TOKEN if gid == 1 else "")
    if not sms_token:
        flash(f"SMS prepared for {len(selected_ids)} worker(s). Add your Traccar SMS Token in Settings to send SMS to your workers from your number.", "error")
        return redirect(url_for("daily_wages", date=selected_date))

    if not any(w["any_tonnage"] for w in enriched_workers):
        flash(f"Tonnage is not entered for {disp_date} yet. Enter tonnage first.", "error")
        return redirect(url_for("daily_wages", date=selected_date))

    workers_to_send = [w for w in enriched_workers if w["id"] in selected_ids]
    if not workers_to_send:
        flash("No workers selected for SMS.", "error")
        return redirect(url_for("daily_wages", date=selected_date))

    g_en = gang["gang_name_en"]
    g_kn = gang["gang_name_kn"]

    sent_count, failed_count = 0, 0
    for w in workers_to_send:
        if w["present_sessions"] <= 0:
            msg = f"      {disp_date}\n{g_en}\n{g_kn}\n{w['english_name']}\n{w['kannada_name']}\nStatus : Absent (ಗೈರು)\nPayment (ಪಗಾರ) : ₹0"
        else:
            msg = f"      {disp_date}\n{g_en}\n{g_kn}\n{w['english_name']}\n{w['kannada_name']}\nNo of Session (ಆಳು) : {w['present_sessions']}\nPayment (ಪಗಾರ) : ₹{w['total_wage']}"
        ok, _ = send_sms_message(w["mobile"], msg, sms_token)
        sent_count += 1 if ok else 0
        failed_count += 0 if ok else 1
        time.sleep(0.5)

    if failed_count == 0:
        flash(f"SMS sent to {sent_count} selected worker(s) for {disp_date}!", "success")
    else:
        flash(f"Sent to {sent_count}, failed for {failed_count}. Check Traccar app.", "error")
    return redirect(url_for("daily_wages", date=selected_date))


# =====================================
# ATTENDANCE & TONNAGE (SAME / DIFFERENT TROLLEY SYSTEM)
# =====================================

@app.route('/attendance')
@login_required
def attendance():
    gid = current_gang_id()
    selected_date = normalize_date(request.args.get('date'))
    conn = get_db()
    trip_count = get_trip_count(conn, gid, selected_date)
    try:
        selected_trip = int(request.args.get('trip', 1))
    except (ValueError, TypeError):
        selected_trip = 1
    if selected_trip < 1 or selected_trip > trip_count:
        selected_trip = 1

    worker_list = conn.execute("""
        SELECT w.id, w.english_name, w.kannada_name, w.mobile,
               a.id AS attendance_id, COALESCE(a.morning, 0) AS morning,
               COALESCE(a.loading, 0) AS loading, COALESCE(a.afternoon, 0) AS afternoon,
               COALESCE(a.sessions, 0) AS sessions
        FROM workers w
        LEFT JOIN attendance a ON w.id = a.worker_id AND a.work_date = ? AND a.trip_no = ?
        WHERE w.gang_id = ? AND w.is_active = 1
        ORDER BY w.id DESC
    """, (selected_date, selected_trip, gid)).fetchall()
    trolley_mode = get_trolley_mode(conn, gid, selected_date, selected_trip)
    conn.close()
    return render_template(
        "attendance.html",
        workers=worker_list,
        selected_date=selected_date,
        trip_count=trip_count,
        selected_trip=selected_trip,
        trolley_mode=trolley_mode
    )


@app.route('/set-daily-trips', methods=['POST'])
@login_required
def set_daily_trips():
    gid = current_gang_id()
    data = request.get_json(silent=True) or {}
    work_date = str(data.get('work_date', '')).strip()
    try:
        date.fromisoformat(work_date)
        trip_count = int(data.get('trip_count', 1))
    except (ValueError, TypeError):
        return jsonify({'error': 'Invalid date or trip count'}), 400
    if trip_count < 1 or trip_count > 10:
        return jsonify({'error': 'Trips must be between 1 and 10'}), 400

    conn = get_db()
    execute_batch(conn, [
        ("""
            DELETE FROM attendance
            WHERE work_date = ? AND trip_no > ?
              AND worker_id IN (SELECT id FROM workers WHERE gang_id = ?)
        """, (work_date, trip_count, gid)),
        ("DELETE FROM tonnage WHERE gang_id = ? AND work_date = ? AND trip_no > ?", (gid, work_date, trip_count)),
        ("DELETE FROM tonnage_trolleys WHERE gang_id = ? AND work_date = ? AND trip_no > ?", (gid, work_date, trip_count)),
        ("DELETE FROM trip_trolleys WHERE gang_id = ? AND work_date = ? AND trip_no > ?", (gid, work_date, trip_count)),
        ("""
            INSERT INTO daily_trips (gang_id, work_date, trip_count) VALUES (?, ?, ?)
            ON CONFLICT(gang_id, work_date) DO UPDATE SET trip_count = excluded.trip_count
        """, (gid, work_date, trip_count)),
    ])
    conn.commit()
    conn.close()
    return jsonify({'success': True, 'trip_count': trip_count})


@app.route('/set-trolley-mode', methods=['POST'])
@login_required
def set_trolley_mode():
    gid = current_gang_id()
    data = request.get_json(silent=True) or {}
    work_date = str(data.get('work_date', '')).strip()
    owner_mode = str(data.get('owner_mode', 'same')).strip().lower()
    try:
        date.fromisoformat(work_date)
        trip_no = int(data.get('trip_no', 1))
    except (ValueError, TypeError):
        return jsonify({'error': 'Invalid date or trip'}), 400

    if trip_no < 1 or trip_no > 10 or owner_mode not in ('same', 'different'):
        return jsonify({'error': 'Invalid trip or trolley mode'}), 400

    conn = get_db()
    conn.execute("""
        INSERT INTO trip_trolleys (gang_id, work_date, trip_no, owner_mode)
        VALUES (?, ?, ?, ?)
        ON CONFLICT(gang_id, work_date, trip_no) DO UPDATE SET
            owner_mode = excluded.owner_mode
    """, (gid, work_date, trip_no, owner_mode))
    conn.commit()
    conn.close()
    return jsonify({'success': True, 'owner_mode': owner_mode})


@app.route('/save-worker-attendance', methods=['POST'])
@login_required
def save_worker_attendance():
    gid = current_gang_id()
    data = request.get_json(silent=True) or {}
    try:
        worker_id = int(data.get('worker_id'))
        trip_no = int(data.get('trip_no', 1))
        work_date = str(data.get('work_date', '')).strip()
        date.fromisoformat(work_date)
    except (ValueError, TypeError):
        return jsonify({'error': 'Invalid worker, date, or trip'}), 400
    if trip_no < 1 or trip_no > 10:
        return jsonify({'error': 'Invalid trip number'}), 400

    conn = get_db()
    trip_count = get_trip_count(conn, gid, work_date)
    if trip_no > trip_count:
        conn.close()
        return jsonify({'error': 'This trip is not enabled for the selected date'}), 400

    morning, loading, afternoon = (1 if data.get('morning') else 0), (1 if data.get('loading') else 0), (1 if data.get('afternoon') else 0)
    sessions = calculate_sessions(morning, loading, afternoon)

    if not conn.execute("SELECT id FROM workers WHERE id = ? AND gang_id = ? AND is_active = 1", (worker_id, gid)).fetchone():
        conn.close()
        return jsonify({'error': 'Worker not found'}), 404

    conn.execute("""
        INSERT INTO attendance (worker_id, work_date, trip_no, morning, loading, afternoon, sessions)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(worker_id, work_date, trip_no) DO UPDATE SET
            morning = excluded.morning, loading = excluded.loading,
            afternoon = excluded.afternoon, sessions = excluded.sessions,
            saved_at = CURRENT_TIMESTAMP
    """, (worker_id, work_date, trip_no, morning, loading, afternoon, sessions))
    conn.commit()
    conn.close()
    return jsonify({'success': True, 'worker_id': worker_id, 'trip_no': trip_no, 'morning': morning, 'loading': loading, 'afternoon': afternoon, 'sessions': sessions})


@app.route('/tonnage')
@login_required
def tonnage():
    gid = current_gang_id()
    selected_date = normalize_date(request.args.get('date'))
    conn = get_db()
    default_rate, default_commission = get_settings(conn, gid)
    trip_count = get_trip_count(conn, gid, selected_date)

    try:
        selected_trip = int(request.args.get('trip', 1))
    except (ValueError, TypeError):
        selected_trip = 1
    if selected_trip < 1 or selected_trip > trip_count:
        selected_trip = 1

    try:
        selected_trolley = int(request.args.get('trolley', 1))
    except (ValueError, TypeError):
        selected_trolley = 1
    if selected_trolley not in (1, 2):
        selected_trolley = 1

    trolley_mode = get_trolley_mode(conn, gid, selected_date, selected_trip)
    is_split = (trolley_mode == "different")
    if not is_split:
        selected_trolley = 1

    trolley_rows = conn.execute("""
        SELECT * FROM tonnage_trolleys
        WHERE gang_id = ? AND work_date = ? AND trip_no = ?
        ORDER BY trolley_no ASC
    """, (gid, selected_date, selected_trip)).fetchall()

    trolleys = {
        1: {
            "owner_name": "", "tons": 0, "kg": 0, "total_tons": 0.0,
            "rate_per_ton": default_rate, "commission": default_commission,
            "tonnage_amount": 0.0, "total_amount": 0.0
        },
        2: {
            "owner_name": "", "tons": 0, "kg": 0, "total_tons": 0.0,
            "rate_per_ton": default_rate, "commission": default_commission,
            "tonnage_amount": 0.0, "total_amount": 0.0
        }
    }

    for r in trolley_rows:
        tno = int(r["trolley_no"])
        if tno in trolleys:
            trolleys[tno] = {
                "owner_name": (r["owner_name"] or "").strip(),
                "tons": int(r["tons"]),
                "kg": int(r["kg"]),
                "total_tons": float(r["total_tons"]),
                "rate_per_ton": float(r["rate_per_ton"]),
                "commission": float(r["commission"]),
                "tonnage_amount": float(r["tonnage_amount"]),
                "total_amount": float(r["total_amount"])
            }

    if not trolley_rows:
        trip_record = conn.execute(
            "SELECT * FROM tonnage WHERE gang_id = ? AND work_date = ? AND trip_no = ?",
            (gid, selected_date, selected_trip)
        ).fetchone()
        if trip_record and float(trip_record["total_tons"]) > 0:
            trolleys[1] = {
                "owner_name": "",
                "tons": int(trip_record["tons"]),
                "kg": int(trip_record["kg"]),
                "total_tons": float(trip_record["total_tons"]),
                "rate_per_ton": float(trip_record["rate_per_ton"]),
                "commission": float(trip_record["commission"]),
                "tonnage_amount": float(trip_record["tonnage_amount"]),
                "total_amount": float(trip_record["total_amount"])
            }

    per_trip_info, _ = compute_date_trip_wages(conn, gid, selected_date, trip_count)
    pending_tonnage = get_pending_tonnage_trips(conn, gid, limit=6)

    prev_owner_date = ""
    prev_owner_names = []
    prev_date_row = conn.execute("""
        SELECT work_date
        FROM tonnage_trolleys
        WHERE gang_id = ? AND work_date < ? AND TRIM(owner_name) != ''
        ORDER BY work_date DESC
        LIMIT 1
    """, (gid, selected_date)).fetchone()
    if prev_date_row:
        prev_owner_date = prev_date_row["work_date"]
        prev_rows = conn.execute("""
            SELECT owner_name
            FROM tonnage_trolleys
            WHERE gang_id = ? AND work_date = ? AND TRIM(owner_name) != ''
            ORDER BY trip_no ASC, trolley_no ASC
        """, (gid, prev_owner_date)).fetchall()
        seen_prev = set()
        for r in prev_rows:
            name = (r["owner_name"] or "").strip()
            if name and name.lower() not in seen_prev:
                prev_owner_names.append(name)
                seen_prev.add(name.lower())

    recent_owner_rows = conn.execute("""
        SELECT owner_name
        FROM tonnage_trolleys
        WHERE gang_id = ? AND TRIM(owner_name) != ''
        ORDER BY work_date DESC, trip_no DESC, trolley_no DESC
        LIMIT 50
    """, (gid,)).fetchall()
    owner_suggestions = []
    seen_sug = set()
    for r in recent_owner_rows:
        name = (r["owner_name"] or "").strip()
        if name and name.lower() not in seen_sug:
            owner_suggestions.append(name)
            seen_sug.add(name.lower())

    conn.close()
    active = trolleys[selected_trolley]
    trip_total_tons = round(trolleys[1]["total_tons"] + (trolleys[2]["total_tons"] if is_split else 0.0), 4)
    trip_total_amount = whole_rupees(trolleys[1]["total_amount"]) + (whole_rupees(trolleys[2]["total_amount"]) if is_split else 0)
    trip_calc = per_trip_info.get(selected_trip, {"trip_sessions": 0, "per_session": 0})

    return render_template(
        "tonnage.html",
        selected_date=selected_date,
        trip_count=trip_count,
        selected_trip=selected_trip,
        selected_trolley=selected_trolley,
        is_split=is_split,
        trolleys=trolleys,
        default_rate=default_rate,
        default_commission=default_commission,
        owner_name=active["owner_name"],
        tons=active["tons"],
        kg=active["kg"],
        total_tons=active["total_tons"],
        rate_per_ton=active["rate_per_ton"],
        commission=active["commission"],
        tonnage_amount=active["tonnage_amount"],
        total_amount=active["total_amount"],
        trip_total_tons=trip_total_tons,
        trip_total_amount=trip_total_amount,
        trip_sessions=trip_calc["trip_sessions"],
        per_session=trip_calc["per_session"],
        pending_tonnage=pending_tonnage,
        prev_owner_date=format_display_date(prev_owner_date) if prev_owner_date else "",
        prev_owner_names=prev_owner_names,
        owner_suggestions=owner_suggestions
    )


@app.route('/save-rate-commission', methods=['POST'])
@login_required
def save_rate_commission():
    gid = current_gang_id()
    data = request.get_json(silent=True) or {}
    try:
        rate_per_ton, commission = float(data.get('rate_per_ton')), float(data.get('commission'))
    except (ValueError, TypeError):
        return jsonify({'error': 'Enter valid numbers for rate and commission'}), 400
    if rate_per_ton <= 0 or commission < 0:
        return jsonify({'error': 'Rate must be > 0 and commission >= 0'}), 400
    conn = get_db()
    conn.execute("UPDATE gangs SET rate_per_ton = ?, commission = ? WHERE id = ?", (rate_per_ton, commission, gid))
    conn.commit()
    conn.close()
    return jsonify({'success': True, 'rate_per_ton': rate_per_ton, 'commission': commission})


@app.route('/save-tonnage', methods=['POST'])
@login_required
def save_tonnage():
    gid = current_gang_id()
    data = request.get_json(silent=True) or {}
    work_date = str(data.get('work_date', '')).strip()
    owner_name = str(data.get('owner_name', '')).strip()
    is_split = bool(data.get('is_split', False))

    try:
        date.fromisoformat(work_date)
        trip_no = int(data.get('trip_no', 1))
        trolley_no = int(data.get('trolley_no', 1)) if is_split else 1
        tons = int(data.get('tons', 0))
        kg = int(data.get('kg', 0))
    except (ValueError, TypeError):
        return jsonify({'error': 'Invalid date, trip, trolley, tons, or kg'}), 400

    if trip_no < 1 or trip_no > 10 or trolley_no not in (1, 2) or tons < 0 or kg < 0 or kg >= 1000:
        return jsonify({'error': 'Invalid trip, trolley, tons, or kg values'}), 400

    conn = get_db()
    default_rate, default_commission = get_settings(conn, gid)

    try:
        rate_per_ton = float(data.get('rate_per_ton')) if data.get('rate_per_ton') not in (None, '') else default_rate
        commission = float(data.get('commission')) if data.get('commission') not in (None, '') else default_commission
    except (ValueError, TypeError):
        conn.close()
        return jsonify({'error': 'Invalid rate or commission'}), 400

    if rate_per_ton <= 0 or commission < 0:
        conn.close()
        return jsonify({'error': 'Rate must be > 0 and commission >= 0'}), 400

    total_tons = round(tons + (kg / 1000.0), 4)
    commission = whole_rupees(commission)
    tonnage_amount = whole_rupees(total_tons * rate_per_ton)
    total_amount = (tonnage_amount + commission) if total_tons > 0 else 0

    conn.execute("""
        INSERT INTO tonnage_trolleys (
            gang_id, work_date, trip_no, trolley_no, owner_name,
            tons, kg, total_tons, rate_per_ton, commission, tonnage_amount, total_amount
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(gang_id, work_date, trip_no, trolley_no) DO UPDATE SET
            owner_name = excluded.owner_name,
            tons = excluded.tons,
            kg = excluded.kg,
            total_tons = excluded.total_tons,
            rate_per_ton = excluded.rate_per_ton,
            commission = excluded.commission,
            tonnage_amount = excluded.tonnage_amount,
            total_amount = excluded.total_amount,
            saved_at = CURRENT_TIMESTAMP
    """, (
        gid, work_date, trip_no, trolley_no, owner_name,
        tons, kg, total_tons, rate_per_ton, commission, tonnage_amount, total_amount
    ))

    if not is_split:
        conn.execute(
            "DELETE FROM tonnage_trolleys WHERE gang_id = ? AND work_date = ? AND trip_no = ? AND trolley_no = 2",
            (gid, work_date, trip_no)
        )

    agg = conn.execute("""
        SELECT COALESCE(SUM(total_tons), 0) AS sum_tons,
               COALESCE(SUM(tonnage_amount), 0) AS sum_ton_amt,
               COALESCE(SUM(CASE WHEN total_tons > 0 THEN commission ELSE 0 END), 0) AS sum_comm,
               COALESCE(SUM(total_amount), 0) AS sum_total_amt
        FROM tonnage_trolleys
        WHERE gang_id = ? AND work_date = ? AND trip_no = ?
    """, (gid, work_date, trip_no)).fetchone()

    trip_total_tons = round(float(agg["sum_tons"] or 0), 4)
    trip_tons_int = int(trip_total_tons)
    trip_kg_int = int(round((trip_total_tons - trip_tons_int) * 1000))
    if trip_kg_int == 1000:
        trip_tons_int += 1
        trip_kg_int = 0
    trip_ton_amt = whole_rupees(agg["sum_ton_amt"])
    trip_comm = whole_rupees(agg["sum_comm"])
    trip_total_amt = whole_rupees(agg["sum_total_amt"])

    conn.execute("""
        INSERT INTO tonnage (
            gang_id, work_date, trip_no, tons, kg, total_tons,
            rate_per_ton, commission, tonnage_amount, total_amount
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(gang_id, work_date, trip_no) DO UPDATE SET
            tons = excluded.tons,
            kg = excluded.kg,
            total_tons = excluded.total_tons,
            rate_per_ton = excluded.rate_per_ton,
            commission = excluded.commission,
            tonnage_amount = excluded.tonnage_amount,
            total_amount = excluded.total_amount,
            saved_at = CURRENT_TIMESTAMP
    """, (
        gid, work_date, trip_no, trip_tons_int, trip_kg_int, trip_total_tons,
        rate_per_ton, trip_comm, trip_ton_amt, trip_total_amt
    ))

    trip_count = get_trip_count(conn, gid, work_date)
    per_trip_info, _ = compute_date_trip_wages(conn, gid, work_date, trip_count)
    conn.commit()
    conn.close()

    t_calc = per_trip_info.get(trip_no, {"trip_sessions": 0, "per_session": 0})
    return jsonify({
        'success': True,
        'is_split': is_split,
        'trolley_no': trolley_no,
        'owner_name': owner_name,
        'total_tons': total_tons,
        'tonnage_amount': tonnage_amount,
        'total_amount': total_amount,
        'trip_total_tons': trip_total_tons,
        'trip_total_amount': trip_total_amt,
        'trip_sessions': t_calc["trip_sessions"],
        'per_session': t_calc["per_session"]
    })


# =====================================
# WORKER PROFILE, ADD, ARCHIVE, RESTORE, DELETE
# =====================================

@app.route('/worker/<int:worker_id>')
@login_required
def worker_profile(worker_id):
    gid = current_gang_id()
    conn = get_db()
    worker = conn.execute("SELECT * FROM workers WHERE id = ? AND gang_id = ? AND is_active = 1", (worker_id, gid)).fetchone()
    conn.close()
    return render_template("worker_profile.html", worker=worker) if worker else ("Worker not found", 404)


@app.route('/edit-worker/<int:worker_id>', methods=['POST'])
@login_required
def edit_worker(worker_id):
    gid = current_gang_id()
    english_name = request.form.get('english_name', '').strip()
    kannada_name = request.form.get('kannada_name', '').strip()
    mobile = "".join(ch for ch in request.form.get('mobile', '') if ch.isdigit())
    if not english_name or not kannada_name or len(mobile) != 10:
        flash("Please fill in valid worker details and 10-digit mobile.", "error")
        return redirect(url_for('worker_profile', worker_id=worker_id))

    conn = get_db()
    if not conn.execute("SELECT id FROM workers WHERE id = ? AND gang_id = ? AND is_active = 1", (worker_id, gid)).fetchone():
        conn.close()
        flash("Worker not found.", "error")
        return redirect(url_for('workers'))

    if conn.execute("SELECT id FROM workers WHERE gang_id = ? AND is_active = 1 AND LOWER(TRIM(english_name)) = LOWER(TRIM(?)) AND id != ?", (gid, english_name, worker_id)).fetchone():
        conn.close()
        flash("Another active worker in your gang already has this name.", "error")
        return redirect(url_for('worker_profile', worker_id=worker_id))

    if conn.execute("SELECT id FROM workers WHERE gang_id = ? AND is_active = 1 AND mobile = ? AND id != ?", (gid, mobile, worker_id)).fetchone():
        conn.close()
        flash("Another active worker in your gang already uses this mobile.", "error")
        return redirect(url_for('worker_profile', worker_id=worker_id))

    conn.execute("UPDATE workers SET english_name = ?, kannada_name = ?, mobile = ? WHERE id = ? AND gang_id = ?", (english_name, kannada_name, mobile, worker_id, gid))
    conn.commit()
    conn.close()
    flash("Worker details updated successfully.", "success")
    return redirect(url_for('worker_profile', worker_id=worker_id))


@app.route('/upload-worker-photo/<int:worker_id>', methods=['POST'])
@login_required
def upload_worker_photo(worker_id):
    gid = current_gang_id()
    file = request.files.get('profile_pic')
    if not file or not file.filename:
        flash("Please select an image file.", "error")
        return redirect(url_for('worker_profile', worker_id=worker_id))
    ext = file.filename.rsplit('.', 1)[-1].lower() if '.' in file.filename else ''
    if ext not in ALLOWED_IMAGE_EXTENSIONS:
        flash("Only PNG, JPG, JPEG, or WEBP images are allowed.", "error")
        return redirect(url_for('worker_profile', worker_id=worker_id))

    conn = get_db()
    worker = conn.execute("SELECT id, profile_pic FROM workers WHERE id = ? AND gang_id = ? AND is_active = 1", (worker_id, gid)).fetchone()
    if worker is None:
        conn.close()
        flash("Worker not found.", "error")
        return redirect(url_for('workers'))

    old_pic = (worker["profile_pic"] or "").strip()
    if old_pic and os.path.exists(os.path.join(UPLOAD_FOLDER, old_pic)):
        try: os.remove(os.path.join(UPLOAD_FOLDER, old_pic))
        except OSError: pass

    filename = f"worker_{worker_id}_{int(time.time())}.{ext}"
    file.save(os.path.join(UPLOAD_FOLDER, filename))
    conn.execute("UPDATE workers SET profile_pic = ? WHERE id = ? AND gang_id = ?", (filename, worker_id, gid))
    conn.commit()
    conn.close()
    flash("Profile photo updated.", "success")
    return redirect(url_for('worker_profile', worker_id=worker_id))


@app.route('/add-worker', methods=['POST'])
@login_required
def add_worker():
    gid = current_gang_id()
    english_name = request.form.get('english_name', '').strip()
    kannada_name = request.form.get('kannada_name', '').strip()
    mobile = request.form.get('mobile', '').strip()
    if not english_name or not kannada_name or not mobile.isdigit() or len(mobile) != 10:
        flash("Please fill in all details with a valid 10-digit mobile.", "error")
        return redirect(url_for('workers'))

    conn = get_db()
    if conn.execute("SELECT id FROM workers WHERE gang_id = ? AND LOWER(TRIM(english_name)) = LOWER(TRIM(?)) AND is_active = 1", (gid, english_name)).fetchone():
        conn.close()
        flash("A worker with this name already exists in your gang.", "error")
        return redirect(url_for('workers'))
    if conn.execute("SELECT id FROM workers WHERE gang_id = ? AND mobile = ? AND is_active = 1", (gid, mobile)).fetchone():
        conn.close()
        flash("This mobile number is already registered in your gang.", "error")
        return redirect(url_for('workers'))

    conn.execute("INSERT INTO workers (gang_id, english_name, kannada_name, mobile) VALUES (?, ?, ?, ?)", (gid, english_name, kannada_name, mobile))
    conn.commit()
    conn.close()
    flash("Worker registered successfully.", "success")
    return redirect(url_for('workers'))


@app.route('/delete-worker/<int:worker_id>', methods=['POST'])
@login_required
def delete_worker(worker_id):
    gid = current_gang_id()
    conn = get_db()
    if not conn.execute("SELECT id FROM workers WHERE id = ? AND gang_id = ? AND is_active = 1", (worker_id, gid)).fetchone():
        conn.close()
        flash("Worker not found.", "error")
        return redirect(url_for('workers'))
    conn.execute("UPDATE workers SET is_active = 0 WHERE id = ? AND gang_id = ?", (worker_id, gid))
    conn.commit()
    conn.close()
    flash("Worker archived successfully.", "success")
    return redirect(url_for('workers'))


@app.route('/archived-workers')
@login_required
def archived_workers():
    gid = current_gang_id()
    conn = get_db()
    archived_list = conn.execute("SELECT * FROM workers WHERE gang_id = ? AND is_active = 0 ORDER BY id DESC", (gid,)).fetchall()
    conn.close()
    return render_template("archived_workers.html", workers=archived_list)


@app.route('/restore-worker/<int:worker_id>', methods=['POST'])
@login_required
def restore_worker(worker_id):
    gid = current_gang_id()
    conn = get_db()
    worker = conn.execute("SELECT * FROM workers WHERE id = ? AND gang_id = ? AND is_active = 0", (worker_id, gid)).fetchone()
    if worker is None:
        conn.close()
        flash("Archived worker not found.", "error")
        return redirect(url_for('archived_workers'))

    if conn.execute("SELECT id FROM workers WHERE gang_id = ? AND is_active = 1 AND LOWER(TRIM(english_name)) = LOWER(TRIM(?)) AND id != ?", (gid, worker["english_name"], worker_id)).fetchone():
        conn.close()
        flash("Cannot restore: another active worker has this name.", "error")
        return redirect(url_for('archived_workers'))
    if conn.execute("SELECT id FROM workers WHERE gang_id = ? AND is_active = 1 AND mobile = ? AND id != ?", (gid, worker["mobile"], worker_id)).fetchone():
        conn.close()
        flash("Cannot restore: mobile belongs to another active worker.", "error")
        return redirect(url_for('archived_workers'))

    conn.execute("UPDATE workers SET is_active = 1 WHERE id = ? AND gang_id = ?", (worker_id, gid))
    conn.commit()
    conn.close()
    flash("Worker restored successfully.", "success")
    return redirect(url_for('archived_workers'))


@app.route('/permanently-delete-worker/<int:worker_id>', methods=['POST'])
@login_required
def permanently_delete_worker(worker_id):
    gid = current_gang_id()
    conn = get_db()
    try:
        worker = conn.execute("SELECT id, english_name, profile_pic FROM workers WHERE id = ? AND gang_id = ? AND is_active = 0", (worker_id, gid)).fetchone()
        if worker is None:
            flash("Archived worker not found.", "error")
            return redirect(url_for('archived_workers'))
        old_pic = (worker["profile_pic"] or "").strip()
        if old_pic and os.path.exists(os.path.join(UPLOAD_FOLDER, old_pic)):
            try: os.remove(os.path.join(UPLOAD_FOLDER, old_pic))
            except OSError: pass
        stmts = [
            (f"DELETE FROM {tbl} WHERE worker_id = ?", (worker_id,))
            for tbl in ("paid_work_dates", "trip_payments", "hecchad_amounts", "worker_needs", "middle_taken", "advances", "attendance")
        ]
        stmts.append(("DELETE FROM workers WHERE id = ? AND gang_id = ?", (worker_id, gid)))
        execute_batch(conn, stmts)
        conn.commit()
        flash(f"Permanently deleted {worker['english_name']}.", "success")
    except Exception:
        conn.rollback()
        flash("Could not permanently delete worker.", "error")
    finally:
        conn.close()
    return redirect(url_for('archived_workers'))


@app.route("/archived-workers/bulk-delete", methods=["POST"])
@login_required
def bulk_permanently_delete_workers():
    gid = current_gang_id()
    worker_ids = [int(wid) for wid in request.form.getlist("worker_ids") if wid.isdigit()]

    if not worker_ids:
        flash("Please select at least 1 worker to delete.", "error")
        return redirect(request.referrer or url_for("workers"))

    conn = get_db()
    placeholders = ",".join("?" for _ in worker_ids)

    rows = conn.execute(
        f"SELECT id FROM workers WHERE id IN ({placeholders}) AND gang_id = ?",
        (*worker_ids, gid),
    ).fetchall()
    valid_ids = [r["id"] for r in rows]

    if not valid_ids:
        conn.close()
        flash("No matching workers found to delete.", "error")
        return redirect(request.referrer or url_for("workers"))

    v_placeholders = ",".join("?" for _ in valid_ids)

    stmts = [
        (f"DELETE FROM {tbl} WHERE worker_id IN ({v_placeholders})", tuple(valid_ids))
        for tbl in ("paid_work_dates", "trip_payments", "hecchad_amounts", "worker_needs", "middle_taken", "advances", "attendance")
    ]
    stmts.append((
        f"DELETE FROM workers WHERE id IN ({v_placeholders}) AND gang_id = ?",
        (*valid_ids, gid),
    ))
    execute_batch(conn, stmts)
    conn.commit()
    conn.close()

    flash(f"Permanently deleted {len(valid_ids)} worker(s).", "success")
    return redirect(request.referrer or url_for("workers"))


@app.route('/transliterate', methods=['GET', 'POST'])
def transliterate():
    text = str((request.get_json(silent=True) or {}).get('text') or request.form.get('text') or '').strip() if request.method == 'POST' else request.args.get('text', '').strip()
    if not text:
        return jsonify({'kannada': '', 'result': ''})
    converted_words = []
    for word in text.split():
        try:
            url = "https://inputtools.google.com/request?" + urllib.parse.urlencode({
                "text": word, "itc": "kn-t-i0-und", "num": 1, "cp": 0, "cs": 1, "ie": "utf-8", "oe": "utf-8", "app": "demopage"
            })
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"}), timeout=5) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                converted_words.append(data[1][0][1][0] if (data and data[0] == "SUCCESS" and data[1] and data[1][0][1]) else word)
        except Exception:
            converted_words.append(word)
    converted = " ".join(converted_words)
    return jsonify({'kannada': converted, 'result': converted})


CUSTOM_KANNADA_MAP = {}


def fetch_google_kannada(text, num=5):
    url = "https://inputtools.google.com/request?" + urllib.parse.urlencode({
        "text": text,
        "itc": "kn-t-i0-und",
        "num": num,
        "cp": 0,
        "cs": 1,
        "ie": "utf-8",
        "oe": "utf-8",
        "app": "demopage",
    })
    with urllib.request.urlopen(
        urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"}),
        timeout=5,
    ) as resp:
        data = json.loads(resp.read().decode("utf-8"))

    if not data or data[0] != "SUCCESS" or not data[1]:
        return [text]

    suggestions = data[1][0][1] if len(data[1][0]) > 1 else []
    return suggestions[:num] if suggestions else [text]


@app.route("/kannada-suggest")
def kannada_suggest():
    text = request.args.get("text", "").strip()
    if not text:
        return jsonify({"suggestions": []})

    words = text.split()
    prefix_words = []

    for w in words[:-1]:
        low = w.lower()
        if low in CUSTOM_KANNADA_MAP:
            prefix_words.append(CUSTOM_KANNADA_MAP[low])
        else:
            try:
                prefix_words.append(fetch_google_kannada(w, num=1)[0])
            except Exception:
                prefix_words.append(w)

    last_word = words[-1]
    low_last = last_word.lower()
    candidates = []

    if low_last in CUSTOM_KANNADA_MAP:
        candidates.append(CUSTOM_KANNADA_MAP[low_last])

    try:
        for item in fetch_google_kannada(last_word, num=5):
            if item not in candidates:
                candidates.append(item)
            if len(candidates) == 3:
                break
    except Exception:
        if not candidates:
            candidates = [last_word]

    prefix = " ".join(prefix_words)
    suggestions = [f"{prefix} {c}".strip() for c in candidates[:3]]

    return jsonify({"suggestions": suggestions})


DATE_FORMAT_SCRIPT = """
<script>
document.addEventListener("DOMContentLoaded", () => {
    const style = document.createElement("style");
    style.textContent = `
        .dmy-wrap {
            position: relative;
            display: inline-flex;
            align-items: center;
            justify-content: space-between;
            gap: 8px;
            padding: 8px 11px;
            border: 1px solid #cbd5e1;
            border-radius: 8px;
            background: #ffffff;
            color: #1f2933;
            font-size: 14px;
            font-weight: 700;
            cursor: pointer;
            white-space: nowrap;
            min-width: 132px;
        }
        .dmy-wrap input[type="date"] {
            position: absolute;
            inset: 0;
            width: 100%;
            height: 100%;
            opacity: 0;
            cursor: pointer;
            margin: 0;
            padding: 0;
        }
        body.dark-theme .dmy-wrap {
            background: #161c19;
            color: #e6efe9;
            border-color: #2f3f37;
        }
    `;
    document.head.appendChild(style);

    function formatDMY(val) {
        if (!val || !val.includes("-")) return "DD-MM-YYYY";
        const [y, m, d] = val.split("-");
        return `${d}-${m}-${y}`;
    }

    document.querySelectorAll('input[type="date"]').forEach((input) => {
        if (input.closest(".dmy-wrap") || input.closest(".date-display-wrap")) return;

        const wrap = document.createElement("div");
        wrap.className = "dmy-wrap";

        const label = document.createElement("span");
        label.textContent = formatDMY(input.value);

        const icon = document.createElement("span");
        icon.textContent = "🗓️";

        input.parentNode.insertBefore(wrap, input);
        wrap.appendChild(label);
        wrap.appendChild(icon);
        wrap.appendChild(input);

        const updateLabel = () => {
            label.textContent = formatDMY(input.value);
        };
        input.addEventListener("change", updateLabel);
        input.addEventListener("input", updateLabel);
    });
});
</script>
"""


@app.after_request
def inject_dmy_date_format(response):
    if (
        response.status_code == 200
        and not response.direct_passthrough
        and response.content_type
        and "text/html" in response.content_type
    ):
        html = response.get_data(as_text=True)
        if 'type="date"' in html and "</body>" in html:
            html = html.replace("</body>", DATE_FORMAT_SCRIPT + "\n</body>", 1)
            response.set_data(html)
    return response


if __name__ == '__main__':
    app.run(debug=True)