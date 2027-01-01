from flask import ( # type: ignore
    Flask, render_template, request, jsonify,
    redirect, url_for, flash, session, Response
)
from werkzeug.security import generate_password_hash, check_password_hash # type: ignore
import csv, io, os, secrets, sqlite3, urllib.request, urllib.parse, urllib.error, json, time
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


def get_db():
    if TURSO_DATABASE_URL and TURSO_AUTH_TOKEN:
        return TursoConnectionWrapper(TURSO_DATABASE_URL, TURSO_AUTH_TOKEN)
    conn = sqlite3.connect(DATABASE)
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

    gang_cols = [r["name"] for r in conn.execute("PRAGMA table_info(gangs)").fetchall()]
    if "last_from_date" not in gang_cols:
        conn.execute("ALTER TABLE gangs ADD COLUMN last_from_date TEXT NOT NULL DEFAULT ''")
    if "last_to_date" not in gang_cols:
        conn.execute("ALTER TABLE gangs ADD COLUMN last_to_date TEXT NOT NULL DEFAULT ''")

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

    if "split_attendance" not in tt_cols:
        conn.execute("ALTER TABLE trip_trolleys ADD COLUMN split_attendance INTEGER NOT NULL DEFAULT 0")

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
        CREATE TABLE IF NOT EXISTS trolley_attendance (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            worker_id INTEGER NOT NULL,
            work_date TEXT NOT NULL,
            trip_no INTEGER NOT NULL,
            trolley_no INTEGER NOT NULL CHECK(trolley_no IN (1, 2)),
            morning INTEGER NOT NULL DEFAULT 0,
            loading INTEGER NOT NULL DEFAULT 0,
            afternoon INTEGER NOT NULL DEFAULT 0,
            sessions INTEGER NOT NULL DEFAULT 0,
            saved_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(worker_id, work_date, trip_no, trolley_no),
            FOREIGN KEY(worker_id) REFERENCES workers(id)
        )
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS trolley_attendance_date_trip ON trolley_attendance(work_date, trip_no, trolley_no)")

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
            baki_added REAL NOT NULL DEFAULT 0,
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

    if "baki_added" not in tp_cols:
        conn.execute("ALTER TABLE trip_payments ADD COLUMN baki_added REAL NOT NULL DEFAULT 0")

    conn.execute("""
        CREATE TABLE IF NOT EXISTS baki_amounts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            worker_id INTEGER NOT NULL,
            from_date TEXT NOT NULL,
            to_date TEXT NOT NULL,
            tx_date TEXT NOT NULL,
            amount REAL NOT NULL CHECK(amount > 0),
            is_paid INTEGER NOT NULL DEFAULT 0,
            paid_date TEXT NOT NULL DEFAULT '',
            paid_from_date TEXT NOT NULL DEFAULT '',
            paid_to_date TEXT NOT NULL DEFAULT '',
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(worker_id, from_date, to_date),
            FOREIGN KEY(worker_id) REFERENCES workers(id)
        )
    """)

    # Settle Baki in the same database statement as the trip payment.
    # This also works with the Turso wrapper's per-statement HTTP requests.
    conn.execute("""
        CREATE TRIGGER IF NOT EXISTS trip_payment_baki_insert
        AFTER INSERT ON trip_payments
        WHEN NEW.baki_added > 0
        BEGIN
            UPDATE baki_amounts
            SET is_paid = 1, paid_date = NEW.paid_date,
                paid_from_date = NEW.from_date, paid_to_date = NEW.to_date
            WHERE worker_id = NEW.worker_id AND is_paid = 0 AND to_date < NEW.from_date;
        END
    """)
    conn.execute("""
        CREATE TRIGGER IF NOT EXISTS trip_payment_baki_update
        AFTER UPDATE OF baki_added ON trip_payments
        WHEN NEW.baki_added > OLD.baki_added
        BEGIN
            UPDATE baki_amounts
            SET is_paid = 1, paid_date = NEW.paid_date,
                paid_from_date = NEW.from_date, paid_to_date = NEW.to_date
            WHERE worker_id = NEW.worker_id AND is_paid = 0 AND to_date < NEW.from_date;
        END
    """)
    conn.execute("""
        CREATE TRIGGER IF NOT EXISTS trip_payment_baki_undo
        AFTER DELETE ON trip_payments
        BEGIN
            UPDATE baki_amounts
            SET is_paid = 0, paid_date = '', paid_from_date = '', paid_to_date = ''
            WHERE worker_id = OLD.worker_id AND is_paid = 1
              AND paid_from_date = OLD.from_date AND paid_to_date = OLD.to_date;
        END
    """)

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
    h_cols = [r["name"] for r in conn.execute("PRAGMA table_info(hecchad_amounts)").fetchall()]
    if "is_deducted" not in h_cols:
        conn.execute("ALTER TABLE hecchad_amounts ADD COLUMN is_deducted INTEGER NOT NULL DEFAULT 0")
    if "deducted_date" not in h_cols:
        conn.execute("ALTER TABLE hecchad_amounts ADD COLUMN deducted_date TEXT DEFAULT ''")
    if "deducted_from_date" not in h_cols:
        conn.execute("ALTER TABLE hecchad_amounts ADD COLUMN deducted_from_date TEXT DEFAULT ''")
    if "deducted_to_date" not in h_cols:
        conn.execute("ALTER TABLE hecchad_amounts ADD COLUMN deducted_to_date TEXT DEFAULT ''")

    # Effective attendance/tonnage units: 0 = historically combined, 1/2 = separate.
    conn.execute("""
        CREATE VIEW IF NOT EXISTS attendance_units AS
        SELECT a.id, a.worker_id, a.work_date, a.trip_no, 0 AS trolley_no,
               a.morning, a.loading, a.afternoon, a.sessions
        FROM attendance a JOIN workers w ON w.id = a.worker_id
        LEFT JOIN trip_trolleys m ON m.gang_id = w.gang_id AND m.work_date = a.work_date AND m.trip_no = a.trip_no
        WHERE COALESCE(m.split_attendance, 0) = 0
        UNION ALL
        SELECT a.id, a.worker_id, a.work_date, a.trip_no, a.trolley_no,
               a.morning, a.loading, a.afternoon, a.sessions
        FROM trolley_attendance a JOIN workers w ON w.id = a.worker_id
        JOIN trip_trolleys m ON m.gang_id = w.gang_id AND m.work_date = a.work_date AND m.trip_no = a.trip_no
        WHERE m.split_attendance = 1
    """)
    conn.execute("""
        CREATE VIEW IF NOT EXISTS tonnage_units AS
        SELECT t.gang_id, t.work_date, t.trip_no, 0 AS trolley_no, t.total_tons, t.total_amount
        FROM tonnage t LEFT JOIN trip_trolleys m
          ON m.gang_id = t.gang_id AND m.work_date = t.work_date AND m.trip_no = t.trip_no
        WHERE COALESCE(m.split_attendance, 0) = 0
        UNION ALL
        SELECT t.gang_id, t.work_date, t.trip_no, t.trolley_no, t.total_tons, t.total_amount
        FROM tonnage_trolleys t JOIN trip_trolleys m
          ON m.gang_id = t.gang_id AND m.work_date = t.work_date AND m.trip_no = t.trip_no
        WHERE m.split_attendance = 1
    """)

    try:
        conn.execute("ALTER TABLE gangs ADD COLUMN recovery_pin_hash TEXT DEFAULT ''")
    except Exception:
        # Column already exists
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


def normalize_date(raw_date):
    today = date.today().isoformat()
    if not raw_date:
        return today
    try:
        date.fromisoformat(str(raw_date))
        return str(raw_date)
    except (ValueError, TypeError):
        return today


def format_display_date(iso_date):
    try:
        return date.fromisoformat(iso_date).strftime("%d-%m-%Y")
    except (ValueError, TypeError):
        return iso_date


def calculate_sessions(morning, loading, afternoon):
    if loading:
        return 1 + morning + afternoon
    return 1 if (morning and afternoon) else 0


def get_settings(conn, gang_id):
    row = conn.execute(
        "SELECT rate_per_ton, commission FROM gangs WHERE id = ?", (gang_id,)
    ).fetchone()
    if row:
        return float(row["rate_per_ton"]), float(row["commission"])
    return 439.0, 750.0


def get_trip_count(conn, gang_id, work_date):
    trip_row = conn.execute(
        "SELECT trip_count FROM daily_trips WHERE gang_id = ? AND work_date = ?",
        (gang_id, work_date)
    ).fetchone()
    saved_att = conn.execute("""
        SELECT COALESCE(MAX(a.trip_no), 1) AS max_trip
        FROM attendance_units a
        JOIN workers w ON w.id = a.worker_id
        WHERE w.gang_id = ? AND a.work_date = ?
    """, (gang_id, work_date)).fetchone()
    saved_ton = conn.execute(
        "SELECT COALESCE(MAX(trip_no), 1) AS max_trip FROM tonnage WHERE gang_id = ? AND work_date = ?",
        (gang_id, work_date)
    ).fetchone()
    return max(
        trip_row["trip_count"] if trip_row else 1,
        saved_att["max_trip"] if saved_att else 1,
        saved_ton["max_trip"] if saved_ton else 1,
        1
    )


def get_trolley_mode(conn, gang_id, work_date, trip_no=1):
    row = conn.execute(
        "SELECT owner_mode FROM trip_trolleys WHERE gang_id = ? AND work_date = ? AND trip_no = ?",
        (gang_id, work_date, trip_no)
    ).fetchone()
    return row["owner_mode"] if (row and row["owner_mode"] == "different") else "same"


def has_split_attendance(conn, gang_id, work_date, trip_no):
    row = conn.execute("SELECT split_attendance FROM trip_trolleys WHERE gang_id = ? AND work_date = ? AND trip_no = ?", (gang_id, work_date, trip_no)).fetchone()
    return bool(row and row["split_attendance"])


def get_pending_tonnage_trips(conn, gang_id, limit=7):
    rows = conn.execute("""
        SELECT a.work_date, a.trip_no, SUM(a.sessions) AS total_sessions
        FROM attendance_units a
        JOIN workers w ON w.id = a.worker_id
        LEFT JOIN tonnage_units t
            ON t.gang_id = w.gang_id
            AND t.work_date = a.work_date
            AND t.trip_no = a.trip_no
            AND t.trolley_no = a.trolley_no
        WHERE w.gang_id = ? AND w.is_active = 1 AND COALESCE(t.total_tons, 0) <= 0
        GROUP BY a.work_date, a.trip_no
        HAVING SUM(a.sessions) > 0
        ORDER BY a.work_date DESC, a.trip_no ASC
        LIMIT ?
    """, (gang_id, limit)).fetchall()
    today_str = date.today().isoformat()
    return [{
        "work_date": r["work_date"],
        "trip_no": int(r["trip_no"]),
        "total_sessions": int(r["total_sessions"]),
        "is_today": r["work_date"] == today_str
    } for r in rows]


def compute_date_trip_wages(conn, gang_id, work_date, trip_count):
    ton_rows = conn.execute(
        "SELECT trip_no, trolley_no, total_tons, total_amount FROM tonnage_units WHERE gang_id = ? AND work_date = ?",
        (gang_id, work_date)
    ).fetchall()
    ton_by_unit = {(int(r["trip_no"]), int(r["trolley_no"])): r for r in ton_rows}
    modes = conn.execute("SELECT trip_no FROM trip_trolleys WHERE gang_id = ? AND work_date = ? AND split_attendance = 1", (gang_id, work_date)).fetchall()
    split_trips = {int(r["trip_no"]) for r in modes}
    att_rows = conn.execute("""
        SELECT a.worker_id, a.trip_no, a.trolley_no, a.sessions
        FROM attendance_units a JOIN workers w ON w.id = a.worker_id
        WHERE w.gang_id = ? AND a.work_date = ? AND w.is_active = 1
    """, (gang_id, work_date)).fetchall()
    active_workers = conn.execute("SELECT id FROM workers WHERE gang_id = ? AND is_active = 1", (gang_id,)).fetchall()
    totals, att_map = {}, {}
    for r in att_rows:
        wid, tno, trolley, sess = int(r["worker_id"]), int(r["trip_no"]), int(r["trolley_no"]), int(r["sessions"])
        att_map[(wid, tno, trolley)] = sess
        totals[(tno, trolley)] = totals.get((tno, trolley), 0) + sess
    per_trip_info, worker_trip_wages = {}, {int(w["id"]): {} for w in active_workers}
    for tno in range(1, trip_count + 1):
        units = {}
        for trolley in ((1, 2) if tno in split_trips else (0,)):
            key = (tno, trolley)
            ton = ton_by_unit.get(key)
            tons = float(ton["total_tons"]) if ton else 0.0
            amount = float(ton["total_amount"]) if tons > 0 else 0.0
            sessions = totals.get(key, 0)
            units[trolley] = {"has_tonnage": tons > 0, "total_tons": tons, "total_amount": amount,
                              "trip_sessions": sessions, "per_session": int(amount // sessions) if tons > 0 and sessions else 0}
        total_sessions = sum(u["trip_sessions"] for u in units.values())
        total_amount = sum(u["total_amount"] for u in units.values())
        per_trip_info[tno] = {"has_tonnage": any(u["has_tonnage"] for u in units.values()),
                              "total_amount": total_amount, "trip_sessions": total_sessions,
                              "per_session": int(total_amount // total_sessions) if total_sessions else 0,
                              "units": units}
        for wid in worker_trip_wages:
            worker_units = {}
            for trolley, u in units.items():
                key = (wid, tno, trolley)
                sess = att_map.get(key, 0)
                worker_units[trolley] = {"sessions": sess, "wage": sess * u["per_session"],
                                         "has_tonnage": u["has_tonnage"], "has_data": key in att_map or u["has_tonnage"]}
            worker_trip_wages[wid][tno] = {
                "sessions": sum(u["sessions"] for u in worker_units.values()),
                "wage": sum(u["wage"] for u in worker_units.values()),
                "has_tonnage": per_trip_info[tno]["has_tonnage"],
                "units": worker_units
            }
    return per_trip_info, worker_trip_wages


def build_enriched_workers_for_date(conn, gang_id, selected_date, order_by="w.id ASC"):
    worker_list = conn.execute(f"""
        SELECT w.*, a.attendance_id, COALESCE(a.present_sessions, 0) AS present_sessions
        FROM workers w
        LEFT JOIN (
            SELECT worker_id, COUNT(id) AS attendance_id, SUM(sessions) AS present_sessions
            FROM attendance_units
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
                "wage": td["wage"], "has_tonnage": td["has_tonnage"], "units": td.get("units", {})
            })
        enriched_workers.append({
            "id": w["id"], "english_name": w["english_name"], "kannada_name": w["kannada_name"],
            "mobile": w["mobile"], "profile_pic": w["profile_pic"],
            "attendance_id": w["attendance_id"], "present_sessions": int(w["present_sessions"]),
            "trips_data": trips_data, "total_wage": total_wage, "any_tonnage": any_tonnage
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
        ORDER BY remaining_amount DESC, w.id DESC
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
            WITH session_counts AS (
                SELECT w.gang_id, a.work_date, a.trip_no, a.trolley_no, SUM(a.sessions) AS sessions
                FROM attendance_units a JOIN workers w ON w.id = a.worker_id
                WHERE w.is_active = 1
                GROUP BY w.gang_id, a.work_date, a.trip_no, a.trolley_no
            ), unit_totals AS (
                SELECT t.gang_id, t.work_date, t.trip_no,
                       SUM(COALESCE(a.sessions, 0)) AS total_sessions,
                       SUM(CASE WHEN t.total_tons > 0 AND COALESCE(a.sessions, 0) > 0
                           THEN CAST(t.total_amount / a.sessions AS INTEGER) * a.sessions ELSE 0 END) AS payout
                FROM tonnage_units t LEFT JOIN session_counts a
                  ON a.gang_id=t.gang_id AND a.work_date=t.work_date AND a.trip_no=t.trip_no AND a.trolley_no=t.trolley_no
                GROUP BY t.gang_id, t.work_date, t.trip_no
            )
            SELECT t.id, t.work_date, t.trip_no, t.total_tons, t.total_amount,
                   COALESCE(u.total_sessions, 0) AS total_sessions, COALESCE(u.payout, 0) AS payout
            FROM tonnage t LEFT JOIN unit_totals u
              ON u.gang_id=t.gang_id AND u.work_date=t.work_date AND u.trip_no=t.trip_no
            WHERE t.gang_id = ? AND t.total_tons > 0 AND COALESCE(t.remaining_deleted, 0) = 0
        """
        params = [gid]
        if selected_date:
            query += " AND t.work_date = ?"
            params.append(selected_date)
        query += " ORDER BY t.work_date DESC, t.trip_no DESC"

        rows = conn.execute(query, params).fetchall()
    finally:
        conn.close()

    trips, grand_total_amount, grand_total_payout = [], 0, 0
    for r in rows:
        raw_total = float(r["total_amount"])
        total_amount_int = int(raw_total)
        total_sessions = int(r["total_sessions"])
        per_session = int(raw_total // total_sessions) if total_sessions > 0 else 0
        workers_payout = int(r["payout"])
        remaining = total_amount_int - workers_payout
        grand_total_amount += total_amount_int
        grand_total_payout += workers_payout
        trips.append({
            "id": r["id"], "work_date": r["work_date"],
            "display_date": format_display_date(r["work_date"]),
            "trip_no": int(r["trip_no"]), "total_tons": float(r["total_tons"]),
            "total_amount": total_amount_int, "total_sessions": total_sessions,
            "per_session": per_session, "workers_payout": workers_payout, "remaining": remaining
        })

    conn_paid = get_db()
    try:
        conn_paid.execute("""
            CREATE TABLE IF NOT EXISTS remaining_paid_trips (
                tonnage_id INTEGER PRIMARY KEY,
                gang_id INTEGER NOT NULL,
                paid_at TEXT DEFAULT CURRENT_TIMESTAMP
            )
        """)
        paid_ids = {
            r["tonnage_id"]
            for r in conn_paid.execute(
                "SELECT tonnage_id FROM remaining_paid_trips WHERE gang_id = ?",
                (gid,)
            ).fetchall()
        }
        conn_paid.commit()
    finally:
        conn_paid.close()

    for t in trips:
        t["is_paid"] = t["id"] in paid_ids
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

def get_previous_baki(conn, gang_id, from_date_str):
    rows = conn.execute("""
        SELECT b.worker_id, COALESCE(SUM(b.amount), 0) AS total_baki
        FROM baki_amounts b JOIN workers w ON w.id = b.worker_id
        WHERE w.gang_id = ? AND b.is_paid = 0 AND b.to_date < ?
        GROUP BY b.worker_id
    """, (gang_id, from_date_str)).fetchall()
    return {int(r["worker_id"]): round(float(r["total_baki"]), 2) for r in rows}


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
    if raw_from and raw_to:
        try:
            d_from, d_to = date.fromisoformat(raw_from), date.fromisoformat(raw_to)
            if d_from > d_to:
                d_from, d_to = d_to, d_from
            if (d_to - d_from).days > 30:
                d_to = d_from + timedelta(days=30)
                flash("Date range capped at 31 days.", "error")
            from_date_str, to_date_str, range_selected = d_from.isoformat(), d_to.isoformat(), True
            conn.execute("UPDATE gangs SET last_from_date = ?, last_to_date = ? WHERE id = ?", (from_date_str, to_date_str, gid))
            conn.commit()
        except ValueError:
            flash("Please select valid From and To dates.", "error")
    conn.close()

    if not range_selected:
        return render_template(
            "trip_payment.html", payment_date=payment_date_str, from_date='', to_date='',
            range_selected=False, display_from='', display_to='', total_days=0,
            date_headers=[], workers_rows=[], grand_gross_payment=0,
            grand_worker_needs=0.0, grand_middle_taken=0.0,
            grand_prev_hecchad_applied=0.0, grand_net_payment=0.0,
            grand_remaining=0, any_unpaid=False,
            grand_confirmed_gross=0, grand_confirmed_worker_needs=0.0,
            grand_confirmed_middle_taken=0.0, grand_confirmed_hecchad=0.0,
            grand_confirmed_net=0.0, grand_prev_baki=0.0, grand_confirmed_baki=0.0
        )

    date_list, curr = [], d_from
    while curr <= d_to:
        date_list.append(curr.isoformat())
        curr += timedelta(days=1)

    conn = get_db()
    active_workers = conn.execute(
        "SELECT id, english_name, kannada_name, mobile FROM workers WHERE gang_id = ? AND is_active = 1 ORDER BY id DESC",
        (gid,)
    ).fetchall()

    # Keep previously confirmed deductions visible without charging them again.
    confirmed_rows = conn.execute("""
        SELECT tp.worker_id, tp.gross_payment, tp.worker_needs_deducted,
               tp.middle_taken_deducted, tp.hecchad_deducted, tp.baki_added, tp.net_payment, tp.paid_date
        FROM trip_payments tp
        JOIN workers w ON w.id = tp.worker_id
        WHERE w.gang_id = ? AND tp.from_date = ? AND tp.to_date = ?
    """, (gid, from_date_str, to_date_str)).fetchall()
    confirmed_map = {int(r["worker_id"]): r for r in confirmed_rows}

    paid_date_rows = conn.execute("""
        SELECT p.worker_id, p.work_date, p.wage_paid, p.paid_date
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
    unpaid_needs_map = {int(r["worker_id"]): round(float(r["total_needs"]), 2) for r in unpaid_needs_rows}

    # Unpaid Middle Taken due in this range (or carried over from an earlier week)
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
    middle_taken_map = {int(r["worker_id"]): max(0.0, round(float(r["middle_bal"]), 2)) for r in middle_rows}

    # Pending Hecchad from earlier date ranges (to show & deduct in this range)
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
        int(r["worker_id"]): round(float(r["prev_hecchad"]), 2)
        for r in prev_hecchad_rows
    }

    prev_baki_map = get_previous_baki(conn, gid, from_date_str)

    # Fetch trolley owner names for the selected date range
    owner_rows = conn.execute("""
        SELECT work_date, trip_no, trolley_no, owner_name
        FROM tonnage_trolleys
        WHERE gang_id = ? AND work_date >= ? AND work_date <= ? AND TRIM(owner_name) != ''
        ORDER BY work_date ASC, trip_no ASC, trolley_no ASC
    """, (gid, from_date_str, to_date_str)).fetchall()

    owner_map = {}
    individual_owners = {}
    for r in owner_rows:
        key = (r["work_date"], int(r["trip_no"]))
        name = r["owner_name"].strip()
        individual_owners[(r["work_date"], int(r["trip_no"]), int(r["trolley_no"]))] = name
        owner_map.setdefault(key, [])
        if name not in owner_map[key]:
            owner_map[key].append(name)

    date_headers = []
    worker_trip_cells = {int(w["id"]): {} for w in active_workers}
    for iso_d in date_list:
        enriched, trip_count, per_trip = build_enriched_workers_for_date(conn, gid, iso_d, order_by="w.id ASC")
        for tno in range(1, trip_count + 1):
            for trolley, info in per_trip[tno]["units"].items():
                col_key = (iso_d, tno, trolley)
                trip_total_sessions, trip_total_payout = 0, 0
                for ew in enriched:
                    wid = int(ew["id"])
                    td = next(x for x in ew["trips_data"] if x["trip_no"] == tno)["units"].get(trolley, {})
                    sess, wage = int(td.get("sessions", 0)), int(td.get("wage", 0))
                    trip_total_sessions += sess
                    trip_total_payout += wage
                    if wid in worker_trip_cells:
                        worker_trip_cells[wid][col_key] = {
                            "sessions": sess, "wage": wage,
                            "has_data": bool(td.get("has_data")),
                            "is_date_paid": (wid, iso_d) in paid_dates_set
                        }
                label = format_display_date(iso_d)
                if trip_count > 1 or trolley:
                    label += f" (Trip {tno})"
                if trolley:
                    label += f" Trolley {trolley}"
                owner = individual_owners.get(col_key, "") if trolley else " / ".join(owner_map.get((iso_d, tno), []))
                amount = int(info["total_amount"])
                date_headers.append({
                    "col_key": col_key, "iso_date": iso_d, "trip_no": tno, "trolley_no": trolley, "display_date": label,
                    "owner_name": owner, "total_tons": round(info["total_tons"], 3), "total_amount": amount,
                    "total_sessions": trip_total_sessions, "total_payout": trip_total_payout,
                    "remaining": amount - trip_total_payout if amount > 0 else 0
                })
    conn.close()

    workers_rows = []
    grand_gross_payment, grand_worker_needs, grand_middle_taken = 0, 0.0, 0.0
    grand_prev_hecchad_applied, grand_net_payment = 0.0, 0.0
    grand_prev_baki = 0.0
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

        needs_amt = unpaid_needs_map.get(wid, 0.0)
        middle_amt = middle_taken_map.get(wid, 0.0)
        prev_hecchad_amt = prev_hecchad_map.get(wid, 0.0)

        baki_amt = prev_baki_map.get(wid, 0.0)

        # Deduct Worker Needs, Previous Hecchad, and Middle Taken
        has_settlement = (unpaid_wage_cols > 0 or needs_amt > 0 or middle_amt > 0 or baki_amt > 0)
        hecchad_applied = has_settlement and prev_hecchad_amt > 0

        if has_settlement:
            net_payment = round(unpaid_gross_payment - needs_amt - prev_hecchad_amt - middle_amt + baki_amt, 2)
            grand_prev_baki += baki_amt
            grand_prev_hecchad_applied += prev_hecchad_amt
            any_unpaid = True
        else:
            net_payment = 0.0

        grand_gross_payment += unpaid_gross_payment
        grand_worker_needs += needs_amt
        grand_middle_taken += middle_amt
        grand_net_payment += net_payment
        confirmed = confirmed_map.get(wid)
        workers_rows.append({
            "id": wid,
            "has_confirmed_payment": confirmed is not None,
            "confirmed_gross_payment": int(confirmed["gross_payment"]) if confirmed else 0,
            "confirmed_worker_needs": round(float(confirmed["worker_needs_deducted"]), 2) if confirmed else 0.0,
            "confirmed_middle_taken": round(float(confirmed["middle_taken_deducted"]), 2) if confirmed else 0.0,
            "confirmed_hecchad": round(float(confirmed["hecchad_deducted"]), 2) if confirmed else 0.0,
            "confirmed_baki": round(float(confirmed["baki_added"]), 2) if confirmed else 0.0,
            "confirmed_net_payment": round(float(confirmed["net_payment"]), 2) if confirmed else 0.0,
            "confirmed_paid_date": confirmed["paid_date"] if confirmed else "",
            "english_name": w["english_name"],
            "kannada_name": w["kannada_name"],
            "cells": cells,
            "gross_payment": unpaid_gross_payment,
            "worker_needs": needs_amt,
            "middle_taken": middle_amt,
            "prev_hecchad": prev_hecchad_amt,
            "hecchad_applied": hecchad_applied,
            "prev_baki": baki_amt,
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
        grand_gross_payment=grand_gross_payment,
        grand_worker_needs=round(grand_worker_needs, 2),
        grand_middle_taken=round(grand_middle_taken, 2),
        grand_prev_hecchad_applied=round(grand_prev_hecchad_applied, 2),
        grand_net_payment=round(grand_net_payment, 2),
        grand_remaining=sum(d["remaining"] for d in date_headers),
        any_unpaid=any_unpaid,
        grand_confirmed_gross=sum(w["confirmed_gross_payment"] for w in workers_rows),
        grand_confirmed_worker_needs=round(sum(w["confirmed_worker_needs"] for w in workers_rows), 2),
        grand_confirmed_middle_taken=round(sum(w["confirmed_middle_taken"] for w in workers_rows), 2),
        grand_confirmed_hecchad=round(sum(w["confirmed_hecchad"] for w in workers_rows), 2),
        grand_prev_baki=round(grand_prev_baki, 2),
        grand_confirmed_baki=round(sum(w["confirmed_baki"] for w in workers_rows), 2),
        grand_confirmed_net=round(sum(w["confirmed_net_payment"] for w in workers_rows), 2)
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

    date_list, curr = [], d_from
    while curr <= d_to:
        date_list.append(curr.isoformat())
        curr += timedelta(days=1)

    conn = get_db()
    if worker_id_raw == "all":
        target_ids = [int(r["id"]) for r in conn.execute("SELECT id FROM workers WHERE gang_id = ? AND is_active = 1", (gid,)).fetchall()]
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

    missing = conn.execute("""
        SELECT a.worker_id, a.work_date, a.trip_no, a.trolley_no
        FROM attendance_units a JOIN workers w ON w.id = a.worker_id
        LEFT JOIN tonnage_units t ON t.gang_id = w.gang_id AND t.work_date = a.work_date
          AND t.trip_no = a.trip_no AND t.trolley_no = a.trolley_no
        WHERE w.gang_id = ? AND a.work_date BETWEEN ? AND ? AND a.trolley_no > 0
          AND a.sessions > 0 AND COALESCE(t.total_tons, 0) <= 0
    """, (gid, from_date_str, to_date_str)).fetchall()
    for r in missing:
        if int(r["worker_id"]) in target_ids and (int(r["worker_id"]), r["work_date"]) not in existing_paid_set:
            conn.close()
            flash(f"Enter tonnage for {r['work_date']} Trip {r['trip_no']} Trolley {r['trolley_no']} before confirming payment.", "error")
            return redirect(url_for("trip_payment", payment_date=paid_date_str, from_date=from_date_str, to_date=to_date_str))

    worker_date_wages = {wid: {} for wid in target_ids}
    for iso_d in date_list:
        enriched, _, _ = build_enriched_workers_for_date(conn, gid, iso_d, order_by="w.id ASC")
        for ew in enriched:
            wid = int(ew["id"])
            if wid in worker_date_wages and ew["any_tonnage"]:
                worker_date_wages[wid][iso_d] = int(ew["total_wage"])

    prev_baki_map = get_previous_baki(conn, gid, from_date_str)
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

        needs_row = conn.execute("""
            SELECT COALESCE(SUM(amount), 0) AS total_needs
            FROM worker_needs
            WHERE worker_id = ? AND tx_date >= ? AND tx_date <= ? AND is_paid = 0
        """, (wid, from_date_str, to_date_str)).fetchone()
        needs_amt = round(float(needs_row["total_needs"]), 2)

        middle_row = conn.execute("""
            SELECT COALESCE(SUM(COALESCE(amount_added, 0) - COALESCE(amount_returned, 0)), 0) AS total_middle,
                   COUNT(*) AS mt_count
            FROM middle_taken
            WHERE worker_id = ?
              AND COALESCE(is_paid, 0) = 0
              AND (
                  (COALESCE(carry_after_date, '') = '' AND tx_date >= ? AND tx_date <= ?)
                  OR
                  (COALESCE(carry_after_date, '') != '' AND carry_after_date < ?)
              )
        """, (wid, from_date_str, to_date_str, to_date_str)).fetchone()
        middle_amt = max(0.0, round(float(middle_row["total_middle"]), 2))
        has_unpaid_middle = int(middle_row["mt_count"] or 0) > 0

        baki_amt = prev_baki_map.get(wid, 0.0)
        if not unpaid_dates_to_mark and needs_amt == 0 and not has_unpaid_middle and baki_amt <= 0:
            continue

        prev_h_row = conn.execute("""
            SELECT COALESCE(SUM(amount), 0) AS prev_hecchad
            FROM hecchad_amounts
            WHERE worker_id = ?
              AND is_deducted = 0
              AND NOT (from_date = ? AND to_date = ?)
              AND to_date < ?
        """, (wid, from_date_str, to_date_str, to_date_str)).fetchone()
        prev_hecchad_amt = round(float(prev_h_row["prev_hecchad"]), 2)

        for iso_d, wage_amt in unpaid_dates_to_mark:
            conn.execute(
                "INSERT OR IGNORE INTO paid_work_dates (worker_id, work_date, wage_paid, paid_date) VALUES (?, ?, ?, ?)",
                (wid, iso_d, wage_amt, paid_date_str)
            )

        # Deduct Worker Needs, Previous Hecchad, AND Middle Taken
        net_before_baki = round(newly_paid_gross - needs_amt - prev_hecchad_amt - middle_amt, 2)
        conn.execute("""
            INSERT INTO trip_payments (
                worker_id, from_date, to_date, gross_payment, worker_needs_deducted,
                middle_taken_deducted, hecchad_deducted, baki_added, net_payment, paid_date
            )
            SELECT ?, ?, ?, ?, ?, ?, ?, ROUND(COALESCE(SUM(b.amount), 0), 2),
                   ROUND(? + COALESCE(SUM(b.amount), 0), 2), ?
            FROM baki_amounts b
            WHERE b.worker_id = ? AND b.is_paid = 0 AND b.to_date < ?
            ON CONFLICT(worker_id, from_date, to_date) DO UPDATE SET
                gross_payment = gross_payment + excluded.gross_payment,
                worker_needs_deducted = worker_needs_deducted + excluded.worker_needs_deducted,
                middle_taken_deducted = middle_taken_deducted + excluded.middle_taken_deducted,
                hecchad_deducted = hecchad_deducted + excluded.hecchad_deducted,
                baki_added = baki_added + excluded.baki_added,
                net_payment = net_payment + excluded.net_payment,
                paid_date = excluded.paid_date
        """, (wid, from_date_str, to_date_str, newly_paid_gross, needs_amt, middle_amt, prev_hecchad_amt, net_before_baki, paid_date_str, wid, from_date_str))

        conn.execute("""
            UPDATE worker_needs SET is_paid = 1, paid_date = ?
            WHERE worker_id = ? AND tx_date >= ? AND tx_date <= ? AND is_paid = 0
        """, (paid_date_str, wid, from_date_str, to_date_str))

        if has_unpaid_middle:
            conn.execute("""
                UPDATE middle_taken
                SET is_paid = 1, paid_date = ?, paid_from_date = ?, paid_to_date = ?
                WHERE worker_id = ?
                  AND COALESCE(is_paid, 0) = 0
                  AND (
                      (COALESCE(carry_after_date, '') = '' AND tx_date >= ? AND tx_date <= ?)
                      OR
                      (COALESCE(carry_after_date, '') != '' AND carry_after_date < ?)
                  )
            """, (paid_date_str, from_date_str, to_date_str, wid, from_date_str, to_date_str, to_date_str))

        if prev_hecchad_amt > 0:
            conn.execute("""
                UPDATE hecchad_amounts
                SET is_deducted = 1, deducted_date = ?, deducted_from_date = ?, deducted_to_date = ?
                WHERE worker_id = ?
                  AND is_deducted = 0
                  AND NOT (from_date = ? AND to_date = ?)
                  AND to_date < ?
            """, (paid_date_str, from_date_str, to_date_str, wid, from_date_str, to_date_str, to_date_str))

        confirmed_count += 1

    conn.commit()
    conn.close()
    flash(
        f"Payment confirmed for {confirmed_count} worker(s). Paid dates, Worker Needs, Middle Taken, Previous Hecchad & Baki settled."
        if confirmed_count > 0 else "No unpaid dates, worker needs, middle taken, or previous Baki left in this range.",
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

    conn.execute("DELETE FROM paid_work_dates WHERE worker_id = ? AND work_date >= ? AND work_date <= ?", (worker_id, from_date_str, to_date_str))
    conn.execute("UPDATE worker_needs SET is_paid = 0, paid_date = '' WHERE worker_id = ? AND tx_date >= ? AND tx_date <= ? AND is_paid = 1", (worker_id, from_date_str, to_date_str))
    conn.execute("""
        UPDATE middle_taken
        SET is_paid = 0, paid_date = '', paid_from_date = '', paid_to_date = ''
        WHERE worker_id = ? AND paid_from_date = ? AND paid_to_date = ? AND COALESCE(is_paid, 0) = 1
    """, (worker_id, from_date_str, to_date_str))
    conn.execute("""
        UPDATE hecchad_amounts
        SET is_deducted = 0, deducted_date = '', deducted_from_date = '', deducted_to_date = ''
        WHERE worker_id = ? AND deducted_from_date = ? AND deducted_to_date = ? AND is_deducted = 1
    """, (worker_id, from_date_str, to_date_str))
    conn.execute("DELETE FROM trip_payments WHERE worker_id = ? AND from_date = ? AND to_date = ?", (worker_id, from_date_str, to_date_str))
    conn.commit()
    conn.close()
    flash("Payment undone. Dates, Worker Needs, Middle Taken, Hecchad & Baki unlocked.", "success")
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
        "id": int(r["id"]),
        "kind": "Hecchad",
        "english_name": r["english_name"],
        "kannada_name": r["kannada_name"],
        "display_from": format_display_date(r["from_date"]),
        "display_to": format_display_date(r["to_date"]),
        "amount": round(float(r["amount"]), 2),
        "is_deducted": int(r["is_deducted"]) == 1,
        "deducted_date": format_display_date(r["deducted_date"]) if r["deducted_date"] else ""
    } for r in history_db_rows]

    pending_total_row = conn.execute("""
        SELECT COALESCE(SUM(h.amount), 0) AS total_pending
        FROM hecchad_amounts h
        JOIN workers w ON w.id = h.worker_id
        WHERE w.gang_id = ? AND h.is_deducted = 0
    """, (gid,)).fetchone()
    total_pending_all = round(float(pending_total_row["total_pending"]), 2)

    baki_history = conn.execute("""
        SELECT b.id, b.from_date, b.to_date, b.amount, b.is_paid, b.paid_date,
               w.english_name, w.kannada_name
        FROM baki_amounts b JOIN workers w ON w.id = b.worker_id
        WHERE w.gang_id = ?
        ORDER BY b.is_paid ASC, b.to_date DESC, b.id DESC LIMIT 100
    """, (gid,)).fetchall()
    history_rows.extend({
        "id": int(r["id"]),
        "kind": "Baki",
        "english_name": r["english_name"],
        "kannada_name": r["kannada_name"],
        "display_from": format_display_date(r["from_date"]),
        "display_to": format_display_date(r["to_date"]),
        "amount": round(float(r["amount"]), 2),
        "is_deducted": int(r["is_paid"]) == 1,
        "deducted_date": format_display_date(r["paid_date"]) if r["paid_date"] else ""
    } for r in baki_history)
    pending_baki = conn.execute("""
        SELECT COALESCE(SUM(b.amount), 0) AS total_pending
        FROM baki_amounts b JOIN workers w ON w.id = b.worker_id
        WHERE w.gang_id = ? AND b.is_paid = 0
    """, (gid,)).fetchone()
    total_pending_baki = round(float(pending_baki["total_pending"]), 2)

    if not range_selected:
        conn.close()
        return render_template(
            "hecchad.html",
            payment_date=payment_date_str, from_date='', to_date='',
            range_selected=False, display_from='', display_to='',
            workers_rows=[], grand_current_hecchad=0.0, grand_current_baki=0.0, total_pending_baki=total_pending_baki,
            date_headers=[], gross_payment=0, worker_needs=0.0,
            grand_gross_payment=0, grand_worker_needs=0.0,
            grand_prev_hecchad_applied=0.0, grand_middle_taken=0.0,
            grand_net_payment=0.0,
            total_pending_all=total_pending_all, history_rows=history_rows
        )

    active_workers = conn.execute(
        "SELECT id, english_name, kannada_name FROM workers WHERE gang_id = ? AND is_active = 1 ORDER BY id DESC",
        (gid,)
    ).fetchall()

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
    paid_dates_set = {(int(r["worker_id"]), r["work_date"]) for r in paid_date_rows}

    unpaid_needs_rows = conn.execute("""
        SELECT wn.worker_id, COALESCE(SUM(wn.amount), 0) AS total_needs
        FROM worker_needs wn
        JOIN workers w ON w.id = wn.worker_id
        WHERE w.gang_id = ? AND wn.tx_date >= ? AND wn.tx_date <= ? AND wn.is_paid = 0
        GROUP BY wn.worker_id
    """, (gid, from_date_str, to_date_str)).fetchall()
    unpaid_needs_map = {int(r["worker_id"]): round(float(r["total_needs"]), 2) for r in unpaid_needs_rows}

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
    middle_taken_map = {int(r["worker_id"]): max(0.0, round(float(r["middle_bal"]), 2)) for r in middle_rows}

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
    prev_hecchad_map = {int(r["worker_id"]): round(float(r["prev_hecchad"]), 2) for r in prev_hecchad_rows}

    curr_hecchad_rows = conn.execute("""
        SELECT h.worker_id, h.amount, h.is_deducted, h.deducted_date
        FROM hecchad_amounts h
        JOIN workers w ON w.id = h.worker_id
        WHERE w.gang_id = ? AND h.from_date = ? AND h.to_date = ?
    """, (gid, from_date_str, to_date_str)).fetchall()
    curr_hecchad_map = {
        int(r["worker_id"]): {
            "amount": round(float(r["amount"]), 2),
            "is_deducted": int(r["is_deducted"]) == 1,
            "deducted_date": format_display_date(r["deducted_date"]) if r["deducted_date"] else ""
        } for r in curr_hecchad_rows
    }

    prev_baki_map = get_previous_baki(conn, gid, from_date_str)
    curr_baki_rows = conn.execute("""
        SELECT b.worker_id, b.amount, b.is_paid, b.paid_date
        FROM baki_amounts b JOIN workers w ON w.id = b.worker_id
        WHERE w.gang_id = ? AND b.from_date = ? AND b.to_date = ?
    """, (gid, from_date_str, to_date_str)).fetchall()
    curr_baki_map = {int(r["worker_id"]): r for r in curr_baki_rows}

    tp_rows = conn.execute("""
        SELECT tp.worker_id, tp.net_payment
        FROM trip_payments tp
        JOIN workers w ON w.id = tp.worker_id
        WHERE w.gang_id = ? AND tp.from_date = ? AND tp.to_date = ?
    """, (gid, from_date_str, to_date_str)).fetchall()
    tp_net_map = {int(r["worker_id"]): round(float(r["net_payment"]), 2) for r in tp_rows}

    worker_unpaid_gross = {int(w["id"]): 0 for w in active_workers}
    worker_has_unpaid_wage = {int(w["id"]): False for w in active_workers}
    for iso_d in date_list:
        enriched, _, _ = build_enriched_workers_for_date(conn, gid, iso_d, order_by="w.id DESC")
        for ew in enriched:
            wid = int(ew["id"])
            if wid in worker_unpaid_gross and ew["any_tonnage"] and (wid, iso_d) not in paid_dates_set:
                if int(ew["total_wage"]) > 0:
                    worker_unpaid_gross[wid] += int(ew["total_wage"])
                    worker_has_unpaid_wage[wid] = True

    conn.close()

    workers_rows = []
    grand_current_baki = 0.0
    grand_current_hecchad = 0.0
    grand_gross_payment = 0
    grand_worker_needs = 0.0
    grand_middle_taken = 0.0
    grand_net_payment = 0.0
    grand_prev_hecchad_applied = 0.0
    for w in active_workers:
        wid = int(w["id"])
        unpaid_gross = worker_unpaid_gross.get(wid, 0)
        needs_amt = unpaid_needs_map.get(wid, 0.0)
        middle_amt = middle_taken_map.get(wid, 0.0)
        prev_hecchad_amt = prev_hecchad_map.get(wid, 0.0)
        curr_h = curr_hecchad_map.get(wid, {"amount": 0.0, "is_deducted": False, "deducted_date": ""})
        baki_amt = prev_baki_map.get(wid, 0.0)
        curr_b = curr_baki_map.get(wid)
        current_baki = round(float(curr_b["amount"]), 2) if curr_b else 0.0
        grand_current_baki += current_baki
        has_settlement = worker_has_unpaid_wage.get(wid, False) or needs_amt > 0 or middle_amt > 0 or baki_amt > 0

        if has_settlement:
            ref_payable = round(unpaid_gross - needs_amt - prev_hecchad_amt - middle_amt + baki_amt, 2)
            is_confirmed_range = False
        else:
            ref_payable = tp_net_map.get(wid, 0.0)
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
            "prev_baki": baki_amt,
            "current_baki": current_baki,
            "current_baki_paid": bool(curr_b and curr_b["is_paid"]),
            "current_baki_paid_date": format_display_date(curr_b["paid_date"]) if curr_b and curr_b["paid_date"] else "",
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
        grand_current_baki=round(grand_current_baki, 2), total_pending_baki=total_pending_baki,
        grand_current_hecchad=round(grand_current_hecchad, 2),
        date_headers=[], gross_payment=0, worker_needs=0.0,
        grand_gross_payment=grand_gross_payment,
        grand_worker_needs=round(grand_worker_needs, 2),
        grand_prev_hecchad_applied=round(grand_prev_hecchad_applied, 2),
        grand_middle_taken=round(grand_middle_taken, 2),
        grand_net_payment=round(grand_net_payment, 2),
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

    entries = []
    for w in active_workers:
        wid = int(w["id"])
        for prefix, table, paid_flag in (
            ("hecchad", "hecchad_amounts", "is_deducted"),
            ("baki", "baki_amounts", "is_paid"),
        ):
            key = f"{prefix}_{wid}"
            if key not in request.form:
                continue  # Disabled or absent inputs must not clear records.
            raw_val = request.form.get(key, "").strip()
            try:
                amt = round(float(raw_val or 0), 2)
                if not 0 <= amt < float("inf"):
                    raise ValueError
            except (ValueError, OverflowError):
                conn.close()
                flash("Enter valid non-negative Hecchad and Baki amounts.", "error")
                return redirect(url_for("hecchad", payment_date=paid_date_str, from_date=from_date_str, to_date=to_date_str))
            entries.append((wid, table, paid_flag, amt))

    for wid, table, paid_flag, amt in entries:
        if amt == 0:
            conn.execute(f"""
                DELETE FROM {table}
                WHERE worker_id = ? AND from_date = ? AND to_date = ? AND {paid_flag} = 0
            """, (wid, from_date_str, to_date_str))
        else:
            conn.execute(f"""
                INSERT INTO {table} (worker_id, from_date, to_date, tx_date, amount, {paid_flag})
                VALUES (?, ?, ?, ?, ?, 0)
                ON CONFLICT(worker_id, from_date, to_date) DO UPDATE SET
                    tx_date = excluded.tx_date,
                    amount = excluded.amount
                WHERE {table}.{paid_flag} = 0
            """, (wid, from_date_str, to_date_str, paid_date_str, amt))

    conn.commit()
    conn.close()
    flash(
        "Hecchad and Baki saved. Hecchad is deducted and previous Baki is added to the next eligible payment.",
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
    elif int(row["is_deducted"]) == 1:
        flash("Cannot delete a Hecchad entry that is already deducted.", "error")
    else:
        conn.execute("DELETE FROM hecchad_amounts WHERE id = ?", (hecchad_id,))
        conn.commit()
        flash("Pending Hecchad entry deleted.", "success")

    conn.close()
    if raw_from and raw_to:
        return redirect(url_for("hecchad", payment_date=paid_date_str, from_date=raw_from, to_date=raw_to))
    return redirect(url_for("hecchad", payment_date=paid_date_str))


@app.route('/delete-baki/<int:baki_id>', methods=['POST'])
@login_required
def delete_baki(baki_id):
    gid = current_gang_id()
    paid_date_str = normalize_date(request.form.get("payment_date"))
    raw_from = request.form.get("from_date", "").strip()
    raw_to = request.form.get("to_date", "").strip()
    conn = get_db()
    row = conn.execute("""
        SELECT b.id, b.is_paid FROM baki_amounts b JOIN workers w ON w.id = b.worker_id
        WHERE b.id = ? AND w.gang_id = ?
    """, (baki_id, gid)).fetchone()
    if not row:
        flash("Baki entry not found.", "error")
    elif row["is_paid"]:
        flash("Cannot delete Baki already paid.", "error")
    else:
        conn.execute("DELETE FROM baki_amounts WHERE id = ? AND is_paid = 0", (baki_id,))
        conn.commit()
        flash("Pending Baki entry deleted.", "success")
    conn.close()
    return redirect(url_for("hecchad", payment_date=paid_date_str, from_date=raw_from, to_date=raw_to))


# =====================================
# REPORT & DAILY REPORT
# =====================================

def build_report_data(conn, gang_id, from_date_str='', to_date_str=''):
    has_range = bool(from_date_str and to_date_str)
    active_workers = conn.execute(
        "SELECT id, english_name, kannada_name, mobile FROM workers WHERE gang_id = ? AND is_active = 1 ORDER BY id ASC",
        (gang_id,)
    ).fetchall()

    ton_query = "SELECT work_date, trip_no, trolley_no, total_tons, total_amount FROM tonnage_units WHERE gang_id = ? AND total_tons > 0"
    ton_params = [gang_id]
    if has_range:
        ton_query += " AND work_date >= ? AND work_date <= ?"
        ton_params.extend([from_date_str, to_date_str])
    ton_rows = conn.execute(ton_query, ton_params).fetchall()

    ton_map, total_tons, total_trip_amount = {}, 0.0, 0
    for r in ton_rows:
        ton_map[(r["work_date"], int(r["trip_no"]), int(r["trolley_no"]))] = float(r["total_amount"])
        total_tons += float(r["total_tons"])
        total_trip_amount += int(float(r["total_amount"]))

    att_query = """
        SELECT a.worker_id, a.work_date, a.trip_no, a.trolley_no, a.sessions
        FROM attendance_units a JOIN workers w ON w.id = a.worker_id
        WHERE w.gang_id = ? AND w.is_active = 1 AND a.sessions > 0
    """
    att_params = [gang_id]
    if has_range:
        att_query += " AND a.work_date >= ? AND a.work_date <= ?"
        att_params.extend([from_date_str, to_date_str])
    att_rows = conn.execute(att_query, att_params).fetchall()

    trip_sessions, worker_sessions, worker_trip_att = {}, {int(w["id"]): 0 for w in active_workers}, []
    for r in att_rows:
        wid, key, sess = int(r["worker_id"]), (r["work_date"], int(r["trip_no"]), int(r["trolley_no"])), int(r["sessions"])
        trip_sessions[key] = trip_sessions.get(key, 0) + sess
        if wid in worker_sessions:
            worker_sessions[wid] += sess
        worker_trip_att.append((wid, key, sess))

    trip_per_session = {k: (int(amt // trip_sessions.get(k, 0)) if trip_sessions.get(k, 0) > 0 else 0) for k, amt in ton_map.items()}
    worker_payment = {int(w["id"]): 0 for w in active_workers}
    for wid, key, sess in worker_trip_att:
        if wid in worker_payment and key in trip_per_session:
            worker_payment[wid] += sess * trip_per_session[key]

    needs_q = "SELECT wn.worker_id, COALESCE(SUM(wn.amount), 0) AS total_needs FROM worker_needs wn JOIN workers w ON w.id = wn.worker_id WHERE w.gang_id = ?"
    needs_p = [gang_id]
    if has_range:
        needs_q += " AND wn.tx_date >= ? AND wn.tx_date <= ?"
        needs_p.extend([from_date_str, to_date_str])
    needs_map = {
        int(r["worker_id"]): round(float(r["total_needs"]), 2)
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
    mid_map = {int(r["worker_id"]): max(0.0, round(float(r["total_middle"]), 2)) for r in mid_rows}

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
    hecchad_map = {int(r["worker_id"]): round(float(r["total_hecchad"]), 2) for r in hecchad_rows}

    if has_range:
        baki_rows = conn.execute("""
            SELECT b.worker_id, COALESCE(SUM(b.amount), 0) AS total_baki
            FROM baki_amounts b JOIN workers w ON w.id = b.worker_id
            WHERE w.gang_id = ? AND (
                (b.is_paid = 1 AND b.paid_from_date >= ? AND b.paid_to_date <= ?)
                OR (b.is_paid = 0 AND b.to_date < ?)
            )
            GROUP BY b.worker_id
        """, (gang_id, from_date_str, to_date_str, from_date_str)).fetchall()
    else:
        baki_rows = conn.execute("""
            SELECT b.worker_id, COALESCE(SUM(b.amount), 0) AS total_baki
            FROM baki_amounts b JOIN workers w ON w.id = b.worker_id
            WHERE w.gang_id = ?
            GROUP BY b.worker_id
        """, (gang_id,)).fetchall()
    baki_map = {int(r["worker_id"]): round(float(r["total_baki"]), 2) for r in baki_rows}
    grand_baki = 0.0

    workers_report = []
    grand_sessions, grand_payment, grand_needs, grand_middle, grand_hecchad, grand_net = 0, 0, 0.0, 0.0, 0.0, 0.0
    for w in active_workers:
        wid = int(w["id"])
        sess = worker_sessions.get(wid, 0)
        payment = worker_payment.get(wid, 0)
        needs = needs_map.get(wid, 0.0)
        middle = mid_map.get(wid, 0.0)
        hecchad_amt = hecchad_map.get(wid, 0.0)
        baki_amt = baki_map.get(wid, 0.0)
        net = round(payment - needs - middle - hecchad_amt + baki_amt, 2)
        grand_baki += baki_amt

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
            "baki": baki_amt,
            "net": net
        })
    return {
        "workers_report": workers_report,
        "total_trips": len({(r["work_date"], r["trip_no"]) for r in ton_rows}),
        "total_tons": round(total_tons, 3),
        "total_trip_amount": total_trip_amount,
        "grand_sessions": grand_sessions,
        "grand_payment": grand_payment,
        "grand_needs": round(grand_needs, 2),
        "grand_middle": round(grand_middle, 2),
        "grand_hecchad": round(grand_hecchad, 2),
        "grand_baki": round(grand_baki, 2),
        "grand_net": round(grand_net, 2)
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
            if d_from > d_to:
                d_from, d_to = d_to, d_from
            from_date_str, to_date_str, range_selected = d_from.isoformat(), d_to.isoformat(), True
            conn.execute("UPDATE gangs SET last_from_date = ?, last_to_date = ? WHERE id = ?", (from_date_str, to_date_str, gid))
            conn.commit()
        except ValueError:
            flash("Please select valid From and To dates.", "error")
    conn.close()

    if not range_selected:
        return render_template(
            "report.html", from_date='', to_date='', range_selected=False, display_from='', display_to='',
            workers_report=[], total_trips=0, total_tons=0.0, total_trip_amount=0,
            grand_sessions=0, grand_payment=0, grand_needs=0.0, grand_middle=0.0,
            grand_hecchad=0.0, grand_baki=0.0, grand_net=0.0
        )

    conn = get_db()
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
        "Hecchad (- INR)", "Middle Taken (- INR)", "Baki (+ INR)", "Total Payment (INR)"
    ])
    for idx, w in enumerate(data["workers_report"], start=1):
        writer.writerow([
            idx, w["english_name"], w["kannada_name"], w["sessions"],
            w["payment"], -w["needs"], -w["hecchad"], -w["middle"], w["baki"], w["net"]
        ])
    writer.writerow([
        "", "TOTAL", "", data["grand_sessions"], data["grand_payment"],
        -data["grand_needs"], -data["grand_hecchad"], -data["grand_middle"], data["grand_baki"], data["grand_net"]
    ])

    filename = f"sugarcane_report_{from_date_str}_to_{to_date_str}.csv" if from_date_str else "sugarcane_report.csv"
    return Response(output.getvalue(), mimetype="text/csv; charset=utf-8", headers={"Content-Disposition": f"attachment; filename={filename}"})


@app.route('/daily-report')
@login_required
def daily_report():
    gid = current_gang_id()
    selected_date = normalize_date(request.args.get('date'))
    conn = get_db()
    enriched_workers, trip_count, per_trip_info = build_enriched_workers_for_date(conn, gid, selected_date, order_by="w.id ASC")
    ton_rows = conn.execute("""
        SELECT trip_no, tons, kg, total_tons, rate_per_ton, commission, tonnage_amount, total_amount
        FROM tonnage WHERE gang_id = ? AND work_date = ? AND total_tons > 0 ORDER BY trip_no ASC
    """, (gid, selected_date)).fetchall()
    conn.close()

    tonnage_entries = [{
        "trip_no": int(r["trip_no"]), "tons": int(r["tons"]), "kg": int(r["kg"]),
        "total_tons": float(r["total_tons"]), "rate_per_ton": float(r["rate_per_ton"]),
        "commission": float(r["commission"]), "tonnage_amount": float(r["tonnage_amount"]),
        "total_amount": float(r["total_amount"])
    } for r in ton_rows]
    return render_template(
        "daily_report.html", selected_date=selected_date, display_date=format_display_date(selected_date),
        workers=enriched_workers, trip_count=trip_count, per_trip_info=per_trip_info,
        tonnage_entries=tonnage_entries,
        total_tons_day=round(sum(t["total_tons"] for t in tonnage_entries), 3),
        total_tonnage_amount_day=round(sum(t["tonnage_amount"] for t in tonnage_entries), 2),
        total_commission_day=round(sum(t["commission"] for t in tonnage_entries), 2),
        total_amount_day=round(sum(t["total_amount"] for t in tonnage_entries), 2),
        total_gang_sessions=sum(w["present_sessions"] for w in enriched_workers),
        total_gang_payout=sum(w["total_wage"] for w in enriched_workers)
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
        total_gang_payout=sum(w["total_wage"] for w in enriched_workers)
    )


def send_sms_message(mobile, message, sms_token):
    clean_mobile = "".join(ch for ch in str(mobile) if ch.isdigit())
    if len(clean_mobile) != 10:
        print(f"[SMS ERROR] Invalid 10-digit mobile: {mobile}")
        return False, "Invalid 10-digit mobile number"

    url = PHONE_SMS_URL.strip()
    token = sms_token.strip()

    if not url or not token:
        print(f"\n--- [TEST MODE - NO TOKEN] TO +91{clean_mobile} ---\n{message}\n--------------------------------")
        return True, "test_mode"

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
        flash("Add your Traccar SMS Token in Settings before sending SMS.", "error")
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

    trolley_mode = get_trolley_mode(conn, gid, selected_date, selected_trip)
    split = has_split_attendance(conn, gid, selected_date, selected_trip)
    try:
        selected_trolley = int(request.args.get('trolley', 1)) if split else 0
    except (ValueError, TypeError):
        selected_trolley = 1 if split else 0
    if split and selected_trolley not in (1, 2):
        selected_trolley = 1

    worker_list = conn.execute("""
        SELECT w.id, w.english_name, w.kannada_name, w.mobile,
               a.id AS attendance_id, COALESCE(a.morning, 0) AS morning,
               COALESCE(a.loading, 0) AS loading, COALESCE(a.afternoon, 0) AS afternoon,
               COALESCE(a.sessions, 0) AS sessions
        FROM workers w
        LEFT JOIN attendance_units a ON w.id = a.worker_id AND a.work_date = ? AND a.trip_no = ? AND a.trolley_no = ?
        WHERE w.gang_id = ? AND w.is_active = 1
        ORDER BY w.id DESC
    """, (selected_date, selected_trip, selected_trolley, gid)).fetchall()
    conn.close()
    return render_template(
        "attendance.html",
        workers=worker_list,
        selected_date=selected_date,
        trip_count=trip_count,
        selected_trip=selected_trip,
        trolley_mode=trolley_mode, split_attendance=split, selected_trolley=selected_trolley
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
    removing_split = conn.execute("SELECT 1 FROM trip_trolleys WHERE gang_id=? AND work_date=? AND trip_no>? AND split_attendance=1 LIMIT 1", (gid,work_date,trip_count)).fetchone()
    if removing_split and conn.execute("""
        SELECT 1 FROM paid_work_dates p JOIN workers w ON w.id=p.worker_id
        WHERE w.gang_id=? AND p.work_date=? LIMIT 1
    """, (gid,work_date)).fetchone():
        conn.close()
        return jsonify({'error': 'Undo confirmed payments before removing separate trolley trips.'}), 409
    conn.execute("""
        DELETE FROM attendance
        WHERE work_date = ? AND trip_no > ?
          AND worker_id IN (SELECT id FROM workers WHERE gang_id = ?)
    """, (work_date, trip_count, gid))
    conn.execute("""
        DELETE FROM trolley_attendance WHERE work_date = ? AND trip_no > ?
        AND worker_id IN (SELECT id FROM workers WHERE gang_id = ?)
    """, (work_date, trip_count, gid))
    conn.execute("DELETE FROM tonnage WHERE gang_id = ? AND work_date = ? AND trip_no > ?", (gid, work_date, trip_count))
    conn.execute("DELETE FROM tonnage_trolleys WHERE gang_id = ? AND work_date = ? AND trip_no > ?", (gid, work_date, trip_count))
    conn.execute("DELETE FROM trip_trolleys WHERE gang_id = ? AND work_date = ? AND trip_no > ?", (gid, work_date, trip_count))
    conn.execute("""
        INSERT INTO daily_trips (gang_id, work_date, trip_count) VALUES (?, ?, ?)
        ON CONFLICT(gang_id, work_date) DO UPDATE SET trip_count = excluded.trip_count
    """, (gid, work_date, trip_count))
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
    if trip_no > get_trip_count(conn, gid, work_date):
        conn.close()
        return jsonify({'error': 'This trip is not enabled'}), 400
    old_mode = get_trolley_mode(conn, gid, work_date, trip_no)
    split = has_split_attendance(conn, gid, work_date, trip_no)
    if (owner_mode != old_mode or (owner_mode == 'different' and not split)) and conn.execute("""
        SELECT 1 FROM paid_work_dates p JOIN workers w ON w.id = p.worker_id
        WHERE w.gang_id = ? AND p.work_date = ? LIMIT 1
    """, (gid, work_date)).fetchone():
        conn.close()
        return jsonify({'error': 'Undo confirmed payments for this date before changing trolley mode.'}), 409
    if owner_mode == 'same' and (split or old_mode == 'different'):
        has_split_rows = conn.execute("""
            SELECT 1 FROM trolley_attendance a JOIN workers w ON w.id=a.worker_id
            WHERE w.gang_id=? AND a.work_date=? AND a.trip_no=? LIMIT 1
        """, (gid, work_date, trip_no)).fetchone()
        second_weight = conn.execute("SELECT 1 FROM tonnage_trolleys WHERE gang_id=? AND work_date=? AND trip_no=? AND trolley_no=2 AND total_tons>0", (gid, work_date, trip_no)).fetchone()
        if has_split_rows or second_weight:
            conn.close()
            return jsonify({'error': 'Separate attendance or Trolley 2 tonnage exists. Mode was not changed to avoid losing records.'}), 409
    if owner_mode == 'different' and not split:
        legacy = conn.execute("""
            SELECT 1 FROM attendance a JOIN workers w ON w.id=a.worker_id
            WHERE w.gang_id=? AND a.work_date=? AND a.trip_no=? LIMIT 1
        """, (gid, work_date, trip_no)).fetchone()
        if legacy and not data.get('confirm_split'):
            conn.close()
            return jsonify({'error': 'Combined attendance exists.', 'confirm_split': True}), 409
        # Preserve source combined rows; explicitly copy to Trolley 1.
        conn.execute("""
            INSERT OR IGNORE INTO trolley_attendance (worker_id, work_date, trip_no, trolley_no, morning, loading, afternoon, sessions)
            SELECT a.worker_id, a.work_date, a.trip_no, 1, a.morning, a.loading, a.afternoon, a.sessions
            FROM attendance a JOIN workers w ON w.id=a.worker_id WHERE w.gang_id=? AND a.work_date=? AND a.trip_no=?
        """, (gid, work_date, trip_no))
        # Older combined tonnage may exist without a corresponding trolley record.
        conn.execute("""
            INSERT OR IGNORE INTO tonnage_trolleys (gang_id,work_date,trip_no,trolley_no,owner_name,tons,kg,total_tons,rate_per_ton,commission,tonnage_amount,total_amount)
            SELECT gang_id,work_date,trip_no,1,'',tons,kg,total_tons,rate_per_ton,commission,tonnage_amount,total_amount
            FROM tonnage WHERE gang_id=? AND work_date=? AND trip_no=?
              AND NOT EXISTS (SELECT 1 FROM tonnage_trolleys WHERE gang_id=? AND work_date=? AND trip_no=?)
        """, (gid,work_date,trip_no,gid,work_date,trip_no))
    conn.execute("""
        INSERT INTO trip_trolleys (gang_id, work_date, trip_no, owner_mode, split_attendance)
        VALUES (?, ?, ?, ?, ?) ON CONFLICT(gang_id, work_date, trip_no) DO UPDATE SET
        owner_mode=excluded.owner_mode, split_attendance=excluded.split_attendance
    """, (gid, work_date, trip_no, owner_mode, 1 if owner_mode == 'different' else 0))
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

    split = has_split_attendance(conn, gid, work_date, trip_no)
    try:
        trolley_no = int(data.get('trolley_no', 0))
    except (ValueError, TypeError):
        conn.close()
        return jsonify({'error': 'Invalid trolley number'}), 400
    if (split and trolley_no not in (1, 2)) or (not split and trolley_no != 0):
        conn.close()
        return jsonify({'error': 'Reload attendance and choose the correct trolley'}), 400
    morning, loading, afternoon = (1 if data.get('morning') else 0), (1 if data.get('loading') else 0), (1 if data.get('afternoon') else 0)
    sessions = calculate_sessions(morning, loading, afternoon)

    if not conn.execute("SELECT id FROM workers WHERE id = ? AND gang_id = ? AND is_active = 1", (worker_id, gid)).fetchone():
        conn.close()
        return jsonify({'error': 'Worker not found'}), 404

    if split and conn.execute("SELECT 1 FROM paid_work_dates WHERE worker_id=? AND work_date=?", (worker_id, work_date)).fetchone():
        conn.close()
        return jsonify({'error': 'Undo confirmed payment before changing attendance'}), 409

    if split:
        conn.execute("""
            INSERT INTO trolley_attendance (worker_id, work_date, trip_no, trolley_no, morning, loading, afternoon, sessions)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(worker_id, work_date, trip_no, trolley_no) DO UPDATE SET
                morning=excluded.morning, loading=excluded.loading, afternoon=excluded.afternoon,
                sessions=excluded.sessions, saved_at=CURRENT_TIMESTAMP
        """, (worker_id, work_date, trip_no, trolley_no, morning, loading, afternoon, sessions))
    else:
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

    # Fetch owner name(s) from the most recent date before selected_date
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

    # Fetch recent unique owner names for typing autocomplete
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

    split_attendance = has_split_attendance(conn, gid, selected_date, selected_trip)
    conn.close()
    active = trolleys[selected_trolley]
    trip_total_tons = round(trolleys[1]["total_tons"] + (trolleys[2]["total_tons"] if is_split else 0.0), 4)
    trip_total_amount = round(trolleys[1]["total_amount"] + (trolleys[2]["total_amount"] if is_split else 0.0), 2)
    trip_calc = per_trip_info.get(selected_trip, {"trip_sessions": 0, "per_session": 0})

    unit_calc = trip_calc.get("units", {}).get(selected_trolley if split_attendance else 0, trip_calc)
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
        trip_sessions=unit_calc["trip_sessions"],
        trip_total_sessions=trip_calc["trip_sessions"],
        missing_trolley_tonnage=any(u["trip_sessions"] > 0 and not u["has_tonnage"] for u in trip_calc.get("units", {}).values()) if split_attendance else False,
        per_session=unit_calc["per_session"], split_attendance=split_attendance,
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
    actual_split = get_trolley_mode(conn, gid, work_date, trip_no) == "different"
    if is_split != actual_split or trip_no > get_trip_count(conn, gid, work_date):
        conn.close()
        return jsonify({'error': 'Trip or trolley mode changed. Reload the page.'}), 409
    split_attendance = has_split_attendance(conn, gid, work_date, trip_no)
    if split_attendance and conn.execute("""
        SELECT 1 FROM paid_work_dates p JOIN workers w ON w.id=p.worker_id
        WHERE w.gang_id=? AND p.work_date=? LIMIT 1
    """, (gid, work_date)).fetchone():
        conn.close()
        return jsonify({'error': 'Undo confirmed payment before changing split trolley tonnage.'}), 409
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
    tonnage_amount = round(total_tons * rate_per_ton, 2)
    total_amount = round(tonnage_amount + commission, 2) if total_tons > 0 else 0.0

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
    trip_ton_amt = round(float(agg["sum_ton_amt"] or 0), 2)
    trip_comm = round(float(agg["sum_comm"] or 0), 2)
    trip_total_amt = round(float(agg["sum_total_amt"] or 0), 2)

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
    unit_calc = t_calc.get("units", {}).get(trolley_no if split_attendance else 0, t_calc)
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
        'trip_sessions': unit_calc["trip_sessions"],
        'trip_total_sessions': t_calc["trip_sessions"],
        'missing_trolley_tonnage': any(u["trip_sessions"] > 0 and not u["has_tonnage"] for u in t_calc.get("units", {}).values()) if split_attendance else False,
        'per_session': unit_calc["per_session"]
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
        for tbl in ("paid_work_dates", "trip_payments", "hecchad_amounts", "baki_amounts", "worker_needs", "middle_taken", "advances", "trolley_attendance", "attendance"):
            conn.execute(f"DELETE FROM {tbl} WHERE worker_id = ?", (worker_id,))
        conn.execute("DELETE FROM workers WHERE id = ? AND gang_id = ?", (worker_id, gid))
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

    # 1. Verify selected workers belong to this gang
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

    # 2. Delete linked rows from any table that has a worker_id column
    tables = conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name != 'workers'"
    ).fetchall()
    for t in tables:
        tname = t["name"]
        cols = [c["name"] for c in conn.execute(f"PRAGMA table_info({tname})").fetchall()]
        if "worker_id" in cols:
            conn.execute(f"DELETE FROM {tname} WHERE worker_id IN ({v_placeholders})", valid_ids)

    # 3. Delete the workers
    conn.execute(
        f"DELETE FROM workers WHERE id IN ({v_placeholders}) AND gang_id = ?",
        (*valid_ids, gid),
    )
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

    # Convert previous words first (if user typed multiple words)
    for w in words[:-1]:
        low = w.lower()
        if low in CUSTOM_KANNADA_MAP:
            prefix_words.append(CUSTOM_KANNADA_MAP[low])
        else:
            try:
                prefix_words.append(fetch_google_kannada(w, num=1)[0])
            except Exception:
                prefix_words.append(w)

    # Get top 3 unique Kannada suggestions for the last word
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