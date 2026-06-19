#!/usr/bin/env python3
"""Scholar v4 — Multi-tenant scholarship tracker with family onboarding and scholarly discovery cron."""

import sqlite3, os, json, secrets, hashlib, requests, re, threading, time
from datetime import datetime, timedelta
from functools import wraps
from flask import Flask, request, jsonify, g, render_template, redirect, session, url_for

DB_PATH = os.environ.get("DB_PATH", "/data/scholarships.db")
APP_SECRET = "scholar-v4-secret"
OLLAMA_URL = os.environ.get("OLLAMA_URL", "http://10.100.2.41:11434")
OLLAMA_MODEL = os.environ.get("OLLAMA_MODEL", "llama3.1:8b")
CRON_INTERVAL = int(os.environ.get("CRON_INTERVAL", "3600"))  # seconds between discovery runs

# Persistent secret key
SECRET_KEY_FILE = "/data/.secret_key"

def get_secret_key():
    if os.path.exists(SECRET_KEY_FILE):
        with open(SECRET_KEY_FILE) as f:
            return f.read().strip()
    key = secrets.token_hex(32)
    with open(SECRET_KEY_FILE, "w") as f:
        f.write(key)
    return key

app = Flask(__name__)
app.secret_key = get_secret_key()

def hash_pw(pw):
    return hashlib.sha256((pw + APP_SECRET).encode()).hexdigest()

# --- Profile sections (shared schema) ---
PROFILE_SECTIONS = [
    {"name":"Student Info","fields":[
        {"key":"student_name","label":"Student Full Name","type":"text","required":True},
        {"key":"college","label":"College / University","type":"text","hint":"Where accepted or applying","required":True},
        {"key":"intended_major","label":"Intended Major","type":"text","required":True},
        {"key":"intended_minor","label":"Minor","type":"text"},
        {"key":"study_goals","label":"Study / Career Goals","type":"text_area","hint":"What does the student want to study or do?"},
        {"key":"grad_year","label":"Graduation Year","type":"text"},
    ]},
    {"name":"Personal","fields":[
        {"key":"email","label":"Personal Email","type":"text"},
        {"key":"alias_email","label":"Alias Email for Apps","type":"text","hint":"Create a dedicated email (e.g. james.scholarships@gmail.com). Keeps your personal inbox clean and avoids spam."},
        {"key":"phone","label":"Phone","type":"text"},
        {"key":"dob","label":"Date of Birth","type":"text"},{"key":"address","label":"Address","type":"text"},
        {"key":"city","label":"City","type":"text"},{"key":"state","label":"State","type":"text"},
        {"key":"zip","label":"ZIP","type":"text"},{"key":"county","label":"County","type":"text"},
        {"key":"high_school","label":"High School","type":"text"},
    ]},
    {"name":"Demographics","fields":[
        {"key":"first_gen","label":"First Gen College","type":"bool"},
        {"key":"military_family","label":"Military Family","type":"bool"},
        {"key":"ethnic_background","label":"Ethnic Background","type":"text"},
        {"key":"cultural_heritage","label":"Cultural Heritage","type":"text"},
        {"key":"religious_affiliation","label":"Religious Affiliation","type":"text"},
        {"key":"lgbtq","label":"LGBTQ+","type":"bool"},{"key":"disability","label":"Disability","type":"bool"},
        {"key":"single_parent","label":"Single Parent","type":"bool"},
    ]},
    {"name":"Academics","fields":[
        {"key":"gpa_weighted","label":"GPA Weighted","type":"num"},{"key":"gpa_unweighted","label":"GPA Unweighted","type":"num"},
        {"key":"class_rank","label":"Class Rank","type":"text"},{"key":"sat","label":"SAT","type":"num"},
        {"key":"act","label":"ACT","type":"num"},{"key":"ap_classes","label":"AP Classes","type":"text"},
        {"key":"honors_classes","label":"Honors / Awards","type":"text"},
    ]},
    {"name":"Activities","fields":[
        {"key":"sports","label":"Sports","type":"text"},{"key":"clubs","label":"Clubs","type":"text"},
        {"key":"leadership_roles","label":"Leadership","type":"text"},{"key":"volunteer_work","label":"Volunteer Work","type":"text"},
        {"key":"volunteer_hours","label":"Volunteer Hours","type":"num"},{"key":"work_experience","label":"Work Experience","type":"text"},
        {"key":"hobbies_interests","label":"Hobbies","type":"text"},
    ]},
    {"name":"Financial","fields":[
        {"key":"household_income","label":"Household Income","type":"text"},
        {"key":"fafsa_completed","label":"FAFSA Done","type":"bool"},{"key":"sai","label":"SAI","type":"num"},
        {"key":"has_529","label":"529 Plan","type":"bool"},{"key":"pell_eligible","label":"Pell Eligible","type":"bool"},
    ]},
    {"name":"Recommendations","fields":[
        {"key":"rec1_name","label":"Recommender 1 Name","type":"text"},{"key":"rec1_role","label":"Role","type":"text"},
        {"key":"rec1_email","label":"Email","type":"text"},{"key":"rec2_name","label":"Recommender 2 Name","type":"text"},
        {"key":"rec2_role","label":"Role","type":"text"},{"key":"rec2_email","label":"Email","type":"text"},
    ]},
]

ALL_FIELDS = [f["key"] for sec in PROFILE_SECTIONS for f in sec["fields"]]

CATEGORY_REQUIREMENTS = {
    "General": ["student_name","email","high_school","gpa_weighted","college","intended_major"],
    "NJ": ["state","county","high_school","gpa_weighted"],
    "Business": ["intended_major","gpa_weighted","leadership_roles","clubs"],
    "Communications": ["intended_minor","clubs"],
    "Demographic": ["ethnic_background","first_gen","military_family","household_income"],
    "QU-Specific": ["student_name","email","high_school","gpa_weighted"],
}

SCHOLARSHIP_REQUIREMENTS = {
    "1": {"required":["student_name","email"],"nice":[],"essay":False,"recs":0},
    "2": {"required":["state","high_school","gpa_weighted"],"nice":["county"],"essay":True,"recs":0},
    "3": {"required":["intended_major","gpa_weighted"],"nice":["leadership_roles","clubs"],"essay":True,"recs":1},
    "4": {"required":["intended_minor"],"nice":["clubs"],"essay":True,"recs":0},
    "5": {"required":["gpa_weighted","sat","leadership_roles","volunteer_work"],"nice":["rec1_name","rec2_name"],"essay":True,"recs":2},
}

# Default scholarships (shared seed data)
DEFAULT_SCHOLARSHIPS = [
    ("Scholarships360 $10K No-Essay","10000","1","General","Low","2026-06-30","https://scholarships360.org/scholarships/10-000-no-essay-scholarship/",0,0,"URGENT - June 30 deadline."),
    ("Citizens Bank Scholarship","15000","1","General","Low","Monthly","https://www.citizensbank.com/scholarship",0,0,"60-sec entry. Grand $15K, monthly $2.5K."),
    ("Earnest Scholarship Fund","5000","1","General","Low","TBD","https://www.earnest.com/student-loans/scholarship",0,0,"50 awards. No essay, no min GPA."),
    ("Bold.org No-Essay","Varies","1","General","Low","Rolling","https://bold.org/scholarships/",0,0,"Multiple opportunities"),
    ("NJBEST 529 Scholarship","6000","2","NJ","Medium","TBD","https://www.hesaa.org/Pages/njbestscholarship.aspx",1,0,"Up to $6K. NJBEST plan."),
    ("UNICO Foundation","Varies","2","NJ","Medium","TBD","https://unico.org/scholarships",1,0,"Italian descent + NJ"),
    ("National Business Association","25000","3","Business","High","TBD","https://nationalbusiness.org/scholarship/",1,2,"Up to $25K."),
    ("Jack Kent Cooke Foundation","55000","5","General","Very High","2026-11-01","https://www.jkcf.org/our-scholarships/",1,2,"Up to $55K/yr."),
    ("Coca-Cola Scholars","20000","5","General","High","2026-10-01","https://www.coca-colascholarsfoundation.org/",1,1,"~150 awards."),
    ("Dell Scholars","20000","5","Demographic","High","2026-12-01","https://www.dellscholars.org/",1,1,"$20K + laptop."),
    ("Horatio Alger Scholarship","25000","5","Demographic","High","2026-10-01","https://horatioalger.org/",1,1,"Financial need + adversity"),
    ("Elks Most Valuable Student","12500","5","General","Moderate","2026-11-01","https://www.elks.org/scholars/",1,1,"500 awards."),
]

# --- Auth ---
def family_required(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        if not session.get("family_id"):
            if request.path.startswith("/api/"):
                return jsonify({"error":"Unauthorized"}),401
            return redirect(url_for("login_page"))
        return f(*args, **kwargs)
    return decorated

def get_family_id():
    return session.get("family_id")

# --- Database ---
def get_db():
    if "db" not in g:
        g.db = sqlite3.connect(DB_PATH)
        g.db.row_factory = sqlite3.Row
        g.db.execute("PRAGMA journal_mode=WAL")
    return g.db

@app.teardown_appcontext
def close_db(exc):
    db = g.pop("db", None)
    if db: db.close()

def init_db():
    db = sqlite3.connect(DB_PATH)
    db.execute("""CREATE TABLE IF NOT EXISTS families (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        family_name TEXT NOT NULL,
        username TEXT UNIQUE NOT NULL,
        password_hash TEXT NOT NULL,
        onboarding_complete INTEGER DEFAULT 0,
        created_at TEXT DEFAULT (datetime('now')))""")

    db.execute("""CREATE TABLE IF NOT EXISTS scholarships (
        id INTEGER PRIMARY KEY AUTOINCREMENT, family_id INTEGER NOT NULL DEFAULT 1,
        name TEXT NOT NULL, amount TEXT DEFAULT '', tier TEXT DEFAULT '1',
        category TEXT DEFAULT 'General', status TEXT DEFAULT 'Not Started',
        effort TEXT DEFAULT 'Low', deadline TEXT DEFAULT '', url TEXT DEFAULT '',
        essay_required INTEGER DEFAULT 0, rec_letters INTEGER DEFAULT 0,
        award_date TEXT DEFAULT '', amount_awarded REAL DEFAULT 0,
        notes TEXT DEFAULT '', claimed_by TEXT DEFAULT '',
        created_at TEXT DEFAULT (datetime('now')), updated_at TEXT DEFAULT (datetime('now')))""")

    cols = ["id INTEGER PRIMARY KEY", "family_id INTEGER UNIQUE NOT NULL DEFAULT 1"]
    for f in ALL_FIELDS:
        cols.append(f"{f} TEXT DEFAULT ''")
    cols.append("updated_at TEXT DEFAULT (datetime('now'))")
    db.execute(f"CREATE TABLE IF NOT EXISTS profile ({', '.join(cols)})")

    # Migration: add family_id to scholarships if missing
    existing = {r[1] for r in db.execute("PRAGMA table_info(scholarships)")}
    if "family_id" not in existing:
        db.execute("ALTER TABLE scholarships ADD COLUMN family_id INTEGER NOT NULL DEFAULT 1")
    prof_cols = {r[1] for r in db.execute("PRAGMA table_info(profile)")}
    if "family_id" not in prof_cols:
        db.execute("ALTER TABLE profile ADD COLUMN family_id INTEGER NOT NULL DEFAULT 1")

    # Ensure Del Rey family exists (ignore if already there from partial migration)
    db.execute("INSERT OR IGNORE INTO families (family_name,username,password_hash,onboarding_complete) VALUES (?,?,?,?)",
               ("Del Rey", "delrey", hash_pw("GoBobcats!26"), 0))

    # Ensure profile row for family 1
    if not db.execute("SELECT 1 FROM profile WHERE family_id=1").fetchone():
        fields = ["family_id"] + ALL_FIELDS
        vals = ["1"] + [""]*len(ALL_FIELDS)
        db.execute(f"INSERT INTO profile ({','.join(fields)}) VALUES ({','.join(['?']*len(fields))})", vals)

    # Seed scholarships for family 1 if empty
    if db.execute("SELECT COUNT(*) FROM scholarships WHERE family_id=1").fetchone()[0] == 0:
        for s in DEFAULT_SCHOLARSHIPS:
            db.execute("INSERT INTO scholarships (family_id,name,amount,tier,category,effort,deadline,url,essay_required,rec_letters,notes) VALUES (1,?,?,?,?,?,?,?,?,?,?)",s)

    db.commit(); db.close()

# Initialize
if not os.path.exists(DB_PATH):
    init_db()
else:
    db = sqlite3.connect(DB_PATH)
    # Ensure tables exist
    db.execute("CREATE TABLE IF NOT EXISTS families (id INTEGER PRIMARY KEY AUTOINCREMENT, family_name TEXT NOT NULL, username TEXT UNIQUE NOT NULL, password_hash TEXT NOT NULL, onboarding_complete INTEGER DEFAULT 0, created_at TEXT DEFAULT (datetime('now')))")
    # Ensure family_id column exists
    for tbl in ["scholarships","profile"]:
        cols = {r[1] for r in db.execute(f"PRAGMA table_info({tbl})")}
        if "family_id" not in cols:
            db.execute(f"ALTER TABLE {tbl} ADD COLUMN family_id INTEGER NOT NULL DEFAULT 1")
    # Ensure Del Rey family
    db.execute("INSERT OR IGNORE INTO families (family_name,username,password_hash) VALUES (?,?,?)",
               ("Del Rey","delrey",hash_pw("GoBobcats!26")))
    # Ensure profile for family 1
    # Migrate: if profile table has 'id' column (v3), recreate as v4
    prof_cols = {r[1] for r in db.execute("PRAGMA table_info(profile)")}
    if "id" in prof_cols:
        # Old v3 table with CHECK constraint — backup and recreate
        try:
            db.execute("ALTER TABLE profile RENAME TO profile_old")
        except:
            pass  # already renamed
        cols = ["family_id INTEGER UNIQUE NOT NULL"]
        for f in ALL_FIELDS:
            cols.append(f"{f} TEXT DEFAULT ''")
        cols.append("updated_at TEXT DEFAULT (datetime('now'))")
        db.execute(f"CREATE TABLE IF NOT EXISTS profile ({', '.join(cols)})")
        # Copy old data
        try:
            old = db.execute("SELECT * FROM profile_old").fetchone()
            if old:
                old_dict = dict(old)
                vals = ["1"]
                for f in ALL_FIELDS:
                    vals.append(old_dict.get(f, "") if old_dict.get(f) else "")
                db.execute(f"INSERT OR IGNORE INTO profile (family_id,{','.join(ALL_FIELDS)}) VALUES ({','.join(['?']*len(vals))})", vals)
        except:
            pass
        try:
            db.execute("DROP TABLE profile_old")
        except:
            pass
    if not db.execute("SELECT 1 FROM profile WHERE family_id=1").fetchone():
        fields = ["family_id"] + ALL_FIELDS
        db.execute(f"INSERT INTO profile ({','.join(fields)}) VALUES ({','.join(['?']*len(fields))})", ["1"]+[""]*len(ALL_FIELDS))
    if db.execute("SELECT COUNT(*) FROM scholarships WHERE family_id=1").fetchone()[0]==0:
        for s in DEFAULT_SCHOLARSHIPS:
            db.execute("INSERT INTO scholarships (family_id,name,amount,tier,category,effort,deadline,url,essay_required,rec_letters,notes) VALUES (1,?,?,?,?,?,?,?,?,?,?)",s)
    db.commit(); db.close()

# --- Routes ---
@app.route("/login", methods=["GET","POST"])
def login_page():
    error = None
    if request.method == "POST":
        username = request.form.get("username","").strip().lower()
        password = request.form.get("password","")
        db = get_db()
        family = db.execute("SELECT * FROM families WHERE username=?",(username,)).fetchone()
        if family and family["password_hash"] == hash_pw(password):
            session["family_id"] = family["id"]
            session["family_name"] = family["family_name"]
            session["username"] = family["username"]
            if not family["onboarding_complete"]:
                return redirect(url_for("onboarding"))
            return redirect(request.args.get("next","/"))
        error = "Invalid username or password"
    return render_template("login.html", error=error)

@app.route("/register", methods=["GET","POST"])
def register():
    error = None
    if request.method == "POST":
        name = request.form.get("family_name","").strip()
        username = request.form.get("username","").strip().lower()
        password = request.form.get("password","")
        if not name or not username or not password:
            error = "All fields required"
        elif len(password) < 3:
            error = "Password too short"
        else:
            db = get_db()
            if db.execute("SELECT 1 FROM families WHERE username=?",(username,)).fetchone():
                error = "Username taken"
            else:
                db.execute("INSERT INTO families (family_name,username,password_hash) VALUES (?,?,?)",
                          (name, username, hash_pw(password)))
                fid = db.execute("SELECT last_insert_rowid()").fetchone()[0]
                # Create profile
                fields = ["family_id"] + ALL_FIELDS
                db.execute(f"INSERT INTO profile ({','.join(fields)}) VALUES ({','.join(['?']*len(fields))})", [str(fid)]+[""]*len(ALL_FIELDS))
                # Seed scholarships
                for s in DEFAULT_SCHOLARSHIPS:
                    db.execute("INSERT INTO scholarships (family_id,name,amount,tier,category,effort,deadline,url,essay_required,rec_letters,notes) VALUES (?,?,?,?,?,?,?,?,?,?,?)", (fid,)+s)
                db.commit()
                session["family_id"] = fid
                session["family_name"] = name
                session["username"] = username
                return redirect(url_for("onboarding"))
    return render_template("register.html", error=error)

@app.route("/onboarding", methods=["GET","POST"])
def onboarding():
    if not session.get("family_id"):
        return redirect(url_for("login_page"))
    fid = session["family_id"]
    db = get_db()
    family = db.execute("SELECT * FROM families WHERE id=?",(fid,)).fetchone()

    if family and family["onboarding_complete"]:
        return redirect("/")

    if request.method == "POST":
        data = request.get_json() if request.is_json else request.form
        updates = {}
        for k in ["student_name","college","intended_major","intended_minor","study_goals","state","grad_year"]:
            v = data.get(k,"").strip()
            if v: updates[k] = v
        if updates:
            sets = [f"{k}=?" for k in updates]
            db.execute(f"UPDATE profile SET {', '.join(sets)}, updated_at=datetime('now') WHERE family_id=?", list(updates.values())+[fid])
            db.execute("UPDATE families SET onboarding_complete=1 WHERE id=?",(fid,))
            db.commit()
        return jsonify({"ok":True})

    # Get current profile (might have defaults from registration)
    profile = dict(db.execute("SELECT * FROM profile WHERE family_id=?",(fid,)).fetchone() or {})
    return render_template("onboarding.html", family=dict(family), profile=profile)

@app.route("/logout")
def logout():
    session.clear()
    return redirect(url_for("login_page"))

@app.route("/")
@family_required
def index():
    fid = get_family_id()
    db = get_db()
    family = db.execute("SELECT * FROM families WHERE id=?",(fid,)).fetchone()
    if family and not family["onboarding_complete"]:
        return redirect(url_for("onboarding"))
    return render_template("index.html", family=dict(family))

# --- API (all scoped to family_id) ---
@app.route("/api/scholarships")
@family_required
def list_scholarships():
    fid = get_family_id(); db = get_db()
    tier = request.args.get("tier"); category = request.args.get("category")
    status = request.args.get("status"); search = request.args.get("search")
    q = "SELECT * FROM scholarships WHERE family_id=?"
    params = [fid]
    for k,v in [("tier",tier),("category",category),("status",status)]:
        if v: q += f" AND {k}=?"; params.append(v)
    if search:
        q += " AND (name LIKE ? OR notes LIKE ?)"; params.extend([f"%{search}%",f"%{search}%"])
    q += " ORDER BY tier ASC, name ASC"
    return jsonify([dict(r) for r in db.execute(q,params)])

@app.route("/api/scholarships/<int:sid>", methods=["PUT"])
@family_required
def update_scholarship(sid):
    fid = get_family_id(); db = get_db(); data = request.get_json()
    if not data: return jsonify({"error":"No data"}),400
    allowed = ["name","amount","tier","category","status","effort","deadline","url","essay_required","rec_letters","award_date","amount_awarded","notes","claimed_by"]
    sets = [f"{k}=?" for k in allowed if k in data]
    if not sets: return jsonify({"error":"No valid fields"}),400
    sets.append("updated_at=datetime('now')")
    params = [data[k] for k in allowed if k in data] + [sid, fid]
    db.execute(f"UPDATE scholarships SET {', '.join(sets)} WHERE id=? AND family_id=?",params); db.commit()
    return jsonify(dict(db.execute("SELECT * FROM scholarships WHERE id=? AND family_id=?",(sid,fid)).fetchone()))

@app.route("/api/scholarships", methods=["POST"])
@family_required
def create_scholarship():
    fid = get_family_id(); db = get_db(); data = request.get_json()
    if not data or "name" not in data: return jsonify({"error":"Name required"}),400
    db.execute("INSERT INTO scholarships (family_id,name,amount,tier,category,status,effort,deadline,url,essay_required,rec_letters,notes) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
        (fid,data["name"],data.get("amount",""),data.get("tier","1"),data.get("category","General"),data.get("status","Not Started"),data.get("effort","Low"),data.get("deadline",""),data.get("url",""),data.get("essay_required",0),data.get("rec_letters",0),data.get("notes","")))
    db.commit()
    sid = db.execute("SELECT last_insert_rowid()").fetchone()[0]
    return jsonify(dict(db.execute("SELECT * FROM scholarships WHERE id=?",(sid,)).fetchone())),201

@app.route("/api/scholarships/<int:sid>", methods=["DELETE"])
@family_required
def delete_scholarship(sid):
    fid = get_family_id(); db = get_db()
    db.execute("DELETE FROM scholarships WHERE id=? AND family_id=?",(sid,fid)); db.commit()
    return jsonify({"ok":True})

@app.route("/api/stats")
@family_required
def stats():
    fid = get_family_id(); db = get_db()
    total = db.execute("SELECT COUNT(*) FROM scholarships WHERE family_id=?",(fid,)).fetchone()[0]
    by_status = {r["status"]:r["n"] for r in db.execute("SELECT status, COUNT(*) n FROM scholarships WHERE family_id=? GROUP BY status",(fid,))}
    by_tier = {r["tier"]:r["n"] for r in db.execute("SELECT tier, COUNT(*) n FROM scholarships WHERE family_id=? GROUP BY tier",(fid,))}
    won = db.execute("SELECT COUNT(*) FROM scholarships WHERE family_id=? AND status LIKE '%Won%'",(fid,)).fetchone()[0]
    submitted = db.execute("SELECT COUNT(*) FROM scholarships WHERE family_id=? AND status IN ('Submitted','Won 🏆')",(fid,)).fetchone()[0]
    total_val = sum(int(r["amount"]) for r in db.execute("SELECT amount FROM scholarships WHERE family_id=?",(fid,)) if r["amount"].replace(",","").isdigit())
    urgent = 0
    for r in db.execute("SELECT deadline FROM scholarships WHERE family_id=? AND status='Not Started'",(fid,)):
        try:
            if (datetime.strptime(r["deadline"],"%Y-%m-%d")-datetime.now()).days < 14: urgent += 1
        except: pass
    return jsonify({"total":total,"by_status":by_status,"by_tier":by_tier,"won":won,"submitted":submitted,"potential_value":total_val,"urgent":urgent})

@app.route("/api/profile", methods=["GET","PUT"])
@family_required
def profile_api():
    fid = get_family_id(); db = get_db()
    if request.method == "GET":
        row = db.execute("SELECT * FROM profile WHERE family_id=?",(fid,)).fetchone()
        data = dict(row) if row else {}
        filled = sum(1 for k,v in data.items() if v and str(v) not in ("0","","None","0.0") and k not in ("id","family_id","updated_at"))
        data["_completeness"] = {"score":min(100,round(filled/max(1,len(ALL_FIELDS))*100)),"filled":filled,"total":len(ALL_FIELDS)}
        return jsonify(data)
    data = request.get_json()
    if not data: return jsonify({"error":"No data"}),400
    allowed = set(ALL_FIELDS)
    updates = {k:v for k,v in data.items() if k in allowed}
    if not updates: return jsonify({"error":"No valid fields"}),400
    sets = [f"{k}=?" for k in updates]; sets.append("updated_at=datetime('now')")
    db.execute(f"UPDATE profile SET {', '.join(sets)} WHERE family_id=?", list(updates.values())+[fid]); db.commit()
    return jsonify(dict(db.execute("SELECT * FROM profile WHERE family_id=?",(fid,)).fetchone()))

@app.route("/api/profile-schema")
def profile_schema():
    return jsonify({"sections":PROFILE_SECTIONS,"category_requirements":CATEGORY_REQUIREMENTS,"tier_requirements":SCHOLARSHIP_REQUIREMENTS})

@app.route("/api/scholarship-readiness")
@family_required
def scholarship_readiness():
    fid = get_family_id(); db = get_db()
    profile = dict(db.execute("SELECT * FROM profile WHERE family_id=?",(fid,)).fetchone() or {})
    filled = {k for k,v in profile.items() if v and str(v) not in ("0","","None","0.0")}
    scholarships = [dict(r) for r in db.execute("SELECT * FROM scholarships WHERE family_id=? ORDER BY tier, name",(fid,))]
    result = []
    for s in scholarships:
        tier_req = SCHOLARSHIP_REQUIREMENTS.get(s["tier"],{})
        cat_req = CATEGORY_REQUIREMENTS.get(s["category"],[])
        required = list(set(tier_req.get("required",[])+cat_req))
        missing = [f for f in required if f not in filled]
        ready = len(missing)==0
        result.append({"id":s["id"],"name":s["name"],"ready":ready,"missing_required":missing,"has_essay":tier_req.get("essay",False),"needs_recs":tier_req.get("recs",0),"total_gaps":len(missing)+(1 if tier_req.get("essay") else 0)})
    return jsonify(result)

# --- Cron: Scholarship Discovery ---
_last_discovery = None

@app.route("/api/cron/discover", methods=["POST"])
def cron_discover():
    """Search for new scholarships and add them for all families."""
    global _last_discovery
    now = datetime.now()
    if _last_discovery and (now - _last_discovery).seconds < 300:
        return jsonify({"status":"skipped","reason":"too soon"})

    db = get_db()
    families = db.execute("SELECT id, family_name FROM families").fetchall()
    added = 0

    # Search scholarship aggregators for new opportunities
    search_queries = [
        "new scholarships 2026 high school seniors",
        "college scholarships June 2026 deadline",
        "easy no essay scholarships 2026",
    ]

    for family in families:
        # Check profile for personalization
        profile = dict(db.execute("SELECT * FROM profile WHERE family_id=?",(family["id"],)).fetchone() or {})
        state = profile.get("state","")
        major = profile.get("intended_major","")

        # Add targeted searches based on profile
        if state:
            search_queries.append(f"{state} scholarships high school seniors 2026")
        if major:
            search_queries.append(f"{major} major scholarships 2026")

        # Check for existing scholarship names to avoid duplicates
        existing_names = {r[0].lower() for r in db.execute("SELECT LOWER(name) FROM scholarships WHERE family_id=?",(family["id"],))}

        for query in search_queries[:3]:  # limit per family
            try:
                resp = requests.get(f"https://scholarships360.org/scholarships/?search={requests.utils.quote(query)}",
                                   headers={"User-Agent":"ScholarBot/1.0"}, timeout=10)
                # Simple extraction: look for scholarship names in the page
                # This is best-effort — real implementation would use a proper API
                found = re.findall(r'<h[23][^>]*>([^<]+(?:Scholarship|Award|Grant|Fellowship)[^<]*)</h[23]>', resp.text, re.IGNORECASE)
                for name in found[:3]:
                    name = name.strip()
                    if name.lower() not in existing_names and len(name) > 10:
                        db.execute("INSERT INTO scholarships (family_id,name,amount,tier,category,status,effort,deadline,notes) VALUES (?,?,?,?,?,?,?,?,?)",
                                   (family["id"], name, "Varies", "1", "General", "Not Started", "Low", "TBD", f"Auto-discovered: {query}"))
                        added += 1
            except:
                pass  # best effort

    db.commit()
    _last_discovery = now
    return jsonify({"status":"ok","added":added,"families":len(families),"time":now.isoformat()})

@app.route("/api/cron/status")
@family_required
def cron_status():
    return jsonify({"last_run": _last_discovery.isoformat() if _last_discovery else None, "interval_seconds": CRON_INTERVAL})

@app.route("/health")
def health():
    return jsonify({"status":"ok","families":get_db().execute("SELECT COUNT(*) FROM families").fetchone()[0]})

if __name__ == "__main__":
    if not os.path.exists(DB_PATH): init_db()
    app.run(host="0.0.0.0", port=8000, debug=False)
