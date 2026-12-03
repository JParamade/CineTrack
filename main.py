import sqlite3
import json
from typing import Optional, List
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
from pydantic import BaseModel
import httpx
from collections import defaultdict
from datetime import datetime
import os
import sys
import asyncio
import threading
import time
import signal
from pathlib import Path

app = FastAPI(title="CineTrack Media Vault API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "*",
        "tauri://localhost",
        "https://tauri.localhost",
        "http://tauri.localhost",
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

if getattr(sys, 'frozen', False):
    BASE_DIR = Path(sys._MEIPASS)
else:
    BASE_DIR = Path(__file__).resolve().parent

DATA_DIR = Path.home() / ".cinetrack"
DATA_DIR.mkdir(parents=True, exist_ok=True)
DB_FILE = str(DATA_DIR / "watchlist.db")
CONFIG_FILE = DATA_DIR / "config.json"


def _parse_env_file(env_path: Path) -> Optional[str]:
    if not env_path.exists():
        return None
    try:
        for line in env_path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            if k.strip() == "TMDB_API_KEY":
                val = v.strip().strip('"').strip("'")
                if val:
                    return val
    except Exception:
        pass
    return None


def load_tmdb_api_key() -> str:
    # 1. OS Environment variable
    env_val = os.getenv("TMDB_API_KEY", "").strip()
    if env_val:
        return env_val

    # 2. Local .env file (working dir, BASE_DIR, or DATA_DIR)
    for candidate in [Path.cwd() / ".env", BASE_DIR / ".env", DATA_DIR / ".env"]:
        parsed = _parse_env_file(candidate)
        if parsed:
            return parsed

    # 3. Persistent user config (~/.cinetrack/config.json)
    if CONFIG_FILE.exists():
        try:
            cfg = json.loads(CONFIG_FILE.read_text(encoding="utf-8"))
            key = str(cfg.get("tmdb_api_key", "")).strip()
            if key:
                return key
        except Exception:
            pass

    return ""


def save_tmdb_api_key(new_key: str):
    global TMDB_API_KEY
    cleaned = new_key.strip()
    TMDB_API_KEY = cleaned
    cfg = {}
    if CONFIG_FILE.exists():
        try:
            cfg = json.loads(CONFIG_FILE.read_text(encoding="utf-8"))
        except Exception:
            cfg = {}
    cfg["tmdb_api_key"] = cleaned
    CONFIG_FILE.write_text(json.dumps(cfg, indent=2), encoding="utf-8")


TMDB_API_KEY = load_tmdb_api_key()
TMDB_IMAGE_BASE = "https://image.tmdb.org/t/p/w500"
TMDB_BACKDROP_BASE = "https://image.tmdb.org/t/p/w1280"

# Standard TMDb Genre Mapping
TMDB_GENRES = {
    28: "Action", 12: "Adventure", 16: "Animation", 35: "Comedy", 80: "Crime",
    99: "Documentary", 18: "Drama", 10751: "Family", 14: "Fantasy", 36: "History",
    27: "Horror", 10402: "Music", 9648: "Mystery", 10749: "Romance", 878: "Sci-Fi",
    10770: "TV Movie", 53: "Thriller", 10752: "War", 37: "Western",
    10759: "Action & Adventure", 10762: "Kids", 10763: "News", 10764: "Reality",
    10765: "Sci-Fi & Fantasy", 10766: "Soap", 10767: "Talk", 10768: "War & Politics"
}


def resolve_cinetrack_type(tmdb_media_type: str, genre_ids: List[int]) -> str:
    """Classifies items with TMDb genre 99 as 'documentary' instead of 'movie'."""
    if 99 in (genre_ids or []):
        return "documentary"
    return "movie" if tmdb_media_type == "movie" else "tv_series"


def get_db():
    conn = sqlite3.connect(DB_FILE)
    conn.execute("PRAGMA foreign_keys = ON")
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS media_items (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                title TEXT NOT NULL,
                type TEXT NOT NULL,
                tmdb_id INTEGER,
                release_year INTEGER,
                poster_url TEXT,
                backdrop_url TEXT,
                overview TEXT,
                genres TEXT,
                total_seasons INTEGER,
                collection_id INTEGER,
                collection_name TEXT,
                status TEXT DEFAULT 'plan_to_watch'
            )
        """)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS watch_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                media_id INTEGER NOT NULL,
                season_number INTEGER,
                episode_number INTEGER,
                episode_title TEXT,
                watched_at DATE DEFAULT CURRENT_DATE,
                platform TEXT,
                language TEXT,
                watched_with TEXT,
                context TEXT,
                rating INTEGER,
                notes TEXT,
                FOREIGN KEY (media_id) REFERENCES media_items (id) ON DELETE CASCADE
            )
        """)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS bundles (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL,
                description TEXT,
                backdrop_url TEXT
            )
        """)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS bundle_items (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                bundle_id INTEGER NOT NULL,
                tmdb_id INTEGER,
                media_type TEXT NOT NULL,
                title TEXT NOT NULL,
                poster_url TEXT,
                release_year INTEGER,
                sort_order INTEGER DEFAULT 0,
                is_optional INTEGER DEFAULT 0,
                FOREIGN KEY (bundle_id) REFERENCES bundles (id) ON DELETE CASCADE
            )
        """)

        # Migrations for existing databases
        for table, col, col_type in [
            ("watch_logs", "episode_title", "TEXT"),
            ("watch_logs", "language", "TEXT"),
            ("watch_logs", "watched_with", "TEXT"),
            ("watch_logs", "context", "TEXT"),
            ("media_items", "tmdb_id", "INTEGER"),
            ("media_items", "backdrop_url", "TEXT"),
            ("media_items", "genres", "TEXT"),
            ("media_items", "collection_id", "INTEGER"),
            ("media_items", "collection_name", "TEXT"),
            ("bundle_items", "is_optional", "INTEGER DEFAULT 0")
        ]:
            try:
                cursor.execute(f"ALTER TABLE {table} ADD COLUMN {col} {col_type}")
            except sqlite3.OperationalError:
                pass

        # Auto-reclassify existing movies that have Documentary in their genres
        cursor.execute("""
            UPDATE media_items
            SET type = 'documentary'
            WHERE type = 'movie'
              AND genres IS NOT NULL
              AND LOWER(genres) LIKE '%documentary%'
        """)

        # Sync bundle_items media_type with reclassified media_items
        cursor.execute("""
            UPDATE bundle_items
            SET media_type = 'documentary'
            WHERE media_type = 'movie'
              AND tmdb_id IN (
                  SELECT tmdb_id FROM media_items
                  WHERE type = 'documentary' AND tmdb_id IS NOT NULL
              )
        """)
        conn.commit()


init_db()


# ----------------- BACKGROUND METADATA & COLLECTION BACKFILL -----------------
async def auto_backfill_missing_metadata():
    """Runs silently in the background at startup to enrich records with missing genres, backdrops, or TMDb collections."""
    await asyncio.sleep(2)
    if not TMDB_API_KEY:
        return
    try:
        with get_db() as conn:
            cursor = conn.cursor()
            rows = cursor.execute("""
                SELECT id, tmdb_id, type, genres, backdrop_url, collection_id FROM media_items 
                WHERE tmdb_id IS NOT NULL AND (
                    genres IS NULL OR 
                    backdrop_url IS NULL OR 
                    (type = 'movie' AND collection_id IS NULL)
                )
            """).fetchall()

        if rows:
            async with httpx.AsyncClient() as client:
                for r in rows:
                    endpoint = "tv" if r["type"] == "tv_series" else "movie"
                    try:
                        resp = await client.get(
                            f"https://api.themoviedb.org/3/{endpoint}/{r['tmdb_id']}",
                            params={"api_key": TMDB_API_KEY},
                            timeout=5.0
                        )
                        if resp.status_code == 200:
                            data = resp.json()
                            genre_objs = data.get("genres", [])
                            genres = ", ".join([g["name"] for g in genre_objs])
                            genre_ids = [g["id"] for g in genre_objs]
                            resolved_type = "documentary" if 99 in genre_ids else r["type"]

                            backdrop_path = data.get("backdrop_path")
                            backdrop_url = f"{TMDB_BACKDROP_BASE}{backdrop_path}" if backdrop_path else None

                            collection = data.get("belongs_to_collection") if endpoint == "movie" else None
                            col_id = collection.get("id") if collection else -1
                            col_name = collection.get("name") if collection else None

                            with get_db() as conn:
                                c = conn.cursor()
                                c.execute("""
                                    UPDATE media_items 
                                    SET type = ?,
                                        genres = COALESCE(genres, ?), 
                                        backdrop_url = COALESCE(backdrop_url, ?),
                                        collection_id = COALESCE(collection_id, ?),
                                        collection_name = COALESCE(collection_name, ?)
                                    WHERE id = ?
                                """, (resolved_type, genres, backdrop_url, col_id, col_name, r["id"]))
                                if resolved_type == "documentary":
                                    c.execute(
                                        "UPDATE bundle_items SET media_type = 'documentary' WHERE tmdb_id = ?",
                                        (r["tmdb_id"],)
                                    )
                                conn.commit()
                        await asyncio.sleep(0.3)
                    except Exception:
                        pass

        with get_db() as conn:
            cursor = conn.cursor()
            bundle_rows = cursor.execute("""
                SELECT DISTINCT tmdb_id FROM bundle_items
                WHERE media_type = 'movie' AND tmdb_id IS NOT NULL
            """).fetchall()

        if bundle_rows:
            async with httpx.AsyncClient() as client:
                for br in bundle_rows:
                    tid = br["tmdb_id"]
                    try:
                        resp = await client.get(
                            f"https://api.themoviedb.org/3/movie/{tid}",
                            params={"api_key": TMDB_API_KEY},
                            timeout=5.0
                        )
                        if resp.status_code == 200:
                            g_ids = [g["id"] for g in resp.json().get("genres", [])]
                            if 99 in g_ids:
                                with get_db() as conn:
                                    conn.execute(
                                        "UPDATE bundle_items SET media_type = 'documentary' WHERE tmdb_id = ?",
                                        (tid,)
                                    )
                                    conn.commit()
                        await asyncio.sleep(0.25)
                    except Exception:
                        pass
    except Exception:
        pass


@app.on_event("startup")
async def on_startup():
    asyncio.create_task(auto_backfill_missing_metadata())


# ----------------- SCHEMAS -----------------
class TmdbKeyUpdate(BaseModel):
    api_key: str


class MediaCreate(BaseModel):
    title: str
    type: str
    tmdb_id: Optional[int] = None
    release_year: Optional[int] = None
    poster_url: Optional[str] = None
    backdrop_url: Optional[str] = None
    overview: Optional[str] = None
    genres: Optional[str] = None
    total_seasons: Optional[int] = None
    collection_id: Optional[int] = None
    collection_name: Optional[str] = None
    status: Optional[str] = "plan_to_watch"


class MediaUpdate(BaseModel):
    title: str
    type: str
    release_year: Optional[int] = None
    poster_url: Optional[str] = None
    backdrop_url: Optional[str] = None
    overview: Optional[str] = None
    genres: Optional[str] = None
    status: Optional[str] = None


class LogCreate(BaseModel):
    media_id: int
    season_number: Optional[int] = None
    episode_number: Optional[int] = None
    episode_title: Optional[str] = None
    watched_at: Optional[str] = None
    platform: Optional[str] = None
    language: Optional[str] = None
    watched_with: Optional[str] = None
    context: Optional[str] = None
    rating: Optional[int] = None
    notes: Optional[str] = None


class StatusUpdate(BaseModel):
    status: str


class BundleCreate(BaseModel):
    name: str
    description: Optional[str] = None
    backdrop_url: Optional[str] = None


class BundleUpdate(BaseModel):
    name: str
    description: Optional[str] = None


class BundleItemCreate(BaseModel):
    tmdb_id: Optional[int] = None
    media_type: str
    title: str
    poster_url: Optional[str] = None
    release_year: Optional[int] = None
    sort_order: Optional[int] = 0
    is_optional: Optional[int] = 0


class BundleItemOptionalUpdate(BaseModel):
    is_optional: int


class BundleReorder(BaseModel):
    item_ids: List[int]


# ----------------- SETTINGS ENDPOINTS -----------------
@app.get("/api/settings/tmdb-key")
def get_tmdb_key_status():
    configured = bool(TMDB_API_KEY)
    masked = ""
    if configured:
        masked = f"{TMDB_API_KEY[:4]}{'*' * max(0, len(TMDB_API_KEY) - 8)}{TMDB_API_KEY[-4:]}" if len(TMDB_API_KEY) > 8 else "****"
    return {
        "configured": configured,
        "masked_key": masked,
        "config_path": str(CONFIG_FILE)
    }


@app.post("/api/settings/tmdb-key")
async def update_tmdb_key(payload: TmdbKeyUpdate):
    key = payload.api_key.strip()
    if not key:
        save_tmdb_api_key("")
        return {"status": "cleared", "configured": False}

    async with httpx.AsyncClient() as client:
        resp = await client.get(
            "https://api.themoviedb.org/3/configuration",
            params={"api_key": key},
            timeout=6.0
        )
        if resp.status_code != 200:
            raise HTTPException(status_code=400, detail="Invalid TMDb API key (rejected by TMDb)")

    save_tmdb_api_key(key)
    asyncio.create_task(auto_backfill_missing_metadata())
    return {"status": "saved", "configured": True}


# ----------------- TMDB SEARCH, METADATA & COLLECTIONS -----------------
def _format_direct_tmdb_item(data: dict, endpoint: str) -> dict:
    is_movie = endpoint == "movie"
    title = data.get("title") if is_movie else data.get("name")
    date_str = data.get("release_date") if is_movie else data.get("first_air_date")
    year = int(date_str[:4]) if date_str and len(date_str) >= 4 else None
    poster_path = data.get("poster_path")
    backdrop_path = data.get("backdrop_path")

    genre_objs = data.get("genres", [])
    g_ids = [g["id"] for g in genre_objs]
    genres_list = [g["name"] for g in genre_objs]
    genres_str = ", ".join(genres_list) if genres_list else None

    return {
        "tmdb_id": data.get("id"),
        "title": title,
        "type": resolve_cinetrack_type(endpoint, g_ids),
        "release_year": year,
        "poster_url": f"{TMDB_IMAGE_BASE}{poster_path}" if poster_path else None,
        "backdrop_url": f"{TMDB_BACKDROP_BASE}{backdrop_path}" if backdrop_path else None,
        "overview": data.get("overview", ""),
        "genres": genres_str
    }


async def _lookup_tmdb_by_id(client: httpx.AsyncClient, raw_query: str) -> List[dict]:
    """Supports raw numeric IDs (e.g. '550') or prefixed IDs ('movie/550', 'tv/1396', 'id:550')."""
    cleaned = raw_query.strip().lower()
    preferred_endpoints = ["movie", "tv"]
    id_str = cleaned

    if cleaned.startswith("movie/") or cleaned.startswith("movie:"):
        preferred_endpoints = ["movie"]
        id_str = cleaned[6:].strip()
    elif cleaned.startswith("tv/") or cleaned.startswith("tv:"):
        preferred_endpoints = ["tv"]
        id_str = cleaned[3:].strip()
    elif cleaned.startswith("id:"):
        id_str = cleaned[3:].strip()

    if not id_str.isdigit():
        return []

    tmdb_id = int(id_str)
    found = []
    for ep in preferred_endpoints:
        try:
            resp = await client.get(
                f"https://api.themoviedb.org/3/{ep}/{tmdb_id}",
                params={"api_key": TMDB_API_KEY},
                timeout=5.0
            )
            if resp.status_code == 200:
                data = resp.json()
                if data.get("id"):
                    found.append(_format_direct_tmdb_item(data, ep))
        except Exception:
            pass
    return found


@app.get("/api/search-external")
async def search_tmdb(q: str = Query(..., min_length=1)):
    if not TMDB_API_KEY:
        raise HTTPException(status_code=400, detail="TMDb API key not configured. Click the key icon in the header to set it.")

    query_clean = q.strip()
    async with httpx.AsyncClient() as client:
        # 1. Explicit prefixed ID lookup (e.g. "movie/550" or "tv/1396" or "id:550")
        lower_q = query_clean.lower()
        if lower_q.startswith(("movie/", "movie:", "tv/", "tv:", "id:")):
            id_hits = await _lookup_tmdb_by_id(client, query_clean)
            if id_hits:
                return id_hits

        # 2. Standard name search
        url = "https://api.themoviedb.org/3/search/multi"
        params = {"api_key": TMDB_API_KEY, "query": query_clean, "include_adult": "false"}
        resp = await client.get(url, params=params)
        if resp.status_code != 200:
            raise HTTPException(status_code=resp.status_code, detail="Error connecting to TMDb")

        data = resp.json()
        results = []
        for item in data.get("results", []):
            m_type = item.get("media_type")
            if m_type not in ["movie", "tv"]:
                continue

            is_movie = m_type == "movie"
            title = item.get("title") if is_movie else item.get("name")
            date_str = item.get("release_date") if is_movie else item.get("first_air_date")
            year = int(date_str[:4]) if date_str and len(date_str) >= 4 else None
            poster_path = item.get("poster_path")
            backdrop_path = item.get("backdrop_path")

            g_ids = item.get("genre_ids", [])
            genres_list = [TMDB_GENRES[gid] for gid in g_ids if gid in TMDB_GENRES]
            genres_str = ", ".join(genres_list) if genres_list else None

            results.append({
                "tmdb_id": item.get("id"),
                "title": title,
                "type": resolve_cinetrack_type(m_type, g_ids),
                "release_year": year,
                "poster_url": f"{TMDB_IMAGE_BASE}{poster_path}" if poster_path else None,
                "backdrop_url": f"{TMDB_BACKDROP_BASE}{backdrop_path}" if backdrop_path else None,
                "overview": item.get("overview", ""),
                "genres": genres_str
            })

        # 3. Fallback to direct TMDb ID lookup if name search yields nothing
        if not results:
            id_hits = await _lookup_tmdb_by_id(client, query_clean)
            if id_hits:
                return id_hits

        return results[:8]


@app.get("/api/collections/{collection_id}")
async def get_tmdb_collection(collection_id: int):
    if not TMDB_API_KEY:
        raise HTTPException(status_code=400, detail="TMDb API key not configured")

    async with httpx.AsyncClient() as client:
        url = f"https://api.themoviedb.org/3/collection/{collection_id}"
        resp = await client.get(url, params={"api_key": TMDB_API_KEY})
        if resp.status_code != 200:
            raise HTTPException(status_code=resp.status_code, detail="Collection not found")

        data = resp.json()
        parts = []
        for p in data.get("parts", []):
            date_str = p.get("release_date") or ""
            year = int(date_str[:4]) if len(date_str) >= 4 else None
            poster_path = p.get("poster_path")
            backdrop_path = p.get("backdrop_path")
            g_ids = p.get("genre_ids", [])
            genres_str = ", ".join([TMDB_GENRES[gid] for gid in g_ids if gid in TMDB_GENRES]) or None

            parts.append({
                "tmdb_id": p.get("id"),
                "title": p.get("title"),
                "media_type": resolve_cinetrack_type("movie", g_ids),
                "release_date": date_str or "9999-12-31",
                "release_year": year,
                "poster_url": f"{TMDB_IMAGE_BASE}{poster_path}" if poster_path else None,
                "backdrop_url": f"{TMDB_BACKDROP_BASE}{backdrop_path}" if backdrop_path else None,
                "overview": p.get("overview", ""),
                "genres": genres_str,
                "collection_id": collection_id,
                "collection_name": data.get("name")
            })

        parts.sort(key=lambda x: x["release_date"])
        backdrop = data.get("backdrop_path")
        return {
            "id": collection_id,
            "name": data.get("name"),
            "overview": data.get("overview", ""),
            "backdrop_url": f"{TMDB_BACKDROP_BASE}{backdrop}" if backdrop else None,
            "parts": parts
        }


@app.get("/api/tv/{tmdb_id}")
async def get_tv_details(tmdb_id: int):
    if not TMDB_API_KEY:
        raise HTTPException(status_code=400, detail="TMDb API key not configured")

    async with httpx.AsyncClient() as client:
        url = f"https://api.themoviedb.org/3/tv/{tmdb_id}"
        params = {"api_key": TMDB_API_KEY}
        resp = await client.get(url, params=params)
        if resp.status_code != 200:
            raise HTTPException(status_code=resp.status_code, detail="Show not found")
        data = resp.json()
        seasons = [
            {"season_number": s["season_number"], "name": s["name"], "episode_count": s["episode_count"]}
            for s in data.get("seasons", [])
            if s.get("season_number", 0) > 0
        ]
        backdrop_path = data.get("backdrop_path")
        genres = ", ".join([g["name"] for g in data.get("genres", [])])
        return {
            "tmdb_id": tmdb_id,
            "seasons": seasons,
            "backdrop_url": f"{TMDB_BACKDROP_BASE}{backdrop_path}" if backdrop_path else None,
            "genres": genres or None
        }


@app.get("/api/tv/{tmdb_id}/season/{season_number}")
async def get_season_details(tmdb_id: int, season_number: int = 1):
    if not TMDB_API_KEY:
        raise HTTPException(status_code=400, detail="TMDb API key not configured")

    async with httpx.AsyncClient() as client:
        url = f"https://api.themoviedb.org/3/tv/{tmdb_id}/season/{season_number}"
        params = {"api_key": TMDB_API_KEY}
        resp = await client.get(url, params=params)
        if resp.status_code != 200:
            raise HTTPException(status_code=resp.status_code, detail="Season not found")

        data = resp.json()
        episodes = [
            {
                "episode_number": ep.get("episode_number"),
                "name": ep.get("name"),
                "air_date": ep.get("air_date"),
                "overview": ep.get("overview")
            }
            for ep in data.get("episodes", [])
        ]
        return {"season_number": season_number, "episodes": episodes}


# ----------------- BUNDLES (CROSS-MEDIA UNIVERSES) CRUD -----------------
@app.get("/api/bundles")
def list_bundles():
    with get_db() as conn:
        cursor = conn.cursor()
        bundles = [dict(row) for row in cursor.execute("SELECT * FROM bundles ORDER BY id DESC").fetchall()]
        for b in bundles:
            items = cursor.execute(
                "SELECT * FROM bundle_items WHERE bundle_id = ? ORDER BY sort_order ASC, release_year ASC, id ASC",
                (b["id"],)
            ).fetchall()
            b["items"] = [dict(i) for i in items]
        return bundles


@app.post("/api/bundles")
def create_bundle(bundle: BundleCreate):
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute(
            "INSERT INTO bundles (name, description, backdrop_url) VALUES (?, ?, ?)",
            (bundle.name, bundle.description, bundle.backdrop_url)
        )
        conn.commit()
        return {"id": cursor.lastrowid, **bundle.model_dump(), "items": []}


@app.put("/api/bundles/{bundle_id}")
def update_bundle(bundle_id: int, bundle: BundleUpdate):
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute(
            "UPDATE bundles SET name = ?, description = ? WHERE id = ?",
            (bundle.name.strip(), bundle.description, bundle_id)
        )
        if cursor.rowcount == 0:
            raise HTTPException(status_code=404, detail="Bundle not found")
        conn.commit()
        return {"id": bundle_id, "name": bundle.name.strip(), "description": bundle.description}


@app.delete("/api/bundles/{bundle_id}")
def delete_bundle(bundle_id: int):
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("DELETE FROM bundles WHERE id = ?", (bundle_id,))
        if cursor.rowcount == 0:
            raise HTTPException(status_code=404, detail="Bundle not found")
        conn.commit()
        return {"status": "success", "deleted_id": bundle_id}


@app.post("/api/bundles/{bundle_id}/items")
def add_bundle_item(bundle_id: int, item: BundleItemCreate):
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT id, backdrop_url FROM bundles WHERE id = ?", (bundle_id,))
        b_row = cursor.fetchone()
        if not b_row:
            raise HTTPException(status_code=404, detail="Bundle not found")

        cursor.execute("SELECT COALESCE(MAX(sort_order), 0) + 1 FROM bundle_items WHERE bundle_id = ?", (bundle_id,))
        next_order = item.sort_order if item.sort_order > 0 else cursor.fetchone()[0]
        opt_flag = 1 if item.is_optional else 0

        cursor.execute(
            """INSERT INTO bundle_items (bundle_id, tmdb_id, media_type, title, poster_url, release_year, sort_order, is_optional)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            (bundle_id, item.tmdb_id, item.media_type, item.title, item.poster_url, item.release_year, next_order, opt_flag)
        )
        new_id = cursor.lastrowid
        conn.commit()
        return {"id": new_id, "bundle_id": bundle_id, **item.model_dump(), "sort_order": next_order, "is_optional": opt_flag}


@app.patch("/api/bundles/{bundle_id}/items/{item_id}/optional")
def toggle_bundle_item_optional(bundle_id: int, item_id: int, payload: BundleItemOptionalUpdate):
    opt_flag = 1 if payload.is_optional else 0
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute(
            "UPDATE bundle_items SET is_optional = ? WHERE id = ? AND bundle_id = ?",
            (opt_flag, item_id, bundle_id)
        )
        if cursor.rowcount == 0:
            raise HTTPException(status_code=404, detail="Bundle item not found")
        conn.commit()
        return {"status": "success", "id": item_id, "is_optional": opt_flag}

class BundleItemTypeUpdate(BaseModel):
    media_type: str


@app.patch("/api/bundles/{bundle_id}/items/{item_id}/type")
def update_bundle_item_type(bundle_id: int, item_id: int, payload: BundleItemTypeUpdate):
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute(
            "UPDATE bundle_items SET media_type = ? WHERE id = ? AND bundle_id = ?",
            (payload.media_type, item_id, bundle_id)
        )
        if cursor.rowcount == 0:
            raise HTTPException(status_code=404, detail="Bundle item not found")
        conn.commit()
        return {"status": "success", "id": item_id, "media_type": payload.media_type}


@app.delete("/api/bundles/{bundle_id}/items/{item_id}")
def remove_bundle_item(bundle_id: int, item_id: int):
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("DELETE FROM bundle_items WHERE id = ? AND bundle_id = ?", (item_id, bundle_id))
        conn.commit()
        return {"status": "success", "deleted_id": item_id}


@app.put("/api/bundles/{bundle_id}/reorder")
def reorder_bundle_items(bundle_id: int, payload: BundleReorder):
    with get_db() as conn:
        cursor = conn.cursor()
        for index, item_id in enumerate(payload.item_ids, start=1):
            cursor.execute(
                "UPDATE bundle_items SET sort_order = ? WHERE id = ? AND bundle_id = ?",
                (index, item_id, bundle_id)
            )
        conn.commit()
        return {"status": "success", "bundle_id": bundle_id}


# ----------------- ANALYTICS -----------------
@app.get("/api/analytics")
def get_analytics():
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            SELECT 
                l.id, l.media_id, l.season_number, l.episode_number, 
                l.watched_at, l.platform, l.language, l.watched_with, l.rating,
                m.title, m.type, m.release_year, m.genres
            FROM watch_logs l
            JOIN media_items m ON l.media_id = m.id
            ORDER BY l.watched_at ASC
        """)
        logs = [dict(row) for row in cursor.fetchall()]

    total_episodes = 0
    total_movies = 0
    platform_counts = defaultdict(int)
    language_counts = defaultdict(int)
    company_counts = defaultdict(int)
    monthly_activity = defaultdict(int)
    genre_counts = defaultdict(int)
    score_histogram = {i: 0 for i in range(1, 11)}
    ratings = []

    for log in logs:
        if log["type"] == "tv_series":
            total_episodes += 1
        else:
            total_movies += 1

        p = log["platform"] or "Other"
        platform_counts[p] += 1

        if log.get("language"):
            language_counts[log["language"].strip()] += 1

        if log.get("watched_with"):
            for person in [w.strip() for w in log["watched_with"].split(",") if w.strip()]:
                company_counts[person] += 1

        if log["rating"] is not None:
            r = int(round(log["rating"]))
            ratings.append(r)
            if 1 <= r <= 10:
                score_histogram[r] += 1

        date_str = str(log["watched_at"]) if log["watched_at"] else ""
        if len(date_str) >= 7:
            month_key = date_str[:7]
            monthly_activity[month_key] += 1

        if log.get("genres"):
            for g in [genre.strip() for genre in log["genres"].split(",") if genre.strip()]:
                genre_counts[g] += 1

    total_minutes = (total_movies * 115) + (total_episodes * 45)
    total_hours = round(total_minutes / 60, 1)
    avg_rating = int(round(sum(ratings) / len(ratings))) if ratings else 0

    return {
        "total_hours": total_hours,
        "total_sessions": len(logs),
        "total_movies": total_movies,
        "total_episodes": total_episodes,
        "avg_rating": avg_rating,
        "platform_breakdown": dict(platform_counts),
        "language_breakdown": dict(sorted(language_counts.items(), key=lambda x: x[1], reverse=True)),
        "company_breakdown": dict(sorted(company_counts.items(), key=lambda x: x[1], reverse=True)[:8]),
        "monthly_activity": dict(sorted(monthly_activity.items())),
        "genre_breakdown": dict(sorted(genre_counts.items(), key=lambda x: x[1], reverse=True)[:7]),
        "score_histogram": score_histogram
    }


# ----------------- MEDIA CRUD -----------------
@app.get("/media")
def list_media(media_type: Optional[str] = None):
    with get_db() as conn:
        cursor = conn.cursor()
        if media_type:
            cursor.execute("SELECT * FROM media_items WHERE type = ? ORDER BY id DESC", (media_type,))
        else:
            cursor.execute("SELECT * FROM media_items ORDER BY id DESC")
        return [dict(row) for row in cursor.fetchall()]


@app.post("/media")
async def add_media(item: MediaCreate):
    col_id = item.collection_id
    col_name = item.collection_name
    media_type = item.type

    # Ensure items tagged with Documentary genre get 'documentary' type
    if item.genres and any(g.strip().lower() == "documentary" for g in item.genres.split(",")):
        media_type = "documentary"

    if media_type in ("movie", "documentary") and item.tmdb_id and not col_id and TMDB_API_KEY:
        try:
            async with httpx.AsyncClient() as client:
                resp = await client.get(
                    f"https://api.themoviedb.org/3/movie/{item.tmdb_id}",
                    params={"api_key": TMDB_API_KEY},
                    timeout=4.0
                )
                if resp.status_code == 200:
                    data = resp.json()
                    g_ids = [g["id"] for g in data.get("genres", [])]
                    if 99 in g_ids:
                        media_type = "documentary"
                    coll = data.get("belongs_to_collection")
                    if coll:
                        col_id = coll.get("id")
                        col_name = coll.get("name")
                    else:
                        col_id = -1
        except Exception:
            pass

    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute(
            """INSERT INTO media_items (title, type, tmdb_id, release_year, poster_url, backdrop_url, overview, genres, total_seasons, collection_id, collection_name, status) 
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (item.title, media_type, item.tmdb_id, item.release_year, item.poster_url, item.backdrop_url, item.overview, item.genres, item.total_seasons, col_id, col_name, item.status)
        )
        conn.commit()
        return {
            "id": cursor.lastrowid,
            **item.model_dump(),
            "type": media_type,
            "collection_id": col_id,
            "collection_name": col_name
        }


@app.put("/media/{media_id}")
def update_media(media_id: int, item: MediaUpdate):
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT tmdb_id FROM media_items WHERE id = ?", (media_id,))
        existing = cursor.fetchone()
        if not existing:
            raise HTTPException(status_code=404, detail="Media item not found")

        cursor.execute(
            """UPDATE media_items 
               SET title = ?, type = ?, release_year = ?, poster_url = ?, 
                   backdrop_url = ?, overview = ?, genres = ?, status = COALESCE(?, status)
               WHERE id = ?""",
            (item.title, item.type, item.release_year, item.poster_url,
             item.backdrop_url, item.overview, item.genres, item.status, media_id)
        )

        # Keep custom bundle entries in sync when type changes
        if existing["tmdb_id"]:
            cursor.execute(
                "UPDATE bundle_items SET media_type = ? WHERE tmdb_id = ?",
                (item.type, existing["tmdb_id"])
            )

        conn.commit()
        return {"id": media_id, **item.model_dump()}


@app.delete("/media/{media_id}")
def delete_media(media_id: int):
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("DELETE FROM media_items WHERE id = ?", (media_id,))
        if cursor.rowcount == 0:
            raise HTTPException(status_code=404, detail="Media item not found")
        conn.commit()
        return {"status": "success", "deleted_id": media_id}


@app.patch("/media/{media_id}/status")
def update_media_status(media_id: int, payload: StatusUpdate):
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("UPDATE media_items SET status = ? WHERE id = ?", (payload.status, media_id))
        if cursor.rowcount == 0:
            raise HTTPException(status_code=404, detail="Media item not found")
        conn.commit()
        return {"status": "success", "media_id": media_id, "new_status": payload.status}


@app.post("/media/{media_id}/refresh-metadata")
async def refresh_media_metadata(media_id: int):
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM media_items WHERE id = ?", (media_id,))
        row = cursor.fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Media item not found")
        item = dict(row)

    if not item.get("tmdb_id"):
        raise HTTPException(status_code=400, detail="Item has no TMDb ID linked")

    if not TMDB_API_KEY:
        raise HTTPException(status_code=400, detail="TMDb API key not configured")

    endpoint = "tv" if item["type"] == "tv_series" else "movie"
    url = f"https://api.themoviedb.org/3/{endpoint}/{item['tmdb_id']}"

    async with httpx.AsyncClient() as client:
        resp = await client.get(url, params={"api_key": TMDB_API_KEY})
        if resp.status_code != 200:
            raise HTTPException(status_code=resp.status_code, detail="Failed to fetch TMDb data")

        data = resp.json()
        genre_objs = data.get("genres", [])
        genres = ", ".join([g["name"] for g in genre_objs])
        g_ids = [g["id"] for g in genre_objs]
        resolved_type = "documentary" if 99 in g_ids else item["type"]

        backdrop_path = data.get("backdrop_path")
        backdrop_url = f"{TMDB_BACKDROP_BASE}{backdrop_path}" if backdrop_path else None
        overview = data.get("overview") or item.get("overview")

        coll = data.get("belongs_to_collection") if endpoint == "movie" else None
        col_id = coll.get("id") if coll else -1
        col_name = coll.get("name") if coll else None

        with get_db() as conn:
            cursor = conn.cursor()
            cursor.execute("""
                UPDATE media_items 
                SET type = ?, genres = ?, backdrop_url = COALESCE(?, backdrop_url), overview = ?,
                    collection_id = ?, collection_name = ?
                WHERE id = ?
            """, (resolved_type, genres, backdrop_url, overview, col_id, col_name, media_id))

            if item.get("tmdb_id"):
                cursor.execute(
                    "UPDATE bundle_items SET media_type = ? WHERE tmdb_id = ?",
                    (resolved_type, item["tmdb_id"])
                )
            conn.commit()

        return {
            "id": media_id,
            "type": resolved_type,
            "genres": genres,
            "backdrop_url": backdrop_url,
            "overview": overview,
            "collection_id": col_id,
            "collection_name": col_name
        }


# ----------------- LOGS CRUD -----------------
@app.get("/logs")
def list_all_logs():
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM watch_logs ORDER BY watched_at DESC, id DESC")
        return [dict(row) for row in cursor.fetchall()]


@app.get("/media/{media_id}/logs")
def get_media_logs(media_id: int):
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM watch_logs WHERE media_id = ? ORDER BY season_number, episode_number", (media_id,))
        return [dict(row) for row in cursor.fetchall()]


@app.post("/logs")
def log_watch_session(log: LogCreate):
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT id FROM media_items WHERE id = ?", (log.media_id,))
        if not cursor.fetchone():
            raise HTTPException(status_code=404, detail="Media item not found")

        watched_date = log.watched_at or datetime.now().strftime("%Y-%m-%d")
        rating_int = int(round(log.rating)) if log.rating is not None else None

        cursor.execute(
            """INSERT INTO watch_logs 
               (media_id, season_number, episode_number, episode_title, watched_at, platform, language, watched_with, context, rating, notes) 
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (log.media_id, log.season_number, log.episode_number, log.episode_title, watched_date, log.platform, log.language, log.watched_with, log.context, rating_int, log.notes)
        )
        conn.commit()
        return {"id": cursor.lastrowid, **log.model_dump(), "watched_at": watched_date, "rating": rating_int}


@app.put("/logs/{log_id}")
def update_watch_session(log_id: int, log: LogCreate):
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT id FROM watch_logs WHERE id = ?", (log_id,))
        if not cursor.fetchone():
            raise HTTPException(status_code=404, detail="Log entry not found")

        rating_int = int(round(log.rating)) if log.rating is not None else None
        watched_date = log.watched_at or datetime.now().strftime("%Y-%m-%d")

        cursor.execute(
            """UPDATE watch_logs 
               SET season_number = ?, 
                   episode_number = ?, 
                   episode_title = ?,
                   watched_at = ?, 
                   platform = ?, 
                   language = ?,
                   watched_with = ?,
                   context = ?,
                   rating = ?, 
                   notes = ?
               WHERE id = ?""",
            (log.season_number, log.episode_number, log.episode_title,
             watched_date, log.platform, log.language, log.watched_with, log.context, rating_int, log.notes, log_id)
        )
        conn.commit()
        return {"id": log_id, **log.model_dump(), "watched_at": watched_date, "rating": rating_int}


@app.delete("/logs/{log_id}")
def delete_log_entry(log_id: int):
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("DELETE FROM watch_logs WHERE id = ?", (log_id,))
        conn.commit()
        return {"status": "success", "deleted_id": log_id}


# Static file serving
STATIC_DIR = BASE_DIR / "static"

if STATIC_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

    @app.get("/")
    def serve_index():
        index_file = STATIC_DIR / "index.html"
        if index_file.exists():
            return FileResponse(str(index_file))
        return {"status": "CineTrack Backend Online"}
else:
    @app.get("/")
    def serve_root():
        return {"status": "CineTrack Backend Online"}


def monitor_parent_process():
    """Heartbeat monitor: cleanly exits if the parent desktop window closes."""
    parent_pid = os.getppid()
    while True:
        time.sleep(2)
        try:
            if os.getppid() != parent_pid:
                os.kill(os.getpid(), signal.SIGTERM)
                break
        except Exception:
            break


if __name__ == "__main__":
    import uvicorn
    if sys.stdout is None:
        sys.stdout = open(os.devnull, "w")
    if sys.stderr is None:
        sys.stderr = open(os.devnull, "w")

    watcher = threading.Thread(target=monitor_parent_process, daemon=True)
    watcher.start()

    uvicorn.run(
        app,
        host="127.0.0.1",
        port=8000,
        log_config=None,
        access_log=False
    )