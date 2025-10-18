import os
import sys
import time
import csv
import argparse
import re
import sqlite3
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import requests
import pandas as pd
from dotenv import load_dotenv
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError

load_dotenv()

SPOTIFY_CLIENT_ID = os.getenv("SPOTIFY_CLIENT_ID")
SPOTIFY_CLIENT_SECRET = os.getenv("SPOTIFY_CLIENT_SECRET")
YOUTUBE_API_KEY = os.getenv("YOUTUBE_API_KEY")
SPOTIFY_MARKET = os.getenv("SPOTIFY_MARKET", "ZA").upper()

OUTPUT_DIR = Path("output")
OUTPUT_DIR.mkdir(exist_ok=True)

ALLOWED_GENRES = ["General", "Rock", "Pop", "Metal", "Alt Rock"]

# -----------------------------
# SQLite
# -----------------------------
DEFAULT_DB = "top50.db"

DDL = """
PRAGMA journal_mode=WAL;
CREATE TABLE IF NOT EXISTS tracks (
  id INTEGER PRIMARY KEY,
  platform TEXT NOT NULL,           -- 'spotify' or 'youtube'
  genre TEXT NOT NULL,
  title TEXT NOT NULL,
  artist TEXT NOT NULL,
  album TEXT,
  duration_ms INTEGER,
  isrc TEXT,
  spotify_track_id TEXT,
  spotify_url TEXT,
  youtube_video_id TEXT,
  youtube_url TEXT,
  source_playlist_id TEXT,
  source_playlist_name TEXT,
  market TEXT,
  title_norm TEXT,
  artist_norm TEXT,
  created_at DATETIME DEFAULT CURRENT_TIMESTAMP
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_tracks_isrc_platform
ON tracks(isrc, platform) WHERE isrc IS NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS ux_tracks_title_artist_platform
ON tracks(title_norm, artist_norm, platform);

CREATE TABLE IF NOT EXISTS youtube_mapping (
  id INTEGER PRIMARY KEY,
  isrc TEXT,
  title_norm TEXT,
  artist_norm TEXT,
  youtube_video_id TEXT,
  youtube_url TEXT,
  youtube_title TEXT,
  youtube_channel TEXT,
  youtube_duration_ms INTEGER,
  best_score REAL,
  updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(isrc, title_norm, artist_norm)
);
"""

def db_connect(path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(path)
    conn.execute("PRAGMA foreign_keys=ON;")
    for stmt in DDL.strip().split(";\n\n"):
        s = stmt.strip()
        if s:
            conn.executescript(s + ";")
    return conn

def _norm(s: Optional[str]) -> str:
    s = (s or "").lower().strip()
    s = re.sub(r"\s+", " ", s)
    return s

def db_upsert_track(conn: sqlite3.Connection, platform: str, genre: str, row: Dict):
    row = dict(row)
    row["platform"] = platform
    row["genre"] = genre
    row["title_norm"] = _norm(row.get("title"))
    row["artist_norm"] = _norm(row.get("artist"))
    # UPSERT by ISRC (if present), else by normalized title+artist+platform
    if row.get("isrc"):
        conn.execute("""
        INSERT INTO tracks(platform, genre, title, artist, album, duration_ms, isrc,
          spotify_track_id, spotify_url, youtube_video_id, youtube_url,
          source_playlist_id, source_playlist_name, market, title_norm, artist_norm)
        VALUES(:platform,:genre,:title,:artist,:album,:duration_ms,:isrc,
          :spotify_track_id,:spotify_url,:youtube_video_id,:youtube_url,
          :source_playlist_id,:source_playlist_name,:market,:title_norm,:artist_norm)
        ON CONFLICT(isrc, platform) DO UPDATE SET
          title=excluded.title,
          artist=excluded.artist,
          album=excluded.album,
          duration_ms=excluded.duration_ms,
          spotify_track_id=excluded.spotify_track_id,
          spotify_url=excluded.spotify_url,
          youtube_video_id=COALESCE(excluded.youtube_video_id, tracks.youtube_video_id),
          youtube_url=COALESCE(excluded.youtube_url, tracks.youtube_url),
          source_playlist_id=excluded.source_playlist_id,
          source_playlist_name=excluded.source_playlist_name,
          market=excluded.market,
          title_norm=excluded.title_norm,
          artist_norm=excluded.artist_norm,
          created_at=CURRENT_TIMESTAMP
        """, row)
    else:
        conn.execute("""
        INSERT INTO tracks(platform, genre, title, artist, album, duration_ms, isrc,
          spotify_track_id, spotify_url, youtube_video_id, youtube_url,
          source_playlist_id, source_playlist_name, market, title_norm, artist_norm)
        VALUES(:platform,:genre,:title,:artist,:album,:duration_ms,:isrc,
          :spotify_track_id,:spotify_url,:youtube_video_id,:youtube_url,
          :source_playlist_id,:source_playlist_name,:market,:title_norm,:artist_norm)
        ON CONFLICT(title_norm, artist_norm, platform) DO UPDATE SET
          album=excluded.album,
          duration_ms=excluded.duration_ms,
          spotify_track_id=excluded.spotify_track_id,
          spotify_url=excluded.spotify_url,
          youtube_video_id=COALESCE(excluded.youtube_video_id, tracks.youtube_video_id),
          youtube_url=COALESCE(excluded.youtube_url, tracks.youtube_url),
          source_playlist_id=excluded.source_playlist_id,
          source_playlist_name=excluded.source_playlist_name,
          market=excluded.market,
          created_at=CURRENT_TIMESTAMP
        """, row)

def db_upsert_mapping(conn: sqlite3.Connection, base_row: Dict, mapped: Dict, best_score: Optional[float]):
    payload = {
        "isrc": base_row.get("isrc"),
        "title_norm": _norm(base_row.get("title")),
        "artist_norm": _norm(base_row.get("artist")),
        "youtube_video_id": mapped.get("youtube_video_id"),
        "youtube_url": mapped.get("youtube_url"),
        "youtube_title": mapped.get("youtube_title"),
        "youtube_channel": mapped.get("youtube_channel"),
        "youtube_duration_ms": mapped.get("youtube_duration_ms"),
        "best_score": best_score,
    }
    conn.execute("""
    INSERT INTO youtube_mapping(isrc, title_norm, artist_norm, youtube_video_id, youtube_url,
      youtube_title, youtube_channel, youtube_duration_ms, best_score)
    VALUES(:isrc,:title_norm,:artist_norm,:youtube_video_id,:youtube_url,
      :youtube_title,:youtube_channel,:youtube_duration_ms,:best_score)
    ON CONFLICT(isrc, title_norm, artist_norm) DO UPDATE SET
      youtube_video_id=excluded.youtube_video_id,
      youtube_url=excluded.youtube_url,
      youtube_title=excluded.youtube_title,
      youtube_channel=excluded.youtube_channel,
      youtube_duration_ms=excluded.youtube_duration_ms,
      best_score=excluded.best_score,
      updated_at=CURRENT_TIMESTAMP
    """, payload)

# -----------------------------
# Spotify (dynamic / region aware)
# -----------------------------
SPOTIFY_TOP50_GLOBAL_ID = "37i9dQZEVXbMDoHDwVN2tF"
SPOTIFY_CATEGORY_BY_GENRE = {
    "Rock": "rock",
    "Pop": "pop",
    "Metal": "metal",
    "Alt Rock": "alternativerock",
}

def spotify_token(client_id: str, client_secret: str) -> str:
    r = requests.post("https://accounts.spotify.com/api/token",
                      data={"grant_type": "client_credentials"},
                      auth=(client_id, client_secret), timeout=15)
    r.raise_for_status()
    return r.json()["access_token"]

def spotify_get_playlist_tracks(token: str, playlist_id: str, limit: int = 50) -> List[Dict]:
    headers = {"Authorization": f"Bearer {token}"}
    url = f"https://api.spotify.com/v1/playlists/{playlist_id}/tracks"
    items = []
    params = {"limit": 100, "market": SPOTIFY_MARKET}
    while url and len(items) < limit:
        resp = requests.get(url, headers=headers, params=params, timeout=20)
        if resp.status_code == 404:
            raise RuntimeError(f"Playlist not available (404) for market {SPOTIFY_MARKET}.")
        resp.raise_for_status()
        data = resp.json()
        for it in data.get("items", []):
            t = (it or {}).get("track") or {}
            if not t:
                continue
            items.append({
                "title": t.get("name"),
                "artist": ", ".join(a["name"] for a in t.get("artists", []) if a.get("name")),
                "album": (t.get("album") or {}).get("name"),
                "duration_ms": t.get("duration_ms"),
                "isrc": (t.get("external_ids") or {}).get("isrc"),
                "spotify_track_id": t.get("id"),
                "spotify_url": (t.get("external_urls") or {}).get("spotify"),
            })
            if len(items) >= limit:
                break
        url = (data.get("next") if len(items) < limit else None)
        params = None
    return items[:limit]

def spotify_search_spotify_owned_playlist(token: str, query: str) -> Optional[Tuple[str, str]]:
    headers = {"Authorization": f"Bearer {token}"}
    params = {"q": query, "type": "playlist", "limit": 20, "market": SPOTIFY_MARKET}
    r = requests.get("https://api.spotify.com/v1/search", headers=headers, params=params, timeout=20)
    r.raise_for_status()
    best = None
    for pl in (r.json().get("playlists") or {}).get("items", []):
        owner = (pl.get("owner") or {}).get("display_name", "") or (pl.get("owner") or {}).get("id", "")
        title = pl.get("name", "") or ""
        pid = pl.get("id")
        score = 0
        if owner.lower() == "spotify": score += 3
        if "top" in title.lower(): score += 2
        if "50" in title: score += 1
        if score > 0:
            cand = (score, pid, title)
            if best is None or cand > best:
                best = cand
    if best:
        return best[1], best[2]
    return None

def spotify_browse_pick_editorial(token: str, genre: str) -> Optional[Tuple[str, str]]:
    cat = SPOTIFY_CATEGORY_BY_GENRE.get(genre)
    if not cat:
        return None
    headers = {"Authorization": f"Bearer {token}"}
    url = f"https://api.spotify.com/v1/browse/categories/{cat}/playlists"
    params = {"country": SPOTIFY_MARKET, "limit": 50}
    r = requests.get(url, headers=headers, params=params, timeout=20)
    if r.status_code >= 400:
        return None
    data = r.json()
    best = None
    for pl in (data.get("playlists") or {}).get("items", []):
        owner = (pl.get("owner") or {}).get("display_name", "") or (pl.get("owner") or {}).get("id", "")
        title = pl.get("name", "") or ""
        pid = pl.get("id")
        score = 0
        if owner.lower() == "spotify": score += 3
        if any(k in title.lower() for k in ["best","this","now","hits","essentials","mix","radio","core","charge"]):
            score += 1
        cand = (score, pid, title)
        if best is None or cand > best:
            best = cand
    if best:
        return best[1], best[2]
    return None

def fetch_spotify_top50(genre: str) -> List[Dict]:
    if not SPOTIFY_CLIENT_ID or not SPOTIFY_CLIENT_SECRET:
        raise RuntimeError("Missing SPOTIFY_CLIENT_ID / SPOTIFY_CLIENT_SECRET")
    token = spotify_token(SPOTIFY_CLIENT_ID, SPOTIFY_CLIENT_SECRET)
    if genre == "General":
        pid, name = SPOTIFY_TOP50_GLOBAL_ID, "Top 50 – Global"
    else:
        found = (spotify_search_spotify_owned_playlist(token, f"Top 50 {genre}")
                 or spotify_search_spotify_owned_playlist(token, f"{genre} Top 50")
                 or spotify_search_spotify_owned_playlist(token, f"Top {genre}")
                 or spotify_browse_pick_editorial(token, genre))
        if not found:
            raise RuntimeError(f"Couldn't find a Spotify editorial playlist for '{genre}' in market {SPOTIFY_MARKET}.")
        pid, name = found
    tracks = spotify_get_playlist_tracks(token, pid, limit=50)
    for t in tracks:
        t["source_playlist_name"] = name
        t["source_playlist_id"] = pid
        t["market"] = SPOTIFY_MARKET
    return tracks

# -----------------------------
# YouTube Top50 direct
# -----------------------------
def yt_build():
    if not YOUTUBE_API_KEY:
        raise RuntimeError("Missing YOUTUBE_API_KEY")
    return build("youtube", "v3", developerKey=YOUTUBE_API_KEY)

def yt_search_top50_playlist(youtube, genre: str) -> Optional[Tuple[str, str]]:
    queries = [
        f"Top 50 {genre} music",
        f"{genre} Top 50",
        f"Top 100 {genre} music",
        "Top 50 music" if genre == "General" else None,
    ]
    queries = [q for q in queries if q]
    for q in queries:
        try:
            resp = youtube.search().list(q=q, part="snippet", type="playlist", maxResults=10).execute()
        except HttpError as e:
            print(f"[YouTube] search error: {e}", file=sys.stderr); continue
        candidates = []
        for item in resp.get("items", []):
            s = item.get("snippet", {})
            title = s.get("title", "")
            channel_title = s.get("channelTitle", "")
            pid = item.get("id", {}).get("playlistId")
            score = 0
            if "top" in title.lower() and ("50" in title or "100" in title): score += 2
            if genre != "General" and genre.lower().split()[0] in title.lower(): score += 2
            if "official" in channel_title.lower() or "vevo" in channel_title.lower(): score += 1
            candidates.append((score, pid, title, channel_title))
        if candidates:
            candidates.sort(reverse=True, key=lambda x: x[0])
            best = candidates[0]
            return best[1], best[2]
    return None

def yt_get_playlist_items(youtube, playlist_id: str, limit: int = 50) -> List[Dict]:
    items: List[Dict] = []
    page_token = None
    while len(items) < limit:
        try:
            resp = youtube.playlistItems().list(
                part="snippet,contentDetails",
                playlistId=playlist_id,
                maxResults=50,
                pageToken=page_token
            ).execute()
        except HttpError as e:
            print(f"[YouTube] playlistItems error: {e}", file=sys.stderr); break
        for it in resp.get("items", []):
            sn = it.get("snippet", {})
            cd = it.get("contentDetails", {})
            items.append({
                "title": sn.get("title"),
                "artist": sn.get("videoOwnerChannelTitle") or sn.get("channelTitle"),
                "youtube_video_id": cd.get("videoId"),
                "youtube_url": f"https://www.youtube.com/watch?v={cd.get('videoId')}" if cd.get("videoId") else None,
                "publishedAt": sn.get("publishedAt"),
            })
            if len(items) >= limit:
                break
        page_token = resp.get("nextPageToken")
        if not page_token:
            break
    return items[:limit]

def fetch_youtube_top50(genre: str) -> List[Dict]:
    youtube = yt_build()
    found = yt_search_top50_playlist(youtube, genre)
    if not found:
        raise RuntimeError(f"Couldn't find a suitable 'Top 50' playlist for genre '{genre}' on YouTube.")
    pid, title = found
    vids = yt_get_playlist_items(youtube, pid, limit=50)
    for v in vids:
        v["source_playlist_name"] = title
        v["source_playlist_id"] = pid
    return vids

# -----------------------------
# YouTube matcher (with best_score)
# -----------------------------
_CLEAN_RX = re.compile(r"[\(\[\{].*?[\)\]\}]|feat\.|ft\.|official|video|audio|lyrics?|remaster|hd|4k", re.I)
def _clean_text(s: str) -> str:
    s = s or ""
    s = _CLEAN_RX.sub("", s)
    s = re.sub(r"[^a-z0-9\s&\-']", " ", s.lower())
    s = re.sub(r"\s+", " ", s).strip()
    return s

def _duration_penalty_ms(expected: Optional[int], got_ms: Optional[int]) -> float:
    if not expected or not got_ms: return 0.0
    diff = abs(expected - got_ms); slack = 10_000
    if diff <= slack: return 0.0
    return min(3.0, (diff - slack) / 30_000.0)  # up to -3

def yt_find_best_video_for_track(youtube, title: str, artist: str, duration_ms: Optional[int]) -> Optional[Dict]:
    query = f"{artist} {title}".strip()
    try:
        resp = youtube.search().list(q=query, part="snippet", type="video", maxResults=10).execute()
    except HttpError as e:
        print(f"[YouTube] search error: {e}", file=sys.stderr); return None

    video_ids = [it["id"]["videoId"] for it in resp.get("items", []) if it.get("id", {}).get("videoId")]
    if not video_ids: return None

    try:
        vids = youtube.videos().list(id=",".join(video_ids), part="contentDetails,snippet").execute()
    except HttpError as e:
        print(f"[YouTube] videos.list error: {e}", file=sys.stderr); return None

    def iso_to_ms(iso: str) -> Optional[int]:
        m = re.match(r"PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?", iso or "")
        if not m: return None
        h = int(m.group(1) or 0); mm = int(m.group(2) or 0); s = int(m.group(3) or 0)
        return (h*3600 + mm*60 + s) * 1000

    clean_title = _clean_text(title)
    clean_artist = _clean_text(artist)

    best_score = -1e9
    best_item = None

    for it in vids.get("items", []):
        sn = it.get("snippet", {})
        cd = it.get("contentDetails", {})
        vid = it.get("id")
        vtitle = sn.get("title", "")
        vchan = sn.get("channelTitle", "")
        dur_ms = iso_to_ms(cd.get("duration"))

        score = 0.0
        vtitle_clean = _clean_text(vtitle)
        vchan_clean = _clean_text(vchan)

        if clean_title and clean_title in vtitle_clean: score += 2.0
        if clean_artist and (clean_artist in vtitle_clean or clean_artist in vchan_clean): score += 2.0
        if "vevo" in vchan.lower() or "official" in vchan.lower(): score += 1.0
        if "official" in vtitle.lower(): score += 0.5
        if any(k in vtitle.lower() for k in ["cover","live","remix","slow","sped up","nightcore","8d"]): score -= 1.0
        score -= _duration_penalty_ms(duration_ms, dur_ms)

        candidate = {
            "youtube_video_id": vid,
            "youtube_url": f"https://www.youtube.com/watch?v={vid}",
            "youtube_title": vtitle,
            "youtube_channel": vchan,
            "youtube_duration_ms": dur_ms,
            "best_score": round(float(score), 3)
        }

        if score > best_score:
            best_score = score
            best_item = candidate

    return best_item

def map_spotify_rows_to_youtube(rows: List[Dict], sleep_s: float = 0.2,
                                min_score: Optional[float] = None) -> List[Dict]:
    youtube = yt_build()
    out = []
    for i, r in enumerate(rows, 1):
        title = r.get("title") or ""
        artist = r.get("artist") or ""
        duration_ms = r.get("duration_ms")
        best = yt_find_best_video_for_track(youtube, title, artist, duration_ms)

        mapped = dict(r)
        if best and (min_score is None or best["best_score"] >= min_score):
            mapped.update(best)
        else:
            mapped.update({
                "youtube_video_id": None, "youtube_url": None,
                "youtube_title": None, "youtube_channel": None,
                "youtube_duration_ms": None, "best_score": None
            })
        out.append(mapped)

        time.sleep(sleep_s)
        if i % 25 == 0:
            time.sleep(1.0)
    return out

# -----------------------------
# Output & CLI
# -----------------------------
def save_csv(rows: List[Dict], platform: str, genre: str, suffix: str = "") -> Path:
    if not rows:
        raise RuntimeError("No rows to save.")
    df = pd.DataFrame(rows)
    fname = OUTPUT_DIR / f"top50_{platform}_{genre.replace(' ', '').lower()}{suffix}.csv"
    df.to_csv(fname, index=False, quoting=csv.QUOTE_MINIMAL)
    return fname

def print_preview(rows: List[Dict], max_rows: int = 12):
    print("\nPreview:")
    for i, r in enumerate(rows[:max_rows], start=1):
        title = r.get("title") or r.get("youtube_title") or "<no title>"
        artist = r.get("artist") or r.get("youtube_channel") or "<unknown>"
        extra = f"  [score={r.get('best_score')}]" if r.get("best_score") is not None else ""
        print(f"{i:02d}. {title} — {artist}{extra}")
    if len(rows) > max_rows:
        print(f"... and {len(rows) - max_rows} more")

def prompt_platform() -> str:
    while True:
        p = input("Choose platform (spotify / youtube): ").strip().lower()
        if p in ("spotify", "youtube"):
            return p
        print("Please enter 'spotify' or 'youtube'.")

def prompt_genre() -> str:
    print("Available genres:", ", ".join(ALLOWED_GENRES))
    while True:
        g = input("Choose genre: ").strip()
        choices = [x for x in ALLOWED_GENRES if x.lower() == g.lower()]
        if choices:
            return choices[0]
        print("Please choose one of:", ", ".join(ALLOWED_GENRES))

def main():
    parser = argparse.ArgumentParser(description="Top 50 fetcher + YouTube mapper + SQLite dedupe")
    parser.add_argument("--platform", choices=["spotify","youtube"], help="Source platform")
    parser.add_argument("--genre", choices=ALLOWED_GENRES, help="Genre")
    parser.add_argument("--market", help="Spotify market (e.g. ZA, US, GB)")
    parser.add_argument("--map-to-youtube", action="store_true",
                        help="If set (and platform=spotify), map each track to best-match YouTube video")
    parser.add_argument("--min-score", type=float, default=None,
                        help="Only accept YouTube matches with score >= this value")
    parser.add_argument("--db", default=DEFAULT_DB, help=f"SQLite DB path (default: {DEFAULT_DB})")
    parser.add_argument("--force-refresh", action="store_true",
                        help="Reinsert and refresh mapping even if track already exists")
    args = parser.parse_args()

    # allow runtime market override
    global SPOTIFY_MARKET
    if args.market: SPOTIFY_MARKET = args.market.upper()

    platform = args.platform or prompt_platform()
    genre = args.genre or prompt_genre()

    try:
        # fetch
        if platform == "spotify":
            rows = fetch_spotify_top50(genre)
        else:
            rows = fetch_youtube_top50(genre)

        print_preview(rows)
        out_raw = save_csv(rows, platform, genre)
        print(f"\nSaved {len(rows)} rows to: {out_raw.resolve()}")

        # SQLite: insert raw rows
        conn = db_connect(args.db)
        with conn:
            for r in rows:
                db_upsert_track(conn, platform, genre, r)

        # map to YouTube
        if platform == "spotify" and args.map_to_youtube:
            print("\nMapping to YouTube videos (best matches)...")
            mapped = map_spotify_rows_to_youtube(rows, min_score=args.min_score)
            print_preview(mapped)
            out_map = save_csv(mapped, platform, genre, suffix="_with_youtube")
            print(f"Saved mapped rows to: {out_map.resolve()}")

            # persist mapping + backfill tracks.youtube_* columns
            with conn:
                for r in mapped:
                    if r.get("youtube_video_id"):
                        db_upsert_mapping(conn, r, r, r.get("best_score"))
                        if args.force_refresh or True:
                            conn.execute("""
                            UPDATE tracks
                               SET youtube_video_id = :yvid,
                                   youtube_url = :yurl
                             WHERE platform='spotify'
                               AND ( (isrc IS NOT NULL AND isrc=:isrc)
                                  OR (isrc IS NULL AND title_norm=:tn AND artist_norm=:an) )
                            """, {
                                "yvid": r.get("youtube_video_id"),
                                "yurl": r.get("youtube_url"),
                                "isrc": r.get("isrc"),
                                "tn": _norm(r.get("title")),
                                "an": _norm(r.get("artist")),
                            })

    except Exception as e:
        print(f"\nError: {e}", file=sys.stderr)
        sys.exit(1)

if __name__ == "__main__":
    main()
