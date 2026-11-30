import os
import json
import time
from datetime import datetime, timezone
import requests
import psycopg2
from psycopg2.extras import execute_values
from dotenv import load_dotenv

load_dotenv()
DB_URL = os.getenv("DB_URL")

if not DB_URL:
    raise ValueError("HATA: .env dosyasında DB_URL bulunamadı!")

STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange"

HEADERS = {
    "User-Agent": "WikimediaBI_AcademicProject/1.0 (TrabzonUniv_YBS; contact@example.com)"
}

def insert_batch(conn, batch):
    if not batch:
        return
    query = """
        INSERT INTO Fact_Edits (wiki_code, sayfa_basligi, kullanici_adi, bot_mu, islem_turu, bayt_farki, zaman_damgasi)
        VALUES %s
    """
    with conn.cursor() as cur:
        execute_values(cur, query, batch)
    conn.commit()

def start_streaming():
    print("Neon veritabanına güvenli bağlantı kuruluyor...")
    conn = psycopg2.connect(DB_URL)
    print("Bağlantı başarılı! Wikimedia canlı akışı dinleniyor (Durdurmak için CTRL+C)...\n")

    batch = []
    batch_size = 25
    total_inserted = 0

    while True:
        try:
            with requests.get(STREAM_URL, headers=HEADERS, stream=True, timeout=30) as response:
                for line in response.iter_lines(decode_unicode=True):
                    if not line or not line.startswith("data: "):
                        continue

                    try:
                        data = json.loads(line[6:])
                    except json.JSONDecodeError:
                        continue

                    if data.get("namespace") != 0 or data.get("type") not in ("edit", "new"):
                        continue

                    wiki_code = data.get("wiki", "unknown")
                    title = data.get("title", "")[:500]
                    user = data.get("user", "Anonymous")[:150]
                    is_bot = bool(data.get("bot", False))
                    edit_type = data.get("type", "edit")

                    length_info = data.get("length") or {}
                    old_len = length_info.get("old") or 0
                    new_len = length_info.get("new") or 0
                    byte_diff = new_len - old_len

                    ts = data.get("timestamp")
                    dt = datetime.fromtimestamp(ts, tz=timezone.utc) if ts else datetime.now(timezone.utc)

                    batch.append((wiki_code, title, user, is_bot, edit_type, byte_diff, dt))

                    if len(batch) >= batch_size:
                        insert_batch(conn, batch)
                        total_inserted += len(batch)
                        print(f"[{datetime.now().strftime('%H:%M:%S')}] +{len(batch)} canlı kayıt yazıldı. (Toplam: {total_inserted} | Son: {wiki_code} - {title[:35]})")
                        batch.clear()

        except Exception as e:
            print(f"Akışta geçici kesinti ({e}), 3 saniye içinde yeniden bağlanılıyor...")
            time.sleep(3)
            if conn.closed:
                conn = psycopg2.connect(DB_URL)

if __name__ == "__main__":
    start_streaming()