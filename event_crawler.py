"""
ちかイベ (Chika-Ibe) - イベント情報自動収集・LLM構造化バッチ

機能概要:
1. 指定した自治体・観光協会・商業施設のWebページを取得し、本文テキストを抽出
2. Gemini API (Structured Outputs / Pydantic) を用いて、非構造化テキストから
   アプリのDBスキーマに準拠したイベント情報リストを自動抽出
3. 国土地理院ジオコーディングAPIを用いて、住所・施設名から緯度(lat)・経度(lng)を自動付与
4. 決定論的ID（ハッシュ）を生成し、Supabase の `events` テーブルへ重複なく Upsert

環境変数 (GitHub Secrets または .env):
  GEMINI_API_KEY
  SUPABASE_URL
  SUPABASE_SERVICE_ROLE_KEY  (※Supabaseの Secret key `sb_secret_...` を設定)
"""

import argparse
import hashlib
import json
import os
import re
import sys
import time
import urllib.parse
from datetime import date, datetime, timezone
from typing import Literal, Optional

import requests
from bs4 import BeautifulSoup
from dotenv import load_dotenv
from google import genai
from google.genai import types
from pydantic import BaseModel, Field

load_dotenv()

# ---------------------------------------------------------
# 1. 巡回ターゲット設定（流山市・柏市観光協会・松戸市のイベント一覧）
# ---------------------------------------------------------
CRAWL_TARGETS = [
    {
        "source_name": "柏市観光協会・イベント一覧",
        "url": "https://www.kankou-kashiwa.jp/event/",
        "default_area": "千葉県柏市",
    },
    {
        "source_name": "流山市・公式イベントカレンダー",
        "url": "https://www.city.nagareyama.chiba.jp/event_calendar.html",
        "default_area": "千葉県流山市",
    },
    {
        "source_name": "松戸市・公式イベントカレンダー",
        "url": "https://www.city.matsudo.chiba.jp/event/calendar/calendar.html",
        "default_area": "千葉県松戸市",
    },
]

# フロントエンドのフィルター選択肢と完全一致させるカテゴリ・タグ定義
CategoryType = Literal[
    "マルシェ・フリマ",
    "お祭り・季節イベント",
    "体験・ワークショップ",
    "音楽・ステージ",
    "商業施設イベント",
]

TagType = Literal[
    "子ども向け",
    "入場無料",
    "駐車場あり",
    "屋内・雨天OK",
    "予約不要",
]

HEADERS = {
    "User-Agent": "Mozilla/5.0 (compatible; ChikaIbeEventBot/1.0)"
}


# ---------------------------------------------------------
# 2. Gemini Structured Outputs 用 Pydantic スキーマ定義
# ---------------------------------------------------------
class ExtractedEvent(BaseModel):
    title: str = Field(description="イベントの正式名称（簡潔で分かりやすいタイトル）")
    start_date: str = Field(description="開催開始日 (YYYY-MM-DD形式)")
    end_date: str = Field(description="開催終了日 (YYYY-MM-DD形式。単日開催ならstart_dateと同じ値)")
    start_time: str = Field(default="10:00", description="開始時刻 (HH:MM形式。不明な場合は10:00)")
    end_time: str = Field(default="16:00", description="終了時刻 (HH:MM形式。不明な場合は16:00)")
    venue_name: str = Field(description="開催会場名・施設名（例：南流山中央公園、〇〇ショッピングセンター）")
    address: str = Field(description="会場の住所（都道府県・市区町村から記載。本文に詳細がなければdefault_areaと施設名を補完）")
    categories: list[CategoryType] = Field(
        description="最も当てはまるイベントカテゴリ（1〜2個選択）"
    )
    tags: list[TagType] = Field(
        default_factory=list,
        description="本文から読み取れる条件タグ（該当するもののみ選択）",
    )
    weather_policy: str = Field(
        default="詳細は公式サイトをご確認ください",
        description="雨天時の開催可否・対応（例：小雨決行・荒天中止、屋内開催のため雨天決行）",
    )
    summary: str = Field(
        description="イベントの内容・見どころ・対象者などを80〜150文字程度で要約した説明文"
    )
    detail_url: Optional[str] = Field(
        default=None,
        description="個別イベントの詳細ページURLが本文・リンク内にあれば記載。なければnull",
    )


class ExtractedEventList(BaseModel):
    events: list[ExtractedEvent] = Field(
        default_factory=list,
        description="Webページから抽出された今後のローカルイベント一覧",
    )


# ---------------------------------------------------------
# 3. Webページ取得＆HTMLテキストクレンジング
# ---------------------------------------------------------
def fetch_and_clean_html(url: str, max_chars: int = 16000) -> str:
    response = requests.get(url, headers=HEADERS, timeout=(5, 10))
    response.raise_for_status()
    response.encoding = response.apparent_encoding

    soup = BeautifulSoup(response.text, "html.parser")

    for tag in soup(["script", "style", "noscript", "iframe", "svg", "header", "footer", "nav", "aside"]):
        tag.decompose()

    raw_text = soup.get_text(separator="\n")
    lines = [re.sub(r"\s+", " ", line).strip() for line in raw_text.splitlines()]
    cleaned_text = "\n".join(line for line in lines if line)

    return cleaned_text[:max_chars]


# ---------------------------------------------------------
# 4. Gemini API による構造化イベント抽出
# ---------------------------------------------------------
def extract_events_with_gemini(
    page_text: str,
    source_url: str,
    default_area: str,
    reference_date: date,
) -> list[ExtractedEvent]:
    api_key = os.environ.get("GEMINI_API_KEY")
    if not api_key:
        raise RuntimeError("環境変数 GEMINI_API_KEY が設定されていません。")

    client = genai.Client(
        api_key=api_key,
        http_options=types.HttpOptions(timeout=45000),
    )

    prompt = f"""
あなたは地域のローカルイベント情報を整理する専門のデータエンジニアです。
以下のWebページテキストから、週末や休日に家族・個人でお出かけしやすいイベント（マルシェ、お祭り、ワークショップ、音楽ステージ、展示・体験イベント等）を優先して最大15件まで抽出し、指定されたJSONスキーマに従って出力してください。

【抽出ルール】
- 基準日（本日）: {reference_date.isoformat()}
- すでに終了している過去のイベントや、乳幼児健診・定例の介護教室などの行政手続き系は除外し、基準日以降に開催されるお出かけイベントのみを最大15件抽出してください。
- 年（YYYY）の記載が省略されている日付（例：「12月12日(土)」）は、基準日を参考に最も適切な西暦年を補完してください。
- 住所に都道府県・市区町村が書かれていない場合は、デフォルトエリア「{default_area}」を補完してください。
- イベント情報が見当たらないページの場合は、空のリスト `events: []` を返してください。
- ページURL: {source_url}

【Webページ本文】
{page_text}
"""

    response = client.models.generate_content(
        model="gemini-3.5-flash-lite",
        contents=prompt,
        config=types.GenerateContentConfig(
            response_mime_type="application/json",
            response_schema=ExtractedEventList,
            temperature=0.1,
        ),
    )

    if not response.text:
        return []

    parsed = ExtractedEventList.model_validate_json(response.text)
    return parsed.events[:15]


# ---------------------------------------------------------
# 5. 国土地理院API ジオコーディング＆ID生成（キャッシュ付き高速版）
# ---------------------------------------------------------
_GEOCODE_CACHE: dict[str, tuple[float, float] | None] = {}


def geocode_with_gsi(address: str, venue_name: str, default_area: str) -> tuple[float, float] | None:
    queries = [
        address,
        f"{default_area} {venue_name}",
        default_area,
    ]
    unique_queries = list(dict.fromkeys(q.strip() for q in queries if q and q.strip()))

    for q in unique_queries:
        if q in _GEOCODE_CACHE:
            cached = _GEOCODE_CACHE[q]
            if cached is not None:
                return cached
            continue

        try:
            encoded = urllib.parse.quote(q)
            url = f"https://msearch.gsi.go.jp/address-search/AddressSearch?q={encoded}"
            res = requests.get(url, timeout=(4, 6))
            res.raise_for_status()
            data = res.json()
            if isinstance(data, list) and len(data) > 0:
                lng, lat = data[0]["geometry"]["coordinates"]
                coords = (round(float(lat), 6), round(float(lng), 6))
                _GEOCODE_CACHE[q] = coords
                return coords
            _GEOCODE_CACHE[q] = None
        except Exception as e:
            print(f"    [WARN] ジオコーディング通信エラー ({q}): {e}", flush=True)
        finally:
            time.sleep(0.15)

    return None


def generate_event_id(start_date: str, title: str, venue_name: str) -> str:
    raw_key = f"{start_date}_{title.strip()}_{venue_name.strip()}"
    digest = hashlib.sha256(raw_key.encode("utf-8")).hexdigest()[:12]
    compact_date = start_date.replace("-", "")
    return f"evt_{compact_date}_{digest}"


# ---------------------------------------------------------
# 6. Supabase Upsert 処理 & バッチメイン実行
# ---------------------------------------------------------
def upsert_to_supabase(records: list[dict]) -> int:
    from supabase import Client, create_client

    supabase_url = os.environ.get("SUPABASE_URL")
    supabase_key = os.environ.get("SUPABASE_SERVICE_ROLE_KEY")
    if not supabase_url or not supabase_key:
        raise RuntimeError("環境変数 SUPABASE_URL / SUPABASE_SERVICE_ROLE_KEY が設定されていません。")

    supabase: Client = create_client(supabase_url, supabase_key)
    res = supabase.table("events").upsert(records, on_conflict="id").execute()
    return len(res.data) if res.data else 0


def run_pipeline(dry_run: bool = False):
    if not os.environ.get("GEMINI_API_KEY"):
        raise RuntimeError("GitHub Secrets の GEMINI_API_KEY が未設定です。")
    if not dry_run and (not os.environ.get("SUPABASE_URL") or not os.environ.get("SUPABASE_SERVICE_ROLE_KEY")):
        raise RuntimeError("GitHub Secrets の SUPABASE_URL または SUPABASE_SERVICE_ROLE_KEY が未設定です。")

    today = date.today()
    print(f"=== ちかイベ 自動収集バッチ開始 (基準日: {today.isoformat()}, dry_run={dry_run}) ===")

    all_db_records: list[dict] = []
    error_count = 0

    for target in CRAWL_TARGETS:
        source_name = target["source_name"]
        url = target["url"]
        default_area = target["default_area"]

        print(f"\n[1/3] ページ取得中: {source_name} ({url})")
        try:
            cleaned_text = fetch_and_clean_html(url)
            print(f"  -> 本文抽出完了 ({len(cleaned_text)} 文字)")
        except Exception as e:
            print(f"  [ERROR] ページ取得失敗のためスキップ: {e}")
            error_count += 1
            continue

        print(f"[2/3] Gemini API でイベント情報を構造化抽出中...")
        try:
            extracted_list = extract_events_with_gemini(
                page_text=cleaned_text,
                source_url=url,
                default_area=default_area,
                reference_date=today,
            )
            print(f"  -> {len(extracted_list)} 件のイベント候補を抽出")
        except Exception as e:
            print(f"  [ERROR] LLM抽出失敗のためスキップ: {e}")
            error_count += 1
            continue

        print(f"[3/3] 国土地理院APIでジオコーディング＆レコード整形中...")
        for ev in extracted_list:
            coords = geocode_with_gsi(ev.address, ev.venue_name, default_area)
            if not coords:
                print(f"  [SKIP] 緯度経度を特定できずスキップ: {ev.title} ({ev.address})")
                continue

            lat, lng = coords
            event_id = generate_event_id(ev.start_date, ev.title, ev.venue_name)

            record = {
                "id": event_id,
                "title": ev.title,
                "start_date": ev.start_date,
                "end_date": ev.end_date,
                "start_time": ev.start_time,
                "end_time": ev.end_time,
                "venue_name": ev.venue_name,
                "address": ev.address,
                "lat": lat,
                "lng": lng,
                "categories": ev.categories,
                "tags": ev.tags,
                "weather_policy": ev.weather_policy,
                "summary": ev.summary,
                "source_url": ev.detail_url or url,
                "updated_at": datetime.now(timezone.utc).isoformat(),
            }
            all_db_records.append(record)
            print(f"  [OK] {ev.start_date} | {ev.title} -> ({lat}, {lng})")

    deduped_records = list({r["id"]: r for r in all_db_records}.values())
    print(f"\n=== 抽出・ジオコーディング完了: 合計 {len(deduped_records)} 件 ===")

    if not deduped_records:
        print("登録対象のイベントが0件のため終了します。")
        if error_count == len(CRAWL_TARGETS):
            sys.exit(1)
        return

    if dry_run:
        print("\n--- [DRY-RUN 出力プレビュー] ---")
        print(json.dumps(deduped_records, ensure_ascii=False, indent=2))
        print("--- DBへの書き込みはスキップしました ---")
    else:
        inserted_count = upsert_to_supabase(deduped_records)
        print(f"[SUCCESS] Supabase `events` テーブルへ {inserted_count} 件を Upsert しました！")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="ローカルイベント自動収集・LLM構造化バッチ")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Supabaseへの書き込みを行わず、抽出とジオコーディングの結果のみ表示する",
    )
    args = parser.parse_args()
    run_pipeline(dry_run=args.dry_run)
