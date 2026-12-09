"""
ちかイベ (Chika-Ibe) - イベント情報自動収集・LLM構造化バッチ

機能概要:
1. 指定した自治体・観光協会・商業施設・地域メディアのWebページを取得し、本文テキストを抽出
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
# 1. 巡回対象サイト設定（静的HTMLで確実に取得できるページ）
# ---------------------------------------------------------
CRAWL_TARGETS = [
    {
        "source_name": "流山おおたかの森S・C・イベント一覧",
        "url": "https://www.otakanomori-sc.com/event/",
        "default_area": "千葉県流山市おおたかの森南1-5-1",
    },
    {
        "source_name": "号外NET 流山市・野田市（イベント）",
        "url": "https://nagareyama-noda.goguynet.jp/category/cat_event/",
        "default_area": "千葉県流山市",
    },
    {
        "source_name": "柏市観光協会・イベント一覧",
        "url": "https://www.kankou-kashiwa.jp/event/",
        "default_area": "千葉県柏市",
    },
    {
        "source_name": "松戸市・公式イベントカレンダー",
        "url": "https://www.city.matsudo.chiba.jp/event/calendar/calendar.html",
        "default_area": "千葉県松戸市",
    },
]

# ---------------------------------------------------------
# 2. LLM出力用スキーマ定義（フロントエンドのフィルターと完全一致）
# ---------------------------------------------------------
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


class ExtractedEvent(BaseModel):
    title: str = Field(description="イベント名")
    start_date: str = Field(description="開催開始日 (YYYY-MM-DD形式)")
    end_date: str = Field(description="開催終了日 (YYYY-MM-DD形式、単日の場合はstart_dateと同じ)")
    start_time: Optional[str] = Field(default="10:00", description="開始時刻 (HH:MM形式、不明時は10:00)")
    end_time: Optional[str] = Field(default="16:00", description="終了時刻 (HH:MM形式、不明時は16:00)")
    venue_name: str = Field(description="開催会場名・施設名")
    address: str = Field(description="会場の住所（都道府県・市区町村から記載）")
    categories: list[CategoryType] = Field(description="該当するカテゴリ（1〜2個）")
    tags: list[TagType] = Field(default_factory=list, description="本文から読み取れるこだわり条件タグ")
    weather_policy: Optional[str] = Field(default="詳細は公式サイトをご確認ください", description="雨天時の対応")
    summary: str = Field(description="イベント内容の簡潔な要約（80〜140文字程度）")
    detail_url: Optional[str] = Field(default=None, description="個別詳細ページのURL（あれば）")


class ExtractedEventList(BaseModel):
    events: list[ExtractedEvent] = Field(default_factory=list)


# ---------------------------------------------------------
# 3. Webページ取得＆HTMLテキストクリーニング
# ---------------------------------------------------------
def fetch_and_clean_html(url: str, max_chars: int = 8000) -> str:
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
    }
    res = requests.get(url, headers=headers, timeout=(5, 12))
    res.raise_for_status()
    if res.apparent_encoding:
        res.encoding = res.apparent_encoding

    soup = BeautifulSoup(res.text, "html.parser")
    for tag in soup(["script", "style", "noscript", "iframe", "svg", "nav", "footer", "header", "aside"]):
        tag.decompose()

    # mainタグに十分な本文があれば優先し、短すぎる場合はbody全体を使う
    main_area = soup.find("main")
    if main_area:
        main_lines = [line.strip() for line in main_area.get_text(separator="\n").splitlines() if line.strip()]
        main_text = "\n".join(main_lines)
        if len(main_text) >= 500:
            return main_text[:max_chars]

    body_area = soup.body or soup
    lines = [line.strip() for line in body_area.get_text(separator="\n").splitlines() if line.strip()]
    cleaned = "\n".join(lines)
    return cleaned[:max_chars]


# ---------------------------------------------------------
# 4. Gemini API による構造化イベント抽出（混雑時の自動リトライ＆モデル切替付き）
# ---------------------------------------------------------
CANDIDATE_MODELS = [
    "gemini-3.8-flash",
    "gemini-3.5-flash",
    "gemini-3.5-flash-lite",
]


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
以下のWebページテキストから、週末や休日に家族・個人でお出かけしやすいイベント（マルシェ、お祭り、ワークショップ、音楽ステージ、商業施設イベント、イルミネーション、展示等）を優先して最大15件まで抽出し、指定されたJSONスキーマに従って出力してください。

【抽出ルール】
- 基準日（本日）: {reference_date.isoformat()}
- すでに開催終了している過去のイベントや、開店・閉店ニュースのみの非イベント記事、行政手続き系（健診・介護教室など）は除外してください。
- 基準日以降に開催されるイベント、または基準日現在で開催中の期間イベント（例：11月〜2月のイルミネーションやマーケット等）を抽出してください。
- 年（YYYY）の記載が省略されている日付（例：「12月12日(土)」）は、基準日を参考に最も適切な西暦年を補完してください（12月基準で1月〜2月開催なら翌年）。
- 住所に都道府県・市区町村が書かれていない場合は、デフォルトエリア「{default_area}」を補完してください。
- イベント情報が見当たらないページの場合は、空のリスト `events: []` を返してください。
- ページURL: {source_url}

【Webページ本文】
{page_text}
"""

    last_error = None
    for model_name in CANDIDATE_MODELS:
        for attempt in range(3):
            try:
                response = client.models.generate_content(
                    model=model_name,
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
                print(f"  -> 使用モデル: {model_name}", flush=True)
                time.sleep(1.5)
                return parsed.events[:15]
            except Exception as e:
                last_error = e
                err_str = str(e)
                if "503" in err_str or "429" in err_str or "UNAVAILABLE" in err_str:
                    wait_sec = 5 * (2 ** attempt)
                    print(f"  [RETRY] {model_name} が混雑中のため {wait_sec}秒 待機して再試行します...", flush=True)
                    time.sleep(wait_sec)
                    continue
                break

    raise RuntimeError(f"全候補モデルで抽出に失敗しました: {last_error}")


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

    raw_url = os.environ.get("SUPABASE_URL", "").strip()
    supabase_key = os.environ.get("SUPABASE_SERVICE_ROLE_KEY", "").strip()
    if not raw_url or not supabase_key:
        raise RuntimeError("環境変数 SUPABASE_URL / SUPABASE_SERVICE_ROLE_KEY が設定されていません。")

    # Data API画面からコピーした際に末尾へ /rest/v1 が付いている場合は自動除去
    supabase_url = re.sub(r"/rest/v1/?$", "", raw_url).rstrip("/")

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
