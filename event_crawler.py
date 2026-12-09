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
import unicodedata
import urllib.parse
from datetime import date, datetime, timedelta, timezone
from typing import Literal, Optional

import requests
from bs4 import BeautifulSoup
from dotenv import load_dotenv
from google import genai
from google.genai import types
from pydantic import BaseModel, Field

load_dotenv()

JST = timezone(timedelta(hours=9))


def get_jst_today() -> date:
    """GitHub Actions (UTC) 上でも日本時間基準の当日日付を取得する。"""
    return datetime.now(JST).date()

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
    start_time: Optional[str] = Field(default=None, description="開始時刻 (HH:MM形式。本文に記載がない場合はnullとし、推測で埋めない)")
    end_time: Optional[str] = Field(default=None, description="終了時刻 (HH:MM形式。本文に記載がない場合はnullとし、推測で埋めない)")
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
# 3. Webページ取得＆HTMLテキストクリーニング（個別詳細URL保持）
# ---------------------------------------------------------
def _annotate_links_in_soup(soup: BeautifulSoup, base_url: str) -> None:
    """<a>タグを [リンクテキスト](絶対URL) 形式へ変換し、LLMが詳細URLを抽出できるようにする。"""
    for a_tag in soup.find_all("a", href=True):
        raw_href = (a_tag.get("href") or "").strip()
        if not raw_href or raw_href.startswith(("#", "javascript:", "mailto:", "tel:")):
            continue

        abs_url = urllib.parse.urljoin(base_url, raw_href)
        parsed = urllib.parse.urlparse(abs_url)
        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            continue

        link_text = re.sub(r"\s+", " ", a_tag.get_text(" ", strip=True)).strip()
        if not link_text:
            continue

        if link_text == abs_url:
            a_tag.replace_with(f" {abs_url} ")
        else:
            a_tag.replace_with(f" [{link_text}]({abs_url}) ")


def fetch_and_clean_html(url: str, max_chars: int = 12000) -> str:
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

    _annotate_links_in_soup(soup, url)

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
DEFAULT_CANDIDATE_MODELS = [
    "gemini-3.8-flash",
    "gemini-3.5-flash",
    "gemini-3.5-flash-lite",
]


def get_candidate_models() -> list[str]:
    """環境変数 GEMINI_MODELS（カンマ区切り）があれば優先し、未設定時はデフォルトを使用。"""
    raw = os.environ.get("GEMINI_MODELS", "").strip()
    if raw:
        models = [m.strip() for m in raw.split(",") if m.strip()]
        if models:
            return models
    return list(DEFAULT_CANDIDATE_MODELS)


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
- 基準日（本日・日本時間）: {reference_date.isoformat()}
- すでに開催終了している過去のイベントや、開店・閉店ニュースのみの非イベント記事、行政手続き系（健診・介護教室など）は除外してください。
- 基準日以降に開催されるイベント、または基準日現在で開催中の期間イベント（例：11月〜2月のイルミネーションやマーケット等）を抽出してください。
- `start_date` と `end_date` は必ず `YYYY-MM-DD` 形式で出力し、`end_date` は `start_date` 以降の日付にしてください。
- 開催時刻（`start_time` / `end_time`）が本文に明記されていない場合は、推測で埋めず `null` を返してください。
- 年（YYYY）の記載が省略されている日付（例：「12月12日(土)」）は、基準日を参考に最も適切な西暦年を補完してください（12月基準で1月〜2月開催なら翌年）。
- 住所に都道府県・市区町村が書かれていない場合は、デフォルトエリア「{default_area}」を補完してください。
- 本文中には `[リンクテキスト](絶対URL)` 形式でリンクが含まれています。各イベントの個別詳細ページURLがある場合は必ず `detail_url` にその絶対URLを設定してください（一覧ページURLや無関係なリンクは設定しないでください）。
- イベント情報が見当たらないページの場合は、空のリスト `events: []` を返してください。
- ページURL: {source_url}

【Webページ本文】
{page_text}
"""

    candidate_models = get_candidate_models()
    last_error = None
    for model_name in candidate_models:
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
# 5. 主要施設座標辞書・国土地理院API ジオコーディング＆ID生成
# ---------------------------------------------------------
def normalize_key_text(text: str) -> str:
    """表記ゆれ（全角/半角・空白・中黒・括弧等）を吸収した比較・ID生成用キーへ正規化する。"""
    if not text:
        return ""
    nfkc = unicodedata.normalize("NFKC", str(text)).lower()
    return re.sub(r"[\s・･\-ー―‐_./／()（）\[\]［］「」『』【】!！?？&＆:：,、。]+", "", nfkc)


# 国土地理院APIが施設名単体で解決しにくい対象エリア主要施設の座標辞書
KNOWN_VENUE_COORDS: dict[str, tuple[float, float]] = {
    # 流山市
    "流山おおたかの森SC": (35.871600, 139.925500),
    "おおたかの森SC": (35.871600, 139.925500),
    "FLAPS": (35.871200, 139.924800),
    "こかげテラス": (35.872100, 139.926100),
    "森のまち広場": (35.871900, 139.925200),
    "スターツおおたかの森ホール": (35.872600, 139.925000),
    "南流山中央公園": (35.835900, 139.901200),
    "南流山センター": (35.838000, 139.905000),
    "流山市生涯学習センター": (35.859400, 139.914800),
    "流山エルズ": (35.859400, 139.914800),
    "キッコーマンアリーナ": (35.862300, 139.914700),
    "流山市民総合体育館": (35.862300, 139.914700),
    "流山市文化会館": (35.856200, 139.902200),
    "杜のアトリエ黎明": (35.853200, 139.903800),
    "一茶双樹記念館": (35.855100, 139.901800),
    # 柏市
    "柏の葉T-SITE": (35.894600, 139.951900),
    "ららぽーと柏の葉": (35.893300, 139.952200),
    "柏の葉公園": (35.895500, 139.941000),
    "セブンパークアリオ柏": (35.839800, 140.008500),
    "柏高島屋ステーションモール": (35.862100, 139.970200),
    "モラージュ柏": (35.886100, 139.973500),
    "柏市民文化会館": (35.874800, 139.974200),
    "パレット柏": (35.861500, 139.972200),
    "アミュゼ柏": (35.863200, 139.976000),
    "道の駅しょうなん": (35.856100, 140.025200),
    # 松戸市
    "テラスモール松戸": (35.819500, 139.932800),
    "21世紀の森と広場": (35.816800, 139.946100),
    "森のホール21": (35.812600, 139.948200),
    "松戸南部市場": (35.788900, 139.914500),
    "キテミテマツド": (35.783400, 139.898100),
    "プラーレ松戸": (35.784800, 139.902400),
    "戸定が丘歴史公園": (35.778200, 139.899800),
    "戸定邸": (35.778200, 139.899800),
    "松戸市民劇場": (35.785900, 139.897500),
    # 三郷市周辺
    "ららぽーと新三郷": (35.859400, 139.865800),
    "におどりプラザ": (35.812400, 139.879800),
    "三郷市文化会館": (35.839700, 139.872500),
}

_NORMALIZED_KNOWN_VENUES: list[tuple[str, str, tuple[float, float]]] = sorted(
    [(normalize_key_text(name), name, coords) for name, coords in KNOWN_VENUE_COORDS.items()],
    key=lambda x: len(x[0]),
    reverse=True,
)

_GEOCODE_CACHE: dict[str, tuple[float, float] | None] = {}


def lookup_known_venue_coords(venue_name: str, address: str = "") -> tuple[float, float] | None:
    """主要施設ローカル辞書から正確な座標を高速検索する（長い施設名を優先一致）。"""
    haystack = normalize_key_text(f"{venue_name} {address}")
    if not haystack:
        return None
    for norm_name, _, coords in _NORMALIZED_KNOWN_VENUES:
        if norm_name and norm_name in haystack:
            return coords
    return None


def geocode_with_gsi(address: str, venue_name: str, default_area: str) -> tuple[float, float] | None:
    # 1. 主要施設辞書に一致する場合はAPI通信なしで正確な座標を返す
    known_coords = lookup_known_venue_coords(venue_name, address)
    if known_coords is not None:
        return known_coords

    # 2. 国土地理院 住所検索APIへ優先順で問い合わせ
    queries = [
        ("address", address),
        ("area_venue", f"{default_area} {venue_name}"),
        ("default_area", default_area),
    ]
    seen_queries: set[str] = set()

    for query_kind, raw_q in queries:
        q = (raw_q or "").strip()
        if not q or q in seen_queries:
            continue
        seen_queries.add(q)

        if q in _GEOCODE_CACHE:
            cached = _GEOCODE_CACHE[q]
            if cached is not None:
                if query_kind == "default_area":
                    print(f"    [WARN] 詳細位置を特定できずエリア代表点へフォールバック: {venue_name} -> {q}", flush=True)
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
                if query_kind == "default_area":
                    print(f"    [WARN] 詳細位置を特定できずエリア代表点へフォールバック: {venue_name} -> {q}", flush=True)
                return coords
            _GEOCODE_CACHE[q] = None
        except Exception as e:
            print(f"    [WARN] ジオコーディング通信エラー ({q}): {e}", flush=True)
        finally:
            time.sleep(0.15)

    return None


def generate_event_id(start_date: str, title: str, venue_name: str) -> str:
    """表記ゆれを吸収した決定論的ハッシュIDを生成し、日次再クロール時の重複登録を防ぐ。"""
    norm_title = normalize_key_text(title) or title.strip()
    norm_venue = normalize_key_text(venue_name) or venue_name.strip()
    raw_key = f"{start_date}_{norm_title}_{norm_venue}"
    digest = hashlib.sha256(raw_key.encode("utf-8")).hexdigest()[:12]
    compact_date = start_date.replace("-", "")
    return f"evt_{compact_date}_{digest}"


def parse_iso_date(raw_value: Optional[str]) -> Optional[date]:
    """YYYY-MM-DD 形式の日付文字列を厳密にパースする。"""
    if not raw_value or not isinstance(raw_value, str):
        return None
    cleaned = raw_value.strip()
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", cleaned):
        return None
    try:
        return date.fromisoformat(cleaned)
    except ValueError:
        return None


def normalize_time_str(raw_value: Optional[str]) -> Optional[str]:
    """HH:MM (または H:MM) 形式を検証し、HH:MM へ正規化する。不正値は None。"""
    if not raw_value or not isinstance(raw_value, str):
        return None
    m = re.fullmatch(r"\s*(\d{1,2}):(\d{2})\s*", raw_value)
    if not m:
        return None
    hour, minute = int(m.group(1)), int(m.group(2))
    if 0 <= hour <= 23 and 0 <= minute <= 59:
        return f"{hour:02d}:{minute:02d}"
    return None


def sanitize_http_url(raw_url: Optional[str], fallback_url: str) -> str:
    """http/https の絶対URLのみ許可し、相対URLは解決・不正URLは fallback_url に戻す。"""
    if not raw_url or not isinstance(raw_url, str):
        return fallback_url
    candidate = raw_url.strip()
    if not candidate or candidate.lower().startswith(("javascript:", "data:", "vbscript:", "mailto:", "tel:")):
        return fallback_url
    resolved = urllib.parse.urljoin(fallback_url, candidate)
    parsed = urllib.parse.urlparse(resolved)
    if parsed.scheme in ("http", "https") and parsed.netloc:
        return resolved
    return fallback_url


def validate_and_normalize_event(
    ev: ExtractedEvent,
    source_url: str,
    default_area: str,
    today: date,
) -> Optional[dict]:
    """LLM抽出結果をレコード単位で検証・正規化する。不正または過去イベントは None を返す。"""
    title = (ev.title or "").strip()
    venue_name = (ev.venue_name or "").strip()
    if not title or not venue_name:
        print(f"  [SKIP] 必須項目（タイトルまたは会場名）が欠落: title={title!r}, venue={venue_name!r}", flush=True)
        return None

    start_dt = parse_iso_date(ev.start_date)
    if start_dt is None:
        print(f"  [SKIP] 不正な start_date のためスキップ: {title} (start_date={ev.start_date!r})", flush=True)
        return None

    end_dt = parse_iso_date(ev.end_date)
    if end_dt is None:
        print(f"  [WARN] end_date が不正なため start_date で補完: {title} (end_date={ev.end_date!r})", flush=True)
        end_dt = start_dt
    elif end_dt < start_dt:
        print(f"  [WARN] end_date < start_date のため start_date に補正: {title} ({start_dt}〜{end_dt})", flush=True)
        end_dt = start_dt

    if end_dt < today:
        print(f"  [SKIP] 開催終了済みイベントのため除外: {title} (end_date={end_dt.isoformat()})", flush=True)
        return None

    start_time = normalize_time_str(ev.start_time)
    end_time = normalize_time_str(ev.end_time)
    address = (ev.address or "").strip() or default_area
    resolved_url = sanitize_http_url(ev.detail_url, source_url)

    return {
        "title": title,
        "start_date": start_dt.isoformat(),
        "end_date": end_dt.isoformat(),
        "start_time": start_time,
        "end_time": end_time,
        "venue_name": venue_name,
        "address": address,
        "categories": list(dict.fromkeys(ev.categories)) if ev.categories else ["商業施設イベント"],
        "tags": list(dict.fromkeys(ev.tags)) if ev.tags else [],
        "weather_policy": (ev.weather_policy or "").strip() or "詳細は公式サイトをご確認ください",
        "summary": (ev.summary or "").strip(),
        "source_url": resolved_url,
    }


# ---------------------------------------------------------
# 6. Supabase Upsert / 過去イベントクリーンアップ & バッチメイン実行
# ---------------------------------------------------------
def get_supabase_client():
    from supabase import Client, create_client

    raw_url = os.environ.get("SUPABASE_URL", "").strip()
    supabase_key = os.environ.get("SUPABASE_SERVICE_ROLE_KEY", "").strip()
    if not raw_url or not supabase_key:
        raise RuntimeError("環境変数 SUPABASE_URL / SUPABASE_SERVICE_ROLE_KEY が設定されていません。")

    # Data API画面からコピーした際に末尾へ /rest/v1 が付いている場合は自動除去
    supabase_url = re.sub(r"/rest/v1/?$", "", raw_url).rstrip("/")
    client: Client = create_client(supabase_url, supabase_key)
    return client


def upsert_to_supabase(records: list[dict]) -> int:
    supabase = get_supabase_client()
    res = supabase.table("events").upsert(records, on_conflict="id").execute()
    return len(res.data) if res.data else 0


def cleanup_past_events(today: date) -> int:
    """開催終了日 (end_date) が基準日 (JST当日) より前のレコードをDBから自動削除する。"""
    supabase = get_supabase_client()
    res = supabase.table("events").delete().lt("end_date", today.isoformat()).execute()
    return len(res.data) if res.data else 0


def run_pipeline(dry_run: bool = False):
    if not os.environ.get("GEMINI_API_KEY"):
        raise RuntimeError("GitHub Secrets の GEMINI_API_KEY が未設定です。")
    if not dry_run and (not os.environ.get("SUPABASE_URL") or not os.environ.get("SUPABASE_SERVICE_ROLE_KEY")):
        raise RuntimeError("GitHub Secrets の SUPABASE_URL または SUPABASE_SERVICE_ROLE_KEY が未設定です。")

    today = get_jst_today()
    print(f"=== ちかイベ 自動収集バッチ開始 (基準日[JST]: {today.isoformat()}, dry_run={dry_run}) ===")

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

        print(f"[3/3] バリデーション＆国土地理院APIでジオコーディング中...")
        for ev in extracted_list:
            normalized = validate_and_normalize_event(ev, url, default_area, today)
            if not normalized:
                continue

            coords = geocode_with_gsi(normalized["address"], normalized["venue_name"], default_area)
            if not coords:
                print(f"  [SKIP] 緯度経度を特定できずスキップ: {normalized['title']} ({normalized['address']})")
                continue

            lat, lng = coords
            event_id = generate_event_id(
                normalized["start_date"],
                normalized["title"],
                normalized["venue_name"],
            )

            record = {
                "id": event_id,
                **normalized,
                "lat": lat,
                "lng": lng,
                "updated_at": datetime.now(timezone.utc).isoformat(),
            }
            all_db_records.append(record)
            date_label = (
                f"{normalized['start_date']}〜{normalized['end_date']}"
                if normalized["end_date"] != normalized["start_date"]
                else normalized["start_date"]
            )
            print(f"  [OK] {date_label} | {normalized['title']} -> ({lat}, {lng}) | {normalized['source_url']}")

    deduped_records = list({r["id"]: r for r in all_db_records}.values())
    print(f"\n=== 抽出・ジオコーディング完了: 合計 {len(deduped_records)} 件 ===")

    if dry_run:
        if deduped_records:
            print("\n--- [DRY-RUN 出力プレビュー] ---")
            print(json.dumps(deduped_records, ensure_ascii=False, indent=2))
        print(f"--- [DRY-RUN] DB書き込みおよび end_date < {today.isoformat()} の過去イベント削除をスキップしました ---")
        if not deduped_records and error_count == len(CRAWL_TARGETS):
            sys.exit(1)
        return

    if deduped_records:
        inserted_count = upsert_to_supabase(deduped_records)
        print(f"[SUCCESS] Supabase `events` テーブルへ {inserted_count} 件を Upsert しました！")
    else:
        print("登録対象のイベントが0件のため Upsert をスキップします。")

    try:
        deleted_count = cleanup_past_events(today)
        print(f"[CLEANUP] 終了済みイベント (end_date < {today.isoformat()}) を {deleted_count} 件削除しました。")
    except Exception as e:
        print(f"[WARN] 過去イベント削除に失敗しました: {e}")

    if not deduped_records and error_count == len(CRAWL_TARGETS):
        sys.exit(1)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="ローカルイベント自動収集・LLM構造化バッチ")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Supabaseへの書き込みを行わず、抽出とジオコーディングの結果のみ表示する",
    )
    args = parser.parse_args()
    run_pipeline(dry_run=args.dry_run)
