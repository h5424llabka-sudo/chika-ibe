"""
ちかイベ (Chika-Ibe) - イベント情報自動収集・LLM構造化バッチ

機能概要:
1. `crawl_targets.json` に定義された自治体・観光協会・商業施設・地域メディアのWebページを取得し、
   リンクURLを保持した本文テキストを抽出
2. 差分クロールキャッシュ (`.crawl_state.json`) により、前回から内容変化がないページの
   Gemini API 呼び出しをスキップ（一定日数経過または `--force` 指定時は再抽出）
3. Gemini API (Structured Outputs / Pydantic) を用いてDBスキーマ準拠のイベント一覧を抽出
4. レコード単位のバリデーション・`venues.json` 主要施設座標辞書・国土地理院APIでジオコーディング
5. 複数サイト間の重複名寄せ（クロスソース統合）を行い、Supabase `events` テーブルへ Upsert
6. 終了済みイベント (`end_date < JST当日`) を自動クリーンアップ

環境変数 (GitHub Secrets / Variables または .env):
  GEMINI_API_KEY
  SUPABASE_URL
  SUPABASE_SERVICE_ROLE_KEY  (※Supabaseの Secret key `sb_secret_...` を設定)
  GEMINI_MODELS              (任意: カンマ区切りで候補モデルを上書き)
  CRAWL_CACHE_REFRESH_DAYS   (任意: 差分キャッシュの強制再取得間隔・デフォルト3日)
"""

import argparse
import hashlib
import json
import math
import os
import re
import sys
import time
import unicodedata
import urllib.parse
from datetime import date, datetime, timedelta, timezone
from difflib import SequenceMatcher
from pathlib import Path
from typing import Literal, Optional

import requests
from bs4 import BeautifulSoup
from dotenv import load_dotenv
from google import genai
from google.genai import types
from pydantic import BaseModel, Field

load_dotenv()

BASE_DIR = Path(__file__).resolve().parent
TARGETS_FILE = BASE_DIR / "crawl_targets.json"
VENUES_FILE = BASE_DIR / "venues.json"
CRAWL_STATE_FILE = BASE_DIR / ".crawl_state.json"

JST = timezone(timedelta(hours=9))
DEFAULT_CACHE_REFRESH_DAYS = 3
DEFAULT_MAX_RUNTIME_SECONDS = 900  # 15分のソフト上限（GitHub Actions の強制キャンセル前に安全終了）
DEFAULT_MAX_DETAIL_ENRICH = 25     # 2段階詳細ページ補完の1実行あたり最大件数（LLM消費ゼロ）


def get_jst_today() -> date:
    """GitHub Actions (UTC) 上でも日本時間基準の当日日付を取得する。"""
    return datetime.now(JST).date()


def get_cache_refresh_days() -> int:
    raw = os.environ.get("CRAWL_CACHE_REFRESH_DAYS", "").strip()
    if raw.isdigit() and int(raw) >= 1:
        return int(raw)
    return DEFAULT_CACHE_REFRESH_DAYS


def get_max_runtime_seconds() -> int:
    raw = os.environ.get("CRAWL_MAX_RUNTIME_SECONDS", "").strip()
    if raw.isdigit() and int(raw) >= 60:
        return int(raw)
    return DEFAULT_MAX_RUNTIME_SECONDS


def get_max_detail_enrich() -> int:
    raw = os.environ.get("CRAWL_MAX_DETAIL_ENRICH", "").strip()
    if raw.isdigit():
        return int(raw)
    return DEFAULT_MAX_DETAIL_ENRICH


# ---------------------------------------------------------
# 1. 巡回対象サイト設定 (`crawl_targets.json` 読み込み)
# ---------------------------------------------------------
FALLBACK_CRAWL_TARGETS = [
    {
        "source_name": "流山おおたかの森S・C・イベント一覧",
        "url": "https://www.otakanomori-sc.com/event/",
        "default_area": "千葉県流山市おおたかの森南1-5-1",
        "area_group": "流山・野田",
        "priority": 1,
        "enabled": True,
    },
    {
        "source_name": "号外NET 流山市・野田市（イベント）",
        "url": "https://nagareyama-noda.goguynet.jp/category/cat_event/",
        "default_area": "千葉県流山市",
        "area_group": "流山・野田",
        "priority": 2,
        "enabled": True,
    },
    {
        "source_name": "柏市観光協会・イベント一覧",
        "url": "https://www.kankou-kashiwa.jp/event/",
        "default_area": "千葉県柏市",
        "area_group": "柏・我孫子",
        "priority": 1,
        "enabled": True,
    },
    {
        "source_name": "松戸市・公式イベントカレンダー",
        "url": "https://www.city.matsudo.chiba.jp/event/calendar/calendar.html",
        "default_area": "千葉県松戸市",
        "area_group": "松戸",
        "priority": 1,
        "enabled": True,
    },
]


def load_crawl_targets(target_filter: Optional[str] = None) -> list[dict]:
    """`crawl_targets.json` から有効な巡回対象一覧を読み込む。"""
    targets = FALLBACK_CRAWL_TARGETS
    if TARGETS_FILE.exists():
        try:
            with TARGETS_FILE.open("r", encoding="utf-8") as f:
                loaded = json.load(f)
            if isinstance(loaded, list) and loaded:
                targets = loaded
        except Exception as e:
            print(f"[WARN] {TARGETS_FILE.name} の読み込みに失敗したためフォールバックを使用します: {e}", flush=True)

    active = [t for t in targets if t.get("enabled", True)]
    if target_filter:
        q = target_filter.strip().lower()
        active = [
            t for t in active
            if q in str(t.get("source_name", "")).lower()
            or q in str(t.get("area_group", "")).lower()
            or q in str(t.get("default_area", "")).lower()
        ]
    return active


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

ScaleType = Literal[
    "大規模",
    "中規模",
    "小規模",
]

SCALE_TAG_MAP: dict[str, str] = {
    "大規模": "規模:大",
    "中規模": "規模:中",
    "小規模": "規模:小",
}
SCALE_TAG_PRIORITY: dict[str, int] = {
    "規模:大": 3,
    "規模:中": 2,
    "規模:小": 1,
}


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
    scale: ScaleType = Field(
        default="中規模",
        description="イベント規模（大規模＝フェス・花火・大規模お祭り・クリスマスマーケット・大型イルミ・広域企画等、中規模＝通常の施設イベント・スタンプラリー・ホール公演等、小規模＝POPUP・体験販売会・単体キッチンカー・抽選会・公民館/図書館/児童館の講座等）",
    )
    weather_policy: Optional[str] = Field(default="詳細は公式サイトをご確認ください", description="雨天時の対応")
    summary: str = Field(description="イベント内容の簡潔な要約（80〜140文字程度）")
    detail_url: Optional[str] = Field(default=None, description="個別詳細ページのURL（あれば）")


class ExtractedEventList(BaseModel):
    events: list[ExtractedEvent] = Field(default_factory=list)


# ---------------------------------------------------------
# 3. 差分クロール状態管理 (`.crawl_state.json`)
# ---------------------------------------------------------
def load_crawl_state(state_path: Path = CRAWL_STATE_FILE) -> dict[str, dict]:
    if not state_path.exists():
        return {}
    try:
        with state_path.open("r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict):
            return data
    except Exception as e:
        print(f"[WARN] 差分キャッシュ読み込み失敗のため新規作成します: {e}", flush=True)
    return {}


def save_crawl_state(state: dict[str, dict], state_path: Path = CRAWL_STATE_FILE) -> None:
    try:
        with state_path.open("w", encoding="utf-8") as f:
            json.dump(state, f, ensure_ascii=False, indent=2)
    except Exception as e:
        print(f"[WARN] 差分キャッシュ保存失敗: {e}", flush=True)


def compute_content_hash(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def should_skip_by_cache(
    url: str,
    content_hash: str,
    today: date,
    crawl_state: dict[str, dict],
    force: bool = False,
    refresh_days: int = DEFAULT_CACHE_REFRESH_DAYS,
) -> bool:
    """本文ハッシュが前回と同一かつ refresh_days 以内なら Gemini 呼び出しをスキップする。"""
    if force:
        return False
    entry = crawl_state.get(url)
    if not isinstance(entry, dict):
        return False
    if entry.get("content_hash") != content_hash:
        return False
    last_date = parse_iso_date(entry.get("last_crawled_date"))
    if last_date is None:
        return False
    return (today - last_date).days < refresh_days


# ---------------------------------------------------------
# 4. Webページ取得＆HTMLテキストクリーニング（個別詳細URL保持）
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


MAIN_CONTENT_SELECTORS = [
    "main",
    '[role="main"]',
    ".mainCenter",
    "#main",
    "#main-content",
    "#contents",
    "#content",
    ".l-main",
    ".p-main",
    ".main",
]


def _select_main_content_node(soup: BeautifulSoup, content_selector: Optional[str] = None):
    """ページ内のナビ・全国エリアメニュー等を除外し、本文コンテナ要素を優先選択する。"""
    if content_selector:
        explicit = soup.select_one(content_selector)
        if explicit is not None and len(explicit.get_text(" ", strip=True)) >= 150:
            return explicit

    for selector in MAIN_CONTENT_SELECTORS:
        node = soup.select_one(selector)
        if node is not None and len(node.get_text(" ", strip=True)) >= 400:
            return node

    return soup.body or soup


def fetch_and_clean_html(
    url: str,
    max_chars: int = 16000,
    content_selector: Optional[str] = None,
) -> str:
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

    # 本文コンテナを先に特定してからリンク展開することで、先頭の巨大メニュー等による切り落としを防ぐ
    content_node = _select_main_content_node(soup, content_selector=content_selector)
    _annotate_links_in_soup(content_node, url)

    lines = [line.strip() for line in content_node.get_text(separator="\n").splitlines() if line.strip()]
    cleaned = "\n".join(lines)
    return cleaned[:max_chars]


# ---------------------------------------------------------
# 5. Gemini API による構造化イベント抽出（混雑時の自動リトライ＆モデル切替付き）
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
    candidate_models: Optional[list[str]] = None,
    model_failures: Optional[dict[str, int]] = None,
) -> list[ExtractedEvent]:
    api_key = os.environ.get("GEMINI_API_KEY")
    if not api_key:
        raise RuntimeError("環境変数 GEMINI_API_KEY が設定されていません。")

    client = genai.Client(
        api_key=api_key,
        http_options=types.HttpOptions(timeout=25000),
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
- `scale` は必ず「大規模」「中規模」「小規模」のいずれかで判定してください：
  - `大規模`: フェスティバル・花火大会・大規模お祭り・クリスマスマーケット・大型イルミネーション・大型商業施設の目玉季節イベントや大型キャラコラボ・複数市や駅周辺の大規模企画など、遠方からもわざわざお出かけしたくなる規模
  - `中規模`: 商業施設の通常催事・スタンプラリー・ホール公演・公園の中規模イベント・中規模マルシェなど
  - `小規模`: 店頭の体験販売会・受注会・POP-UPショップ・期間限定出店・単体キッチンカー・抽選会・公民館/図書館/児童館の講座やおはなし会・小規模ギャラリー展示など
- イベント情報が見当たらないページの場合は、空のリスト `events: []` を返してください。
- ページURL: {source_url}

【Webページ本文】
{page_text}
"""

    models = candidate_models if candidate_models is not None else get_candidate_models()
    failures = model_failures if model_failures is not None else {}
    last_error = None

    for model_name in list(models):
        for attempt in range(2):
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
                failures[model_name] = 0
                print(f"  -> 使用モデル: {model_name}", flush=True)
                time.sleep(1.0)
                return parsed.events[:15]
            except Exception as e:
                last_error = e
                err_str = str(e)
                is_transient = any(
                    k in err_str.upper()
                    for k in ("503", "429", "UNAVAILABLE", "TIMEOUT", "TIMED OUT", "DEADLINE_EXCEEDED")
                )
                if is_transient:
                    failures[model_name] = failures.get(model_name, 0) + 1
                    if attempt == 0:
                        print(f"  [RETRY] {model_name} が混雑/タイムアウトのため 3秒 待機して再試行します...", flush=True)
                        time.sleep(3)
                        continue
                    # 連続して混雑・タイムアウトするモデルはバッチ内で後回しにする
                    if failures[model_name] >= 2 and model_name in models and len(models) > 1:
                        models.remove(model_name)
                        models.append(model_name)
                        print(f"  [MODEL SHIFT] {model_name} が混雑中のため次回以降の優先度を下げます -> {models}", flush=True)
                break

    raise RuntimeError(f"全候補モデルで抽出に失敗しました: {last_error}")


# ---------------------------------------------------------
# 6. 主要施設座標辞書 (`venues.json`)・国土地理院API ジオコーディング＆ID生成
# ---------------------------------------------------------
def normalize_key_text(text: str) -> str:
    """表記ゆれ（全角/半角・空白・中黒・括弧等）を吸収した比較・ID生成用キーへ正規化する。"""
    if not text:
        return ""
    nfkc = unicodedata.normalize("NFKC", str(text)).lower()
    return re.sub(r"[\s・･\-ー―‐_./／()（）\[\]［］「」『』【】!！?？&＆:：,、。]+", "", nfkc)


def load_known_venues() -> dict[str, tuple[float, float]]:
    """`venues.json` から主要施設座標辞書を読み込む。"""
    if VENUES_FILE.exists():
        try:
            with VENUES_FILE.open("r", encoding="utf-8") as f:
                raw = json.load(f)
            if isinstance(raw, dict):
                return {
                    str(k): (round(float(v[0]), 6), round(float(v[1]), 6))
                    for k, v in raw.items()
                    if isinstance(v, (list, tuple)) and len(v) == 2
                }
        except Exception as e:
            print(f"[WARN] {VENUES_FILE.name} の読み込みに失敗しました: {e}", flush=True)
    return {
        "流山おおたかの森SC": (35.871600, 139.925500),
        "南流山中央公園": (35.835900, 139.901200),
    }


KNOWN_VENUE_COORDS: dict[str, tuple[float, float]] = load_known_venues()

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


_SMALL_SCALE_TITLE_RE = re.compile(
    r"POP[\s\-・]*UP|ポップアップ|体験販売会|体験受注会|受注会|販売会|抽選会|自販機|"
    r"期間限定オープン|期間限定出店|体験会|おはなし会|読み聞かせ|講習会|講座|相談会|教室|"
    r"ハイハイレース|ずりばいレース|作陶展|キッチンカー出店|コーヒートラック|アンバサダー|"
    r"授賞式|受賞者発表|絵画コンテスト|作品募集|イベント・催事カレンダー|盲導犬",
    re.IGNORECASE,
)
_SMALL_SCALE_VENUE_RE = re.compile(
    r"図書館|公民館|児童館|児童センター|福祉会館|ギャラリー|生涯学習センター|保健センター|コミュニティ"
)
_LARGE_SCALE_TITLE_RE = re.compile(
    r"フェスティバル|フェスタ|フェス\b|花火大会|大花火|まつり|祭り|クリスマスマーケット|"
    r"イルミネーション|ライトアップ|アイスパーク|スケートリンク|カキ小屋|牡蠣奉行|"
    r"周遊|デジタル.*ラリー|スポットラリー|周年.*(?:イベント|WEEK|お祝い|フェスタ|フェス)|"
    r"ドラえもん|ポケモン|こち亀|LaLaCity Christmas|大感謝祭|万博|カーニバル|パレード",
    re.IGNORECASE,
)
_LARGE_SCALE_SUMMARY_RE = re.compile(
    r"大規模|最大級|約?\d{2,3}店舗|約?\d{2,3}ブース|数万球|万球|打ち上げ|花火"
)
_LARGE_SCALE_VENUE_RE = re.compile(
    r"アンデルセン公園|森のまち広場|イオンレイクタウン|ららぽーと|アリオ|おおたかの森S|柏の葉|"
    r"道の駅しょうなん|駅周辺|幕張メッセ|競技場|スタジアム|大ホール|文化会館|公園"
)


def estimate_event_scale(title: str, venue_name: str = "", summary: str = "") -> str:
    """タイトル・会場・概要からイベント規模（大規模/中規模/小規模）をルールベースで推定する。"""
    t = title or ""
    v = venue_name or ""
    s = summary or ""
    if _SMALL_SCALE_TITLE_RE.search(t):
        return "小規模"
    if _SMALL_SCALE_VENUE_RE.search(v) and not _LARGE_SCALE_TITLE_RE.search(t):
        return "小規模"
    if _LARGE_SCALE_TITLE_RE.search(t):
        return "大規模"
    if _LARGE_SCALE_SUMMARY_RE.search(s):
        return "大規模"
    if _LARGE_SCALE_VENUE_RE.search(v) and re.search(r"クリスマス|マーケット|マルシェ|フェスタ|フェス|イルミ|スペシャル", t):
        return "大規模"
    return "中規模"


def apply_scale_tag(tags: list[str], scale: Optional[str]) -> list[str]:
    """通常タグを保ったまま、単一の規模メタタグ（規模:大 / 規模:中 / 規模:小）を付与する。"""
    cleaned = [t for t in tags if t not in SCALE_TAG_PRIORITY]
    tag = SCALE_TAG_MAP.get(scale or "", "規模:中")
    return list(dict.fromkeys(cleaned + [tag]))


def _normalize_merged_tags(tags: list[str]) -> list[str]:
    """統合後タグ配列から重複する規模メタタグを最上位1件へ正規化する。"""
    normal: list[str] = []
    best_scale_tag: Optional[str] = None
    best_prio = 0
    for t in tags:
        if t in SCALE_TAG_PRIORITY:
            if SCALE_TAG_PRIORITY[t] > best_prio:
                best_prio = SCALE_TAG_PRIORITY[t]
                best_scale_tag = t
        elif t not in normal:
            normal.append(t)
    if best_scale_tag:
        normal.append(best_scale_tag)
    return normal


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
    summary = (ev.summary or "").strip()
    raw_scale = getattr(ev, "scale", None)
    resolved_scale = raw_scale if raw_scale in SCALE_TAG_MAP else estimate_event_scale(title, venue_name, summary)
    normalized_tags = apply_scale_tag(list(ev.tags) if ev.tags else [], resolved_scale)

    return {
        "title": title,
        "start_date": start_dt.isoformat(),
        "end_date": end_dt.isoformat(),
        "start_time": start_time,
        "end_time": end_time,
        "venue_name": venue_name,
        "address": address,
        "categories": list(dict.fromkeys(ev.categories)) if ev.categories else ["商業施設イベント"],
        "tags": normalized_tags,
        "weather_policy": (ev.weather_policy or "").strip() or "詳細は公式サイトをご確認ください",
        "summary": summary,
        "source_url": resolved_url,
    }


# ---------------------------------------------------------
# 7. 複数サイト間の重複名寄せ（クロスソース統合）
# ---------------------------------------------------------
def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    r = 6371.0
    d_lat = math.radians(lat2 - lat1)
    d_lng = math.radians(lng2 - lng1)
    a = (
        math.sin(d_lat / 2) ** 2
        + math.cos(math.radians(lat1)) * math.cos(math.radians(lat2)) * math.sin(d_lng / 2) ** 2
    )
    return 2 * r * math.atan2(math.sqrt(a), math.sqrt(max(0.0, 1.0 - a)))


def are_titles_similar(title_a: str, title_b: str) -> bool:
    norm_a = normalize_key_text(title_a)
    norm_b = normalize_key_text(title_b)
    if not norm_a or not norm_b:
        return False
    if norm_a == norm_b:
        return True
    shorter, longer = (norm_a, norm_b) if len(norm_a) <= len(norm_b) else (norm_b, norm_a)
    if len(shorter) >= 6 and shorter in longer:
        return True
    return SequenceMatcher(None, norm_a, norm_b).ratio() >= 0.72


def _record_quality_key(rec: dict) -> tuple:
    """優先度（1=公式が最優先）・時刻有無・概要充実度でレコード品質をスコア化する。"""
    priority = int(rec.get("_priority", 9))
    has_time = 1 if rec.get("start_time") else 0
    summary_len = len(rec.get("summary") or "")
    # priority は小さいほど高優先、has_time と summary_len は大きいほど高優先
    return (-priority, has_time, summary_len)


def _merge_duplicate_records(primary: dict, secondary: dict) -> dict:
    merged = dict(primary)
    if not merged.get("start_time") and secondary.get("start_time"):
        merged["start_time"] = secondary["start_time"]
    if not merged.get("end_time") and secondary.get("end_time"):
        merged["end_time"] = secondary["end_time"]
    if (
        (not merged.get("weather_policy") or merged.get("weather_policy") == "詳細は公式サイトをご確認ください")
        and secondary.get("weather_policy")
        and secondary.get("weather_policy") != "詳細は公式サイトをご確認ください"
    ):
        merged["weather_policy"] = secondary["weather_policy"]
    if len(secondary.get("summary") or "") > len(merged.get("summary") or "") and not merged.get("summary"):
        merged["summary"] = secondary["summary"]

    merged["tags"] = _normalize_merged_tags((merged.get("tags") or []) + (secondary.get("tags") or []))
    merged["categories"] = list(dict.fromkeys((merged.get("categories") or []) + (secondary.get("categories") or [])))[:2]
    return merged


def deduplicate_records(records: list[dict], strip_internal: bool = True) -> list[dict]:
    """完全ID一致および『同日＋350m以内＋タイトル類似』のクロスソース重複を統合する。"""
    # 1. 品質順（公式ソース優先）に並べてから処理
    ordered = sorted(records, key=_record_quality_key, reverse=True)
    kept: list[dict] = []
    seen_ids: dict[str, int] = {}

    for rec in ordered:
        rec_id = rec["id"]
        if rec_id in seen_ids:
            idx = seen_ids[rec_id]
            kept[idx] = _merge_duplicate_records(kept[idx], rec)
            continue

        matched_idx: Optional[int] = None
        for idx, existing in enumerate(kept):
            if existing["start_date"] != rec["start_date"]:
                continue
            dist_km = haversine_km(existing["lat"], existing["lng"], rec["lat"], rec["lng"])
            if dist_km <= 0.35 and are_titles_similar(existing["title"], rec["title"]):
                matched_idx = idx
                break

        if matched_idx is not None:
            print(
                f"  [MERGE] 重複統合: '{rec['title']}' -> '{kept[matched_idx]['title']}' (距離 {dist_km:.2f}km)",
                flush=True,
            )
            kept[matched_idx] = _merge_duplicate_records(kept[matched_idx], rec)
        else:
            seen_ids[rec_id] = len(kept)
            kept.append(dict(rec))

    if not strip_internal:
        return kept

    # 内部メタキー (_priority 等) を除去して DB カラムのみ返す
    return [{k: v for k, v in r.items() if not k.startswith("_")} for r in kept]


# ---------------------------------------------------------
# 8. Supabase Upsert / 過去イベントクリーンアップ & バッチメイン実行
# ---------------------------------------------------------
_SUPABASE_CLIENT = None


def get_supabase_client():
    global _SUPABASE_CLIENT
    if _SUPABASE_CLIENT is not None:
        return _SUPABASE_CLIENT

    from supabase import Client, create_client

    raw_url = os.environ.get("SUPABASE_URL", "").strip()
    supabase_key = os.environ.get("SUPABASE_SERVICE_ROLE_KEY", "").strip()
    if not raw_url or not supabase_key:
        raise RuntimeError("環境変数 SUPABASE_URL / SUPABASE_SERVICE_ROLE_KEY が設定されていません。")

    # Data API画面からコピーした際に末尾へ /rest/v1 が付いている場合は自動除去
    supabase_url = re.sub(r"/rest/v1/?$", "", raw_url).rstrip("/")
    client: Client = create_client(supabase_url, supabase_key)
    _SUPABASE_CLIENT = client
    return client


def upsert_to_supabase(records: list[dict]) -> int:
    if not records:
        return 0
    supabase = get_supabase_client()
    res = supabase.table("events").upsert(records, on_conflict="id").execute()
    return len(res.data) if res.data else 0


def cleanup_past_events(today: date) -> int:
    """開催終了日 (end_date) が基準日 (JST当日) より前のレコードをDBから自動削除する。"""
    supabase = get_supabase_client()
    res = supabase.table("events").delete().lt("end_date", today.isoformat()).execute()
    return len(res.data) if res.data else 0


def _db_row_quality_key(row: dict) -> tuple:
    """DB上の既存重複レコードから残すべき最良レコードを選ぶスコア。"""
    source_url = (row.get("source_url") or "").lower()
    is_official = 0 if "goguynet.jp" in source_url else 1
    parsed_path = urllib.parse.urlparse(source_url).path.rstrip("/")
    is_detail_url = 1 if (parsed_path and not parsed_path.endswith(("/event", "/events", "/cat_event", "/news/event"))) else 0

    known_coords = lookup_known_venue_coords(row.get("venue_name") or "", row.get("address") or "")
    matches_known = 0
    if known_coords is not None and row.get("lat") is not None and row.get("lng") is not None:
        if haversine_km(float(row["lat"]), float(row["lng"]), known_coords[0], known_coords[1]) <= 0.2:
            matches_known = 1

    has_time = 1 if row.get("start_time") else 0
    updated_at = str(row.get("updated_at") or "")
    summary_len = len(row.get("summary") or "")
    return (is_official, matches_known, is_detail_url, has_time, updated_at, summary_len)


def plan_db_dedup_and_coord_heal(rows: list[dict]) -> tuple[list[dict], list[str]]:
    """
    DB既存レコードに対して:
    1) venues.json 辞書と 0.5km 以上ズレている座標（市役所フォールバック等）を自動補正
    2) 同日＋正規化タイトル完全一致 または 同日＋350m以内＋タイトル類似 の重複を統合・削除計画化
    戻り値: (更新すべきレコード一覧, 削除すべき重複ID一覧)
    """
    if not rows:
        return [], []

    healed_rows: list[dict] = []
    healed_ids: set[str] = set()
    for r in rows:
        rec = dict(r)
        rec.pop("location", None)  # generated column は Upsert 対象外
        known = lookup_known_venue_coords(rec.get("venue_name") or "", rec.get("address") or "")
        if known is not None and rec.get("lat") is not None and rec.get("lng") is not None:
            drift = haversine_km(float(rec["lat"]), float(rec["lng"]), known[0], known[1])
            if drift >= 0.5:
                rec["lat"] = known[0]
                rec["lng"] = known[1]
                healed_ids.add(rec["id"])
        healed_rows.append(rec)

    ordered = sorted(healed_rows, key=_db_row_quality_key, reverse=True)
    survivors: list[dict] = []
    ids_to_delete: list[str] = []
    modified_ids: set[str] = set(healed_ids)

    for rec in ordered:
        rec_norm_title = normalize_key_text(rec.get("title") or "")
        matched_idx: Optional[int] = None

        for idx, existing in enumerate(survivors):
            if existing.get("start_date") != rec.get("start_date"):
                continue
            existing_norm_title = normalize_key_text(existing.get("title") or "")
            if rec_norm_title and rec_norm_title == existing_norm_title:
                matched_idx = idx
                break
            dist_km = haversine_km(
                float(existing["lat"]), float(existing["lng"]),
                float(rec["lat"]), float(rec["lng"]),
            )
            if dist_km <= 0.35 and are_titles_similar(existing.get("title") or "", rec.get("title") or ""):
                matched_idx = idx
                break

        if matched_idx is not None:
            survivor = survivors[matched_idx]
            merged = _merge_duplicate_records(survivor, rec)
            if merged != survivor:
                survivors[matched_idx] = merged
                modified_ids.add(merged["id"])
            ids_to_delete.append(rec["id"])
        else:
            survivors.append(rec)

    to_update = [s for s in survivors if s["id"] in modified_ids]
    return to_update, ids_to_delete


def cleanup_duplicate_events_in_db(today: date) -> tuple[int, int]:
    """DB上の既存重複レコード削除と主要施設座標ズレの自動補正を実行する。"""
    supabase = get_supabase_client()
    res = (
        supabase.table("events")
        .select("id,title,start_date,end_date,start_time,end_time,venue_name,address,lat,lng,categories,tags,weather_policy,summary,source_url,updated_at")
        .gte("end_date", today.isoformat())
        .limit(1000)
        .execute()
    )
    rows = res.data or []
    to_update, ids_to_delete = plan_db_dedup_and_coord_heal(rows)

    updated_count = 0
    if to_update:
        updated_count = upsert_to_supabase(to_update)

    deleted_count = 0
    for i in range(0, len(ids_to_delete), 50):
        chunk = ids_to_delete[i : i + 50]
        del_res = supabase.table("events").delete().in_("id", chunk).execute()
        deleted_count += len(del_res.data) if del_res.data else len(chunk)

    return updated_count, deleted_count


# ---------------------------------------------------------
# 7-b. 2段階詳細クロール（LLM消費ゼロで時刻・住所・タグ・雨天対応を補完）
# ---------------------------------------------------------
def _to_24h(hour: int, ampm: Optional[str]) -> Optional[int]:
    if ampm == "午後" and 1 <= hour <= 11:
        hour += 12
    elif ampm == "午前" and hour == 12:
        hour = 0
    return hour if 0 <= hour <= 23 else None


def extract_detail_fields_from_text(detail_text: str) -> dict:
    """個別詳細ページの本文テキストから開催時刻・住所・雨天対応・タグを正規表現で高速抽出する。"""
    if not detail_text:
        return {}
    text = unicodedata.normalize("NFKC", detail_text)
    result: dict = {}

    # 1. 開催時刻レンジ抽出 (例: 10:00〜16:00 / 午前10時30分～午後4時 / 10時〜15時30分)
    m_colon = re.search(
        r"(午前|午後)?\s*(\d{1,2})\s*[:：]\s*(\d{2})\s*[〜～~\-－ーから]\s*(午前|午後)?\s*(\d{1,2})\s*[:：]\s*(\d{2})",
        text,
    )
    if m_colon:
        sh = _to_24h(int(m_colon.group(2)), m_colon.group(1))
        sm = int(m_colon.group(3))
        eh = _to_24h(int(m_colon.group(5)), m_colon.group(4))
        em = int(m_colon.group(6))
        if sh is not None and eh is not None and 0 <= sm <= 59 and 0 <= em <= 59:
            result["start_time"] = f"{sh:02d}:{sm:02d}"
            result["end_time"] = f"{eh:02d}:{em:02d}"
    else:
        m_jp = re.search(
            r"(午前|午後)?\s*(\d{1,2})時(?:(\d{1,2})分)?\s*[〜～~\-－ーから]\s*(午前|午後)?\s*(\d{1,2})時(?:(\d{1,2})分)?",
            text,
        )
        if m_jp:
            sh = _to_24h(int(m_jp.group(2)), m_jp.group(1))
            sm = int(m_jp.group(3) or 0)
            eh = _to_24h(int(m_jp.group(5)), m_jp.group(4))
            em = int(m_jp.group(6) or 0)
            if sh is not None and eh is not None and 0 <= sm <= 59 and 0 <= em <= 59:
                result["start_time"] = f"{sh:02d}:{sm:02d}"
                result["end_time"] = f"{eh:02d}:{em:02d}"

    # 2. 具体的な番地付き住所抽出（関東近県）
    m_addr = re.search(
        r"(?:千葉県|埼玉県|東京都|茨城県)[^\s、。）)」\]\n]{2,26}\d+[\d\-ー丁目番地号]{0,14}",
        text,
    )
    if m_addr:
        result["address"] = m_addr.group(0).strip("・、。")

    # 3. 雨天時対応の一文抽出
    for line in text.splitlines():
        clean_line = line.strip()
        if 4 <= len(clean_line) <= 60 and any(k in clean_line for k in ("雨天決行", "小雨決行", "雨天中止", "荒天中止", "雨天時")):
            result["weather_policy"] = clean_line
            break

    # 4. こだわり条件タグ補完
    inferred_tags: list[str] = []
    if any(k in text for k in ("入場無料", "参加無料", "観覧無料", "入園無料")):
        inferred_tags.append("入場無料")
    if any(k in text for k in ("駐車場あり", "駐車場有", "無料駐車場", "専用駐車場")):
        inferred_tags.append("駐車場あり")
    if any(k in text for k in ("屋内開催", "雨天決行", "館内", "ホール", "センター")):
        if any(k in text for k in ("屋内", "雨天決行", "雨でも安心")):
            inferred_tags.append("屋内・雨天OK")
    if any(k in text for k in ("予約不要", "申込不要", "申込み不要", "事前予約不要", "当日受付")):
        inferred_tags.append("予約不要")
    if any(k in text for k in ("子ども向け", "親子", "キッズ", "小学生", "幼児", "ファミリー")):
        inferred_tags.append("子ども向け")
    if inferred_tags:
        result["tags"] = inferred_tags

    return result


def enrich_event_from_detail_page(normalized: dict, listing_url: str, default_area: str) -> bool:
    """個別詳細URLがあるイベントの不足項目（時刻・詳細住所・雨天対応・タグ）を2段階取得で補完する。"""
    detail_url = normalized.get("source_url") or ""
    if not detail_url or detail_url.rstrip("/") == listing_url.rstrip("/"):
        return False

    needs_time = not normalized.get("start_time")
    needs_addr = (normalized.get("address") or "").strip() == (default_area or "").strip()
    needs_weather = normalized.get("weather_policy") == "詳細は公式サイトをご確認ください"
    if not (needs_time or needs_addr or needs_weather):
        return False

    try:
        detail_text = fetch_and_clean_html(detail_url, max_chars=8000)
        time.sleep(0.25)
    except Exception:
        return False

    extracted = extract_detail_fields_from_text(detail_text)
    if not extracted:
        return False

    changed = False
    if needs_time and extracted.get("start_time"):
        normalized["start_time"] = extracted["start_time"]
        if not normalized.get("end_time") and extracted.get("end_time"):
            normalized["end_time"] = extracted["end_time"]
        changed = True
    if needs_addr and extracted.get("address"):
        normalized["address"] = extracted["address"]
        changed = True
    if needs_weather and extracted.get("weather_policy"):
        normalized["weather_policy"] = extracted["weather_policy"]
        changed = True
    if extracted.get("tags"):
        before = list(normalized.get("tags") or [])
        merged_tags = list(dict.fromkeys(before + extracted["tags"]))
        if merged_tags != before:
            normalized["tags"] = merged_tags
            changed = True
    return changed


# ---------------------------------------------------------
# 7-c. 流山市公式イベントカレンダー (`event_d.js`) 専用構造化パーサー（LLM消費ゼロ）
# ---------------------------------------------------------
NAGAREYAMA_BASE_URL = "https://www.city.nagareyama.chiba.jp"
NAGAREYAMA_EXCLUDE_KEYWORDS = (
    "審議会", "委員会", "議会", "相談会", "法律相談", "人権相談", "行政相談",
    "健康診査", "健診", "検診", "予防接種", "認知症", "介護予防", "介護者",
    "献血", "納税", "確定申告", "パブリックコメント",
)
NAGAREYAMA_PLACE_MAP = {
    "1": "流山市生涯学習センター",
    "2": "流山市文化会館",
    "3": "キッコーマンアリーナ",
    "4": "流山市立博物館",
    "5": "中央図書館",
    "6": "流山市中央公民館",
    "7": "一茶双樹記念館",
    "10": "流山市リサイクルプラザ",
    "11": "南流山福祉会館",
    "13": "子育て支援センター",
    "14": "流山市役所",
}
NAGAREYAMA_INDOOR_PLACE_CODES = {"1", "2", "3", "4", "5", "6", "7", "10", "11", "13", "14"}


def _extract_js_json_field(js_text: str, field_name: str):
    """event_d.js 内の `events: [...]` / `places: {...}` 等のJSONリテラルを安全に抽出する。"""
    m = re.search(rf"\b{re.escape(field_name)}\s*:\s*", js_text)
    if not m:
        return None
    decoder = json.JSONDecoder()
    try:
        obj, _ = decoder.raw_decode(js_text[m.end() :])
        return obj
    except Exception:
        return None


def _pick_nagareyama_date_range(item: dict, today: date, horizon_days: int = 60) -> Optional[tuple[date, date]]:
    """流山市 event_d.js の kikandays / opendays から直近の開催日レンジ (start, end) を決める。"""
    horizon_end = today + timedelta(days=horizon_days)

    # 1. 期間イベント (kikandays) がある場合
    kikandays = item.get("kikandays") or []
    best_kikan: Optional[tuple[date, date]] = None
    for kd in kikandays:
        if not isinstance(kd, dict):
            continue
        f_dt = parse_iso_date(str(kd.get("from") or "").replace("/", "-"))
        t_dt = parse_iso_date(str(kd.get("to") or "").replace("/", "-"))
        if f_dt and t_dt and t_dt >= today and f_dt <= horizon_end:
            if best_kikan is None or f_dt < best_kikan[0]:
                best_kikan = (f_dt, t_dt)
    if best_kikan is not None:
        return best_kikan

    # 2. 単日・複数日程 (opendays) の場合
    raw_days = item.get("opendays") or []
    upcoming_days = sorted(
        {
            dt
            for raw in raw_days
            for dt in [parse_iso_date(str(raw).replace("/", "-"))]
            if dt is not None and today <= dt <= horizon_end
        }
    )
    if not upcoming_days:
        return None

    # 連続日程（例: 2〜7日連続）は期間としてまとめ、飛び石開催（月1回サロン等）は次回1日分を採用
    first = upcoming_days[0]
    end = first
    for nxt in upcoming_days[1:]:
        if (nxt - end).days == 1:
            end = nxt
        else:
            break
    return (first, end)


def parse_nagareyama_event_js(
    js_text: str,
    today: date,
    default_area: str = "千葉県流山市",
    max_events: int = 40,
) -> list[dict]:
    """流山市公式 `event_d.js` からお出かけ向けイベントを直接構造化抽出する（LLM不要）。"""
    raw_events = _extract_js_json_field(js_text, "events")
    if not isinstance(raw_events, list):
        return []

    places_meta = _extract_js_json_field(js_text, "places") or {}
    results: list[dict] = []

    for item in raw_events:
        if not isinstance(item, dict):
            continue
        title = re.sub(r"\s+", " ", str(item.get("eventtitle") or "")).strip()
        if not title:
            continue

        cats = [str(c) for c in (item.get("category") or [])]
        # 行政会議(9)・相談(8)・福祉単独(7)や手続き系タイトルを除外
        if any(kw in title for kw in NAGAREYAMA_EXCLUDE_KEYWORDS):
            continue
        if ("8" in cats or "9" in cats) and not any(c in cats for c in ("2", "6", "5")):
            continue
        if cats == ["7"] or (set(cats) <= {"7", "15"}):
            continue

        date_range = _pick_nagareyama_date_range(item, today)
        if not date_range:
            continue
        start_dt, end_dt = date_range

        # 会場・住所
        raw_place2 = re.sub(r"\[[^\]]*\]", "", str(item.get("place2") or "")).strip()
        place_code = str(item.get("place") or "")
        mapped_place = NAGAREYAMA_PLACE_MAP.get(place_code) or places_meta.get(place_code) or ""
        if mapped_place and not mapped_place.startswith("流山") and mapped_place != "その他":
            mapped_place = f"流山市{mapped_place}"
        venue_name = raw_place2 or (mapped_place if mapped_place and mapped_place != "その他" else "流山市内施設")

        # 住所抽出（place2 のカッコ内に住所が入ることが多い）
        addr_extracted = extract_detail_fields_from_text(f"{default_area} {raw_place2}").get("address")
        address = addr_extracted or default_area

        # 時刻抽出
        time_blob = " ".join(str(t) for t in (item.get("times") or [])) + " " + str(item.get("time_texts") or "")
        time_fields = extract_detail_fields_from_text(time_blob)
        start_time = time_fields.get("start_time")
        end_time = time_fields.get("end_time")

        # アプリの共通カテゴリへマッピング
        mapped_categories: list[str] = []
        if "6" in cats or "4" in cats or "3" in cats:
            mapped_categories.append("体験・ワークショップ")
        if any(k in title for k in ("マルシェ", "フリマ", "マーケット", "市")):
            mapped_categories.append("マルシェ・フリマ")
        if any(k in title for k in ("コンサート", "音楽", "ライブ", "演奏", "映画", "シアター", "ステージ")):
            mapped_categories.append("音楽・ステージ")
        if not mapped_categories or any(k in title for k in ("フェスティバル", "まつり", "祭り", "クリスマス", "正月", "季節", "展")):
            mapped_categories.append("お祭り・季節イベント")
        mapped_categories = list(dict.fromkeys(mapped_categories))[:2]

        # アプリの共通タグへマッピング
        tags: list[str] = []
        targets = [str(t) for t in (item.get("target") or [])]
        if "6" in cats or any(t in targets for t in ("1", "2", "10")) or any(k in title for k in ("親子", "子育て", "キッズ", "子ども", "こども")):
            tags.append("子ども向け")
        if str(item.get("expense") or "") == "2" or "無料" in title:
            tags.append("入場無料")
        if str(item.get("application") or "") == "3":
            tags.append("予約不要")
        if place_code in NAGAREYAMA_INDOOR_PLACE_CODES or any(k in venue_name for k in ("ホール", "センター", "公民館", "図書館", "博物館", "福祉会館", "体育館", "エルズ")):
            tags.append("屋内・雨天OK")
            tags.append("駐車場あり")

        # 概要整形
        raw_desc = re.sub(r"&nbsp;|\s+", " ", str(item.get("description") or "")).strip()
        if raw_desc:
            summary = raw_desc[:135] + ("…" if len(raw_desc) > 135 else "")
        else:
            summary = f"流山市公式イベントカレンダー掲載イベント（会場：{venue_name}）。詳細は公式ページをご確認ください。"

        rel_url = str(item.get("url") or "").strip()
        source_url = sanitize_http_url(rel_url, f"{NAGAREYAMA_BASE_URL}/event_calendar.html")
        inferred_scale = estimate_event_scale(title, venue_name, summary)

        results.append(
            {
                "title": title,
                "start_date": start_dt.isoformat(),
                "end_date": end_dt.isoformat(),
                "start_time": start_time,
                "end_time": end_time,
                "venue_name": venue_name,
                "address": address,
                "categories": mapped_categories,
                "tags": apply_scale_tag(tags, inferred_scale),
                "weather_policy": "屋内開催（詳細は公式ページをご確認ください）" if "屋内・雨天OK" in tags else "詳細は公式サイトをご確認ください",
                "summary": summary,
                "source_url": source_url,
            }
        )

    results.sort(key=lambda r: (r["start_date"], r["title"]))
    return results[:max_events]


def fetch_nagareyama_official_events(url: str, default_area: str, today: date) -> tuple[str, list[dict]]:
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
    }
    res = requests.get(url, headers=headers, timeout=(5, 15))
    res.raise_for_status()
    res.encoding = res.apparent_encoding or "utf-8"
    js_text = res.text
    events = parse_nagareyama_event_js(js_text, today=today, default_area=default_area)
    return js_text, events


# ---------------------------------------------------------
# 7-d. GitHub Actions Job Summary 出力 (`$GITHUB_STEP_SUMMARY`)
# ---------------------------------------------------------
def parse_shard_spec(shard_spec: Optional[str]) -> Optional[tuple[int, int]]:
    """'1/3' 形式のシャード指定を (index_1based, total) へパースする。"""
    if not shard_spec:
        return None
    m = re.fullmatch(r"\s*(\d+)\s*/\s*(\d+)\s*", shard_spec)
    if not m:
        raise ValueError(f"--shard は '1/3' のように '番号/総数' 形式で指定してください: {shard_spec!r}")
    idx, total = int(m.group(1)), int(m.group(2))
    if total < 1 or idx < 1 or idx > total:
        raise ValueError(f"--shard の範囲が不正です: {shard_spec!r}")
    return idx, total


def select_targets_for_shard(targets: list[dict], shard_spec: Optional[str]) -> list[dict]:
    """ラウンドロビンで対象サイトを均等分割する。"""
    parsed = parse_shard_spec(shard_spec)
    if parsed is None:
        return targets
    idx, total = parsed
    return [t for i, t in enumerate(targets) if (i % total) == (idx - 1)]


def write_github_step_summary(
    today: date,
    total_elapsed: int,
    site_reports: list[dict],
    total_upserted: int,
    detail_enrich_success: int,
    detail_enrich_used: int,
    past_deleted: int,
    dup_deleted: int,
    healed_count: int,
    stopped_by_time_budget: bool,
    shard: Optional[str] = None,
) -> None:
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY", "").strip()
    if not summary_path:
        return

    error_sites = [r for r in site_reports if r["status"].startswith("❌")]
    zero_sites = [r for r in site_reports if r["status"].startswith("⚠️")]
    cached_sites = [r for r in site_reports if r["status"].startswith("⚡")]
    updated_sites = [r for r in site_reports if r["status"].startswith("✅")]

    shard_suffix = f" [Shard {shard}]" if shard else ""
    lines = [
        f"## 📍 ちかイベ 自動収集レポート ({today.isoformat()} JST){shard_suffix}",
        "",
        f"- **所要時間:** {total_elapsed}秒" + ("（⚠️ 15分上限により安全中断）" if stopped_by_time_budget else ""),
        f"- **サイト結果:** ✅ 更新 {len(updated_sites)} / ⚡ キャッシュ {len(cached_sites)} / ⚠️ 0件 {len(zero_sites)} / ❌ エラー {len(error_sites)}（計 {len(site_reports)} サイト）",
        f"- **DB反映:** Upsert累計 **{total_upserted}件** ／ 2段階詳細補完 **{detail_enrich_success}/{detail_enrich_used}件**",
        f"- **DBメンテナンス:** 過去削除 **{past_deleted}件** ／ 重複削除 **{dup_deleted}件** ／ 座標・情報補正 **{healed_count}件**",
        "",
    ]

    if error_sites:
        lines.append("### ❌ 要確認（エラー発生サイト）")
        for r in error_sites:
            lines.append(f"- **{r['source_name']}** ({r['area_group']}): `{r['note']}`")
        lines.append("")

    lines.extend(
        [
            "### サイト別実行結果",
            "| 状態 | サイト名 | エリア | 抽出 | 保存 | 備考 |",
            "| :--- | :--- | :--- | ---: | ---: | :--- |",
        ]
    )
    for r in site_reports:
        note_clean = str(r.get("note") or "").replace("|", "/").replace("\n", " ")[:60]
        lines.append(
            f"| {r['status']} | {r['source_name']} | {r['area_group']} | {r['extracted']} | {r['saved']} | {note_clean} |"
        )
    lines.append("")

    try:
        with open(summary_path, "a", encoding="utf-8") as f:
            f.write("\n".join(lines) + "\n")
    except Exception as e:
        print(f"[WARN] GITHUB_STEP_SUMMARY 出力失敗: {e}", flush=True)


def run_pipeline(
    dry_run: bool = False,
    force: bool = False,
    target_filter: Optional[str] = None,
    shard: Optional[str] = None,
    skip_cleanup: bool = False,
):
    all_targets = load_crawl_targets(target_filter=target_filter)
    targets = select_targets_for_shard(all_targets, shard)
    if not targets:
        print(f"対象サイトが0件のため終了します (target_filter={target_filter!r}, shard={shard!r})。")
        return

    needs_gemini = any(t.get("parser") != "nagareyama_event_js" for t in targets)
    if needs_gemini and not os.environ.get("GEMINI_API_KEY"):
        raise RuntimeError("GitHub Secrets の GEMINI_API_KEY が未設定です。")
    if not dry_run and (not os.environ.get("SUPABASE_URL") or not os.environ.get("SUPABASE_SERVICE_ROLE_KEY")):
        raise RuntimeError("GitHub Secrets の SUPABASE_URL または SUPABASE_SERVICE_ROLE_KEY が未設定です。")

    # 並列シャード実行時の初回APIアクセス集中をわずかにずらす
    parsed_shard = parse_shard_spec(shard)
    if parsed_shard and parsed_shard[0] > 1 and not dry_run:
        time.sleep((parsed_shard[0] - 1) * 2.5)

    today = get_jst_today()
    refresh_days = get_cache_refresh_days()
    max_runtime_sec = get_max_runtime_seconds()
    max_detail_enrich = get_max_detail_enrich()
    started_at = time.monotonic()
    crawl_state = load_crawl_state()
    candidate_models = get_candidate_models()
    model_failures: dict[str, int] = {}
    detail_enrich_used = 0
    detail_enrich_success = 0

    print(
        f"=== ちかイベ 自動収集バッチ開始 (基準日[JST]: {today.isoformat()}, "
        f"対象: {len(targets)}/{len(all_targets)}サイト, shard={shard or 'all'}, dry_run={dry_run}, force={force}, "
        f"refresh_days={refresh_days}, max_runtime={max_runtime_sec}s, max_detail_enrich={max_detail_enrich}) ==="
    )

    all_db_records: list[dict] = []
    seen_records_by_id: dict[str, dict] = {}
    site_reports: list[dict] = []
    total_upserted = 0
    error_count = 0
    cache_skipped_count = 0
    stopped_by_time_budget = False

    for idx, target in enumerate(targets, start=1):
        elapsed = time.monotonic() - started_at
        if elapsed >= max_runtime_sec:
            stopped_by_time_budget = True
            print(
                f"\n[TIME BUDGET] 経過時間 {int(elapsed)}秒 が上限 ({max_runtime_sec}秒) に達したため安全に中断します。"
                f" 処理済みサイトは保存済みで、残りは次回実行で自動継続されます。",
                flush=True,
            )
            break

        source_name = target["source_name"]
        url = target["url"]
        default_area = target["default_area"]
        area_group = target.get("area_group", "")
        priority = int(target.get("priority", 2))
        parser_kind = target.get("parser")

        print(f"\n[{idx}/{len(targets)}] ページ取得中: {source_name} ({area_group}) - {url} (経過 {int(elapsed)}s)")

        normalized_items: list[dict] = []
        content_hash = ""
        extraction_note = ""

        if parser_kind == "nagareyama_event_js":
            try:
                raw_js, normalized_items = fetch_nagareyama_official_events(url, default_area, today)
                content_hash = compute_content_hash(raw_js)
                print(f"  -> 公式データ直接解析完了 ({len(normalized_items)} 件・LLM消費ゼロ)")
                if should_skip_by_cache(url, content_hash, today, crawl_state, force=force, refresh_days=refresh_days):
                    cache_skipped_count += 1
                    print("  [CACHE HIT] 前回から公式データに変化がないためスキップします")
                    site_reports.append({
                        "source_name": source_name,
                        "area_group": area_group,
                        "status": "⚡ キャッシュ",
                        "extracted": 0,
                        "saved": 0,
                        "note": "変更なしスキップ",
                    })
                    continue
                extraction_note = "公式JSON直接解析"
            except Exception as e:
                print(f"  [ERROR] 公式データ取得・解析失敗のためスキップ: {e}")
                error_count += 1
                site_reports.append({
                    "source_name": source_name,
                    "area_group": area_group,
                    "status": "❌ エラー",
                    "extracted": 0,
                    "saved": 0,
                    "note": str(e)[:60],
                })
                continue
        else:
            try:
                cleaned_text = fetch_and_clean_html(url, content_selector=target.get("content_selector"))
                print(f"  -> 本文抽出完了 ({len(cleaned_text)} 文字)")
            except Exception as e:
                print(f"  [ERROR] ページ取得失敗のためスキップ: {e}")
                error_count += 1
                site_reports.append({
                    "source_name": source_name,
                    "area_group": area_group,
                    "status": "❌ エラー",
                    "extracted": 0,
                    "saved": 0,
                    "note": f"取得失敗: {str(e)[:50]}",
                })
                continue

            content_hash = compute_content_hash(cleaned_text)
            if should_skip_by_cache(url, content_hash, today, crawl_state, force=force, refresh_days=refresh_days):
                cache_skipped_count += 1
                print("  [CACHE HIT] 前回からページ内容に変化がないため Gemini 抽出をスキップします")
                site_reports.append({
                    "source_name": source_name,
                    "area_group": area_group,
                    "status": "⚡ キャッシュ",
                    "extracted": 0,
                    "saved": 0,
                    "note": "変更なしスキップ",
                })
                continue

            print("  -> Gemini API でイベント情報を構造化抽出中...")
            try:
                extracted_list = extract_events_with_gemini(
                    page_text=cleaned_text,
                    source_url=url,
                    default_area=default_area,
                    reference_date=today,
                    candidate_models=candidate_models,
                    model_failures=model_failures,
                )
                print(f"  -> {len(extracted_list)} 件のイベント候補を抽出")
            except Exception as e:
                print(f"  [ERROR] LLM抽出失敗のためスキップ: {e}")
                error_count += 1
                site_reports.append({
                    "source_name": source_name,
                    "area_group": area_group,
                    "status": "❌ エラー",
                    "extracted": 0,
                    "saved": 0,
                    "note": f"LLM失敗: {str(e)[:50]}",
                })
                continue

            for ev in extracted_list:
                normalized = validate_and_normalize_event(ev, url, default_area, today)
                if normalized:
                    normalized_items.append(normalized)

        print("  -> ジオコーディング＆保存中...")
        site_records: list[dict] = []
        for normalized in normalized_items:
            if (
                parser_kind != "nagareyama_event_js"
                and detail_enrich_used < max_detail_enrich
                and (time.monotonic() - started_at) < max_runtime_sec - 60
                and (normalized.get("source_url") or "").rstrip("/") != url.rstrip("/")
                and (not normalized.get("start_time") or normalized.get("address") == default_area)
            ):
                detail_enrich_used += 1
                if enrich_event_from_detail_page(normalized, url, default_area):
                    detail_enrich_success += 1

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
                "_priority": priority,
            }
            site_records.append(record)
            all_db_records.append(record)
            date_label = (
                f"{normalized['start_date']}〜{normalized['end_date']}"
                if normalized["end_date"] != normalized["start_date"]
                else normalized["start_date"]
            )
            print(f"  [OK] {date_label} | {normalized['title']} -> ({lat}, {lng})")

        saved_this_site = 0
        # サイト単位で重複統合し、即時 Upsert ＆ 差分キャッシュ保存（途中終了でも成果を失わない）
        if site_records and not dry_run:
            combined_deduped = deduplicate_records(
                list(seen_records_by_id.values()) + site_records,
                strip_internal=False,
            )
            to_upsert = []
            for rec in combined_deduped:
                prev = seen_records_by_id.get(rec["id"])
                if prev != rec:
                    to_upsert.append({k: v for k, v in rec.items() if not k.startswith("_")})
                    seen_records_by_id[rec["id"]] = rec
            if to_upsert:
                try:
                    saved_this_site = upsert_to_supabase(to_upsert)
                    total_upserted += saved_this_site
                    print(f"  [SAVED] Supabase へ {saved_this_site} 件を即時 Upsert しました（累計 {total_upserted} 件）", flush=True)
                except Exception as e:
                    print(f"  [ERROR] Supabase Upsert 失敗: {e}", flush=True)
                    error_count += 1
                    site_reports.append({
                        "source_name": source_name,
                        "area_group": area_group,
                        "status": "❌ エラー",
                        "extracted": len(site_records),
                        "saved": 0,
                        "note": f"DB書込失敗: {str(e)[:45]}",
                    })
                    continue

        # 1件以上抽出・保存できた場合のみ差分キャッシュを即時保存
        if site_records and not dry_run:
            crawl_state[url] = {
                "source_name": source_name,
                "content_hash": content_hash,
                "last_crawled_date": today.isoformat(),
            }
            save_crawl_state(crawl_state)

        site_reports.append({
            "source_name": source_name,
            "area_group": area_group,
            "status": "✅ 更新" if site_records else "⚠️ 0件",
            "extracted": len(site_records),
            "saved": saved_this_site if not dry_run else len(site_records),
            "note": extraction_note or ("有効イベントなし" if not site_records else ""),
        })

    deduped_records = deduplicate_records(all_db_records)
    total_elapsed = int(time.monotonic() - started_at)
    print(
        f"\n=== 収集完了 (所要 {total_elapsed}秒): 抽出 {len(all_db_records)} 件 -> 重複統合後 {len(deduped_records)} 件 "
        f"(Upsert累計: {total_upserted}件, 詳細補完: {detail_enrich_success}/{detail_enrich_used}件, "
        f"キャッシュスキップ: {cache_skipped_count}サイト, エラー: {error_count}サイト, "
        f"時間中断: {stopped_by_time_budget}) ==="
    )

    if dry_run:
        if deduped_records:
            print("\n--- [DRY-RUN 出力プレビュー] ---")
            print(json.dumps(deduped_records, ensure_ascii=False, indent=2))
        print(f"--- [DRY-RUN] DB書き込み・過去削除・キャッシュ保存をスキップしました ---")
        if not deduped_records and error_count == len(targets):
            sys.exit(1)
        return

    deleted_count = 0
    healed_count = 0
    dup_deleted = 0
    if not skip_cleanup:
        try:
            deleted_count = cleanup_past_events(today)
            print(f"[CLEANUP] 終了済みイベント (end_date < {today.isoformat()}) を {deleted_count} 件削除しました。")
        except Exception as e:
            print(f"[WARN] 過去イベント削除に失敗しました: {e}")

        try:
            healed_count, dup_deleted = cleanup_duplicate_events_in_db(today)
            print(f"[DB MAINTENANCE] 既存重複を {dup_deleted} 件削除・座標/情報を {healed_count} 件補正しました。")
        except Exception as e:
            print(f"[WARN] DB重複整理・座標補正に失敗しました: {e}")
    else:
        print("[INFO] --skip-cleanup 指定のためDBクリーンアップは後続ジョブへ委譲します。")

    write_github_step_summary(
        today=today,
        total_elapsed=total_elapsed,
        site_reports=site_reports,
        total_upserted=total_upserted,
        detail_enrich_success=detail_enrich_success,
        detail_enrich_used=detail_enrich_used,
        past_deleted=deleted_count,
        dup_deleted=dup_deleted,
        healed_count=healed_count,
        stopped_by_time_budget=stopped_by_time_budget,
        shard=shard,
    )

    if not deduped_records and error_count == len(targets):
        sys.exit(1)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="ローカルイベント自動収集・LLM構造化バッチ")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Supabaseへの書き込みを行わず、抽出とジオコーディングの結果のみ表示する",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="差分クロールキャッシュを無視して全対象サイトを再抽出する",
    )
    parser.add_argument(
        "--target",
        type=str,
        default=None,
        help="指定文字列を含むサイト名・エリアグループのみを実行対象にする（検証用）",
    )
    parser.add_argument(
        "--shard",
        type=str,
        default=None,
        help="並列実行用のシャード指定（例: '1/3', '2/3', '3/3'）",
    )
    parser.add_argument(
        "--skip-cleanup",
        action="store_true",
        help="クロール後のDB過去削除・重複統合をスキップする（並列実行時に後続cleanupジョブへ委譲）",
    )
    parser.add_argument(
        "--cleanup-only",
        action="store_true",
        help="クロールを行わず、DB上の過去イベント削除・重複統合・座標補正のみ実行する",
    )
    args = parser.parse_args()
    if args.cleanup_only:
        today_jst = get_jst_today()
        past_n = cleanup_past_events(today_jst)
        healed_n, dup_n = cleanup_duplicate_events_in_db(today_jst)
        print(f"[CLEANUP-ONLY] 過去削除={past_n}件 / 重複削除={dup_n}件 / 座標・情報補正={healed_n}件")
        summary_path = os.environ.get("GITHUB_STEP_SUMMARY", "").strip()
        if summary_path:
            try:
                with open(summary_path, "a", encoding="utf-8") as f:
                    f.write(
                        f"## 🧹 DBメンテナンス完了 ({today_jst.isoformat()} JST)\n\n"
                        f"- **過去イベント削除:** {past_n}件\n"
                        f"- **重複統合削除:** {dup_n}件\n"
                        f"- **座標・情報補正:** {healed_n}件\n"
                    )
            except Exception as e:
                print(f"[WARN] GITHUB_STEP_SUMMARY 出力失敗: {e}", flush=True)
    else:
        run_pipeline(
            dry_run=args.dry_run,
            force=args.force,
            target_filter=args.target,
            shard=args.shard,
            skip_cleanup=args.skip_cleanup,
        )
