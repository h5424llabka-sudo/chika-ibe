# 「ちかイベ」システム仕様書 ＆ AI開発引継ぎドキュメント

本ドキュメントは、自宅（任意の起点）からの距離と開催日を軸にローカルイベントを検索できるWebアプリ **「ちかイベ」** の現行仕様、アーキテクチャ、および今後の改修タスクをまとめたものである。VS Code 上の AI エージェントがコンテキストとして参照し、そのまま機能追加・改善に着手できる形式で記述している。

---

## 1. プロジェクト概要

* **アプリ名:** ちかイベ（Chika-Ibe）
* **コンセプト:** 指定した日付に、自宅（設定した起点）から無理なく行けるローカルイベントを距離順・条件別に素早く探せるWebアプリ
* **現在の対象エリア:** 千葉県流山市（鰭ヶ崎・南流山・おおたかの森）を中心に半径〜25km圏（柏市・松戸市・野田市・我孫子市・市川市・船橋市・埼玉県三郷市・吉川市・越谷市・草加市・東京都葛飾区・茨城県守谷市ほか）
* **運用方針:** すべてクラウド上の無料枠（GitHub + Supabase + 国土地理院API + Gemini API）で自動稼働・公開する構成

---

## 2. システムアーキテクチャ ＆ 技術スタック

| レイヤー | 採用技術・サービス | 役割・備考 |
| :--- | :--- | :--- |
| **フロントエンド** | 単一HTML (`index.html`) / Vanilla JS / Tailwind CSS (CDN) | モバイルファーストの検索UI・フィルター・ソート・詳細モーダル |
| **地図表示** | Leaflet.js + OpenStreetMap | リスト表示／マップ表示の切替、自宅ピン＆会場ピン表示 |
| **ジオコーディング** | 国土地理院 住所検索API | APIキー不要・無料で住所・駅名から緯度経度を取得（フロント＆バッチ双方で使用） |
| **データベース** | Supabase (PostgreSQL + PostGIS) | イベントデータ永続化、空間インデックス（GIST）＋RPCによる高速距離検索 |
| **データ自動収集** | Python 3 (`event_crawler.py`) + BeautifulSoup4 + Pydantic | 対象Webサイトの取得・クリーニング・ジオコーディング・DB Upsert |
| **情報構造化AI** | Gemini API (`google-genai` SDK / Structured Outputs) | 非構造化HTMLテキストからDBスキーマ準拠のJSONイベント一覧を抽出 |
| **定期実行基盤** | GitHub Actions (`.github/workflows/crawl_events.yml`) | 毎日 JST 05:17 (`17 20 * * *` UTC・混雑回避の半端分) および手動実行 (`workflow_dispatch`) |
| **ホスティング** | GitHub Pages | `main` ブランチのルートから `index.html` を公開 |

---

## 3. リポジトリ構成

リポジトリ名: `chika-ibe`（Public）

```text
chika-ibe/
├── index.html                           # フロントエンド本体（単一HTMLファイル）
├── manifest.json                        # PWA Web App Manifest
├── sw.js                                # PWA Service Worker（App Shell Network-First）
├── icons/
│   ├── icon.svg                         # アプリアイコン（SVG）
│   ├── icon-192.png                     # PWAアイコン（192x192）
│   └── icon-512.png                     # PWAアイコン（512x512）
├── event_crawler.py                     # イベント自動収集・LLM構造化・Supabase登録バッチ
├── crawl_targets.json                   # 巡回対象サイト設定（28サイト有効・エリア別・優先度付き）
├── venues.json                          # 対象エリア主要施設の座標辞書（約78施設）
├── requirements.txt                     # Python依存パッケージ一覧
├── supabase/
│   └── schema.sql                       # Supabase テーブル・RLS・PostGIS RPC 定義SQL
├── .github/
│   └── workflows/
│       └── crawl_events.yml             # GitHub Actions 定期実行ワークフロー（差分キャッシュ・pipキャッシュ・concurrency対応）
├── USER_MANUAL.md                       # 一般ユーザー向け操作マニュアル
└── code_artifact.md                     # 本仕様書
```

### 環境変数・シークレット設定

* **GitHub Repository Secrets / Variables（Actions用）**
  * `GEMINI_API_KEY` (Secret): Google AI Studio で発行したAPIキー
  * `SUPABASE_URL` (Secret): Supabase Project URL（`https://dltmgnmdzyrmvdrntjjt.supabase.co` ※末尾に `/rest/v1` が混入しても `event_crawler.py` 側で自動除去）
  * `SUPABASE_SERVICE_ROLE_KEY` (Secret): Supabase の **Secret key (`sb_secret_...`)**
  * `GEMINI_MODELS` (Variable・任意): カンマ区切りで候補モデル順を上書き可能（未設定時はデフォルト順を使用）
* **フロントエンド接続設定（`index.html` 内）**
  * `DEFAULT_SUPABASE_URL`: Project URL を記述
  * `DEFAULT_SUPABASE_ANON_KEY`: Supabase の **Publishable key (`sb_publishable_...`)** を記述（`sb_secret_...` は絶対に記述しない）
  * ブラウザの `localStorage`（キー: `chika_ibe_supabase_config_v1`）による上書き設定および、未設定時の内蔵デモデータフォールバックに対応

---

## 4. データベース設計（Supabase / PostgreSQL + PostGIS）

### 4-1. テーブル定義 (`public.events`)

```sql
create extension if not exists postgis;

create table if not exists public.events (
  id text primary key,                        -- 決定論的ハッシュID: evt_{YYYYMMDD}_{sha256[:12]}
  title text not null,                        -- イベント名
  start_date date not null,                   -- 開催開始日 (YYYY-MM-DD)
  end_date date not null,                     -- 開催終了日 (YYYY-MM-DD)
  start_time text,                            -- 開始時刻 (HH:MM)
  end_time text,                              -- 終了時刻 (HH:MM)
  venue_name text not null,                   -- 会場・施設名
  address text not null,                      -- 住所
  lat double precision not null,              -- 緯度
  lng double precision not null,              -- 経度
  location geography(Point, 4326) generated always as (
    st_setsrid(st_makepoint(lng, lat), 4326)::geography
  ) stored,                                   -- PostGIS空間カラム（lat/lngから自動生成）
  categories text[] default '{}',             -- カテゴリ配列
  tags text[] default '{}',                   -- こだわり条件タグ配列
  weather_policy text,                        -- 雨天時対応
  summary text,                               -- 概要テキスト
  source_url text,                            -- 情報元・詳細ページURL
  updated_at timestamptz default now()        -- 最終更新日時
);

create index if not exists events_location_idx on public.events using gist (location);
create index if not exists events_date_idx on public.events (start_date, end_date);
```

### 4-2. 権限（RLS & GRANT）

* RLS有効化済み（`select` を全公開ポリシーで許可）
* 以下の権限を付与済み:
  ```sql
  grant usage on schema public to anon, authenticated, service_role;
  grant select on table public.events to anon, authenticated;
  grant all privileges on table public.events to service_role;
  grant execute on function public.search_nearby_events to anon, authenticated, service_role;
  ```

### 4-3. 距離検索RPC関数 (`search_nearby_events`)

* **引数:** `user_lat`, `user_lng`, `target_date`, `max_distance_km` (default 30.0), `filter_categories` (text[]), `filter_tags` (text[])
* **抽出条件:**
  * `target_date between e.start_date and e.end_date`（期間イベント対応）
  * `st_dwithin(e.location, user_point, max_distance_km * 1000.0)`
  * カテゴリはOR一致 (`&&`)、タグはAND一致 (`@>`)
* **ソート順:** `distance_km asc, e.start_time asc`

---

## 5. フロントエンド仕様 (`index.html`)

### 5-1. 実装済み機能
1. **起点（自宅）設定:**
   * 国土地理院APIによる住所・郵便番号・駅名検索
   * ブラウザ Geolocation API による現在地取得
   * エリアプリセット選択（鰭ヶ崎、南流山、おおたかの森、柏、松戸、三郷中央）
   * 緯度・経度のカスタム手入力
   * `localStorage` (`chika_ibe_origin_v1`) へ永続化
2. **検索・絞り込み機能:**
   * 開催日指定（初期値は当日に動的設定。日付ピッカー、および「今日」「明日」「今週末(土日まとめ)」「今週土曜/来週土曜」「今週日曜/来週日曜」「すべての日程」の自動計算ワンタップボタン）
   * 天気予報表示（Open-Meteo 無料APIにより、選択日／土日まとめの起点エリア天気・最高気温・降水確率を自動表示）
   * 期間開催イベント対応（カード・詳細モーダル・地図ポップアップで `YYYY/MM/DD(曜) 〜 YYYY/MM/DD(曜)` 期間表記、「期間開催」「長期開催（8日以上）」「終了間近（残り3日以内）」バッジ、および「単発・短期のみ」除外トグル対応）
   * 過去イベント除外（「すべての日程」検索時に `end_date >= 当日` でフィルタリング、取得上限1,000件）
   * キーワード検索（クライアント側フィルタリング・80msデバウンス付き・Supabase再通信なし）
   * 距離範囲フィルター（指定なし / 3km以内 / 10km以内 / 25km以内 / 40km以内 / 50km以内）
   * エリア（市区）選択（取得済みイベント住所から市区町村＋件数を動的生成しクライアント側で即時絞り込み）
   * カテゴリ選択（下記マスタ準拠）
   * こだわり条件タグ（複数選択AND検索）
   * イベント規模の区別（AI判定＋フロント推定のハイブリッドにより「大規模」「標準・中規模」「小規模・身近」を自動分類。カード・詳細モーダル・地図に `★ 大規模` / `小規模・身近` バッジを表示し、「★ 大規模のみ」トグルでワンタップ絞り込み可能）
3. **並び替え:**
   * 自宅から近い順（デフォルト） / 大規模イベント優先 / 開始時間が早い順 / 終了時間が近い順（取得済みデータをクライアント側で即時再計算）
4. **表示切替 ＆ 詳細モーダル ＆ お気に入り ＆ PWA ＆ セキュリティ対策:**
   * リスト表示（カード形式・カテゴリ別グラデーション＆SVGモチーフのビジュアルヘッダー付き、直線距離と自転車/車移動時間目安を表示、表示切替時は再通信なし）
   * マップ表示（Leaflet.js 上に自宅ピン・連番イベントピンを描画、同一座標の複数イベントは「N件」まとめピン＋スクロール可能ポップアップへ自動集約）
   * 詳細モーダル（カテゴリ別ビジュアルバナー、Googleマップ経路案内リンク、Googleカレンダー登録リンク、公式サイトリンク、雨天対応・概要、情報元ドメイン＆最終更新日時、共有ボタン＋`?event=`ディープリンク、お気に入り保存ボタン、非表示ボタン）
   * お気に入り・非表示・フィルター記憶・アプリ内ヘルプ（`localStorage` キー `chika_ibe_favorites_v1` / `chika_ibe_hidden_v1` / `chika_ibe_filters_v1` へ保存。お気に入りON時は日付をまたいで今後の保存済みイベントを全日程取得して表示。ヘッダー／フッターから「使い方ガイド」モーダルを開ける）
   * PWA対応（`manifest.json`・`sw.js`・`icons/` によるホーム画面インストールおよびオフラインシェル対応）
   * 公開画面ヘッダーのDB接続バッジ整理（通常Live DB接続時は非表示、`?debug=1` またはデモモード時のみヘッダー表示、フッターに「DB接続設定」導線を配置）
   * XSS対策（HTMLエスケープ・イベント委譲・`http(s)://` URL検証）および Supabase URL の末尾 `/rest/v1` 自動正規化

### 5-2. カテゴリ・タグ定義（フロント・クローラー共通マスタ）

* **カテゴリ (`CategoryType`):**
  * `マルシェ・フリマ`
  * `お祭り・季節イベント`
  * `体験・ワークショップ`
  * `音楽・ステージ`
  * `商業施設イベント`
* **こだわり条件タグ (`TagType`):**
  * `子ども向け`
  * `入場無料`
  * `駐車場あり`
  * `屋内・雨天OK`
  * `予約不要`
* **イベント規模 (`ScaleType` / 内部メタタグ):**
  * `大規模`（`規模:大`） / `中規模`（`規模:中`） / `小規模`（`規模:小`）※DBスキーマ変更なしで `tags` 配列に格納し、フロント表示時は専用バッジへ変換

---

## 6. 自動収集バッチ仕様 (`event_crawler.py`)

### 6-1. 処理パイプライン
1. **巡回対象ロード ＆ HTML取得・クリーニング (`load_crawl_targets` / `fetch_and_clean_html`):**
   * `crawl_targets.json` から `enabled: true` の巡回対象を読み込み（`--target` で部分絞り込み可）。
   * `requests` + `BeautifulSoup4` で不要タグ（`script`, `style`, `nav`, `footer`, `header`, `aside` 等）を除去。
   * 残存する `<a href="...">` を `[リンクテキスト](絶対URL)` 形式に変換したうえで、本文コンテナ（`main` / `.mainCenter` 等）から最大16,000文字の本文テキストを抽出し、個別詳細ページURL（`detail_url`）の抽出精度を確保。
2. **差分クロールキャッシュ判定 (`should_skip_by_cache`):**
   * 抽出本文の SHA-256 ハッシュを `.crawl_state.json`（GitHub Actions の `actions/cache@v4` で永続化）と照合。
   * 前回と内容が同一かつ `CRAWL_CACHE_REFRESH_DAYS`（既定3日）以内であれば Gemini API 呼び出しをスキップし、無料枠クォータと実行時間を節約（`--force` または手動実行の `force_refresh` で強制再抽出可）。
3. **Gemini API 構造化抽出 (`extract_events_with_gemini`):**
   * 基準日は日本時間（JST / UTC+9）で算出（GitHub Actions の UTC 環境での1日ズレを防止）。
   * `google-genai` SDK の Structured Outputs (`response_schema=ExtractedEventList`) を使用。
   * 25秒タイムアウト・2回リトライ・混雑モデルの自動後回し機能を備え、環境変数 `GEMINI_MODELS`（未設定時は `gemini-3.8-flash` → `gemini-3.5-flash` → `gemini-3.5-flash-lite`）の順でフォールバック。
   * 1サイトあたり最大15件を抽出。
4. **2段階詳細補完・バリデーション・ジオコーディング (`enrich_event_from_detail_page` / `validate_and_normalize_event` / `geocode_with_gsi`):**
   * 日付形式（`YYYY-MM-DD`）・期間整合性（`end_date >= start_date`）・過去イベント除外（`end_date >= JST当日`）・時刻形式（`HH:MM`、不明時は推測せず `null`）・URLスキーム（`http/https`）を1件ずつ検証し、不正レコードのみ安全にスキップ・補正。
   * 時刻や詳細住所が欠けているイベントで個別詳細URLがある場合は、LLM消費ゼロの2段階詳細ページ解析（1実行あたり最大25件、`CRAWL_MAX_DETAIL_ENRICH` で調整可）で時刻・番地付き住所・雨天対応・タグを自動補完。
   * まず `venues.json` の主要施設ローカル座標辞書（181施設）を照合し、未登録会場のみ 住所 → `デフォルトエリア + 会場名` → `デフォルトエリア` の優先順で国土地理院APIへ問い合わせ（エリア代表点へのフォールバック時は `[WARN]` ログを出力）。
   * 同一バッチ内で `_GEOCODE_CACHE` により重複リクエストを削減。
5. **クロスソース重複名寄せ・Upsert・過去データ自動削除 (`deduplicate_records` / `upsert_to_supabase` / `cleanup_past_events`):**
   * `title` / `venue_name` を NFKC 正規化＋記号/空白除去（`normalize_key_text`）した上で `evt_{YYYYMMDD}_{sha256[:12]}` の決定論的IDを生成。
   * さらに複数サイト間の重複（「同日＋350m以内＋タイトル類似度0.72以上または包含一致」）を統合し、公式ソース（`priority: 1`）を優先しつつ不足項目（時刻・タグ・カテゴリ）をマージ。
   * サイト単位での即時 Upsert ＆ 差分キャッシュ保存、15分ソフト時間上限による安全中断に対応。
   * 実行時に `end_date < JST当日` となった終了済みイベントの自動削除に加え、DB上の既存重複レコード削除と主要施設座標ズレの自動補正（`cleanup_duplicate_events_in_db` / `--cleanup-only`）を実行。
   * 実行終了時に `$GITHUB_STEP_SUMMARY` へサイト別の稼働状況・抽出/保存件数・エラー一覧の Markdown レポートを自動出力。
   * GitHub Actions では3並列シャード実行（`--shard 1/3`〜`3/3` + `--skip-cleanup`、各25サイトずつ並列処理＋シャード別差分キャッシュ）のあと、最終 `cleanup` ジョブで `--cleanup-only` を1回実行する構成。

### 6-2. 現在の巡回対象 (`crawl_targets.json` — 有効75サイト)
* **流山・野田（6）:** 流山市公式イベントカレンダー（`event_d.js` 専用構造化パーサー・LLM消費ゼロ）、流山おおたかの森S・C、流山市観光協会、清水公園、野田市公式、号外NET 流山市・野田市
* **柏・我孫子（11）:** ららぽーと柏の葉、柏の葉T-SITE、セブンパークアリオ柏、柏高島屋ステーションモール、モラージュ柏、あけぼの山農業公園、道の駅しょうなん、柏市観光協会、号外NET 柏市、我孫子市公式、号外NET 我孫子市
* **松戸（3）:** 松戸市公式イベントカレンダー、キテミテマツド、号外NET 松戸市
* **三郷・吉川・越谷・草加（7）:** ららぽーと新三郷、イオンタウン吉川美南、イオンレイクタウンkaze、レイクタウンアウトレット、越谷市観光協会、号外NET 越谷市、号外NET 草加市
* **埼玉東部・さいたま（10）:** イオンモール春日部、号外NET 春日部市、イオンモール川口、イオンモール川口前川、アリオ川口、号外NET 川口市、イオンモール浦和美園、コクーンシティ（さいたま新都心）、さいたま観光国際協会、号外NET さいたま市
* **東京北東・下町（13）:** アリオ亀有、葛飾区観光サイト、号外NET 葛飾区、アリオ西新井、足立区観光交流協会、号外NET 足立区、東京ソラマチ、墨田区観光協会、号外NET 墨田区、上野観光連盟、号外NET 台東区、アリオ葛西、号外NET 江戸川区
* **茨城・TX沿線（7）:** イオンタウン守谷、イーアスつくば、イオンモールつくば、つくば観光コンベンション協会、号外NET つくば市、道の駅常総、ミュージアムパーク茨城県自然博物館
* **千葉ベイ・東葛南（13）:** ふなばしアンデルセン公園、ららぽーとTOKYO-BAY、ニッケコルトンプラザ、市川市動植物園、イクスピアリ、イオンモール幕張新都心、幕張メッセ、イオンモール千葉ニュータウン、ビッグホップガーデンモール印西、号外NET 市川市、号外NET 船橋市、号外NET 鎌ケ谷市・白井市・印西市、号外NET 千葉市
* **広域観光・大型公園（5）:** 千葉県公式観光（まるごとe!ちば）、埼玉県公式観光（ちょこたび埼玉）、茨城県公式観光（いばらきガイド）、東武動物公園、葛西臨海水族園

---

## 7. 既知の課題 ＆ 今後の改修タスク（VS Code AI向けバックログ）

ここから先の実装・改善として、優先度の高いタスクを以下に記載する。

### 優先度：高（実用性・精度向上）— ✅ 実装済み
1. **フロントエンド初期日付の動的化 (`index.html`):** ✅ 完了（当日を初期値とし、「今日」「明日」「今週末(土日)」「今週/来週土曜」「今週/来週日曜」「すべての日程」を自動計算）
2. **期間イベントの日付表示対応 (`index.html`):** ✅ 完了（カード・詳細モーダル・地図ポップアップで `YYYY/MM/DD(曜) 〜 YYYY/MM/DD(曜)` 期間表記＆「期間開催」「長期開催」「終了間近」バッジ対応）
3. **個別詳細ページURL（`detail_url`）の抽出精度向上 (`event_crawler.py`):** ✅ 完了（`<a>` タグを `[リンクテキスト](絶対URL)` 形式で保持＋LLM消費ゼロの2段階詳細補完を追加）
4. **過去イベントの自動クリーンアップ (`event_crawler.py` / `index.html`):** ✅ 完了（バッチでの `end_date < JST当日` 自動削除＋DB既存重複削除・座標ズレ補正＋フロント「すべての日程」フィルタ追加）

### 優先度：中（データ拡充・UX強化）
5. **JS動的描画サイト（流山市公式カレンダー等）への対応 (`event_crawler.py` / `crawl_targets.json`):** ✅ 完了（流山市公式の `event_d.js` を直接パースする構造化パーサーを実装し、LLM消費ゼロで自動収集に対応）
6. **PWA化 ＆ お気に入り機能 (`index.html` / `manifest.json` / `sw.js`):** ✅ 完了（Web App Manifest・SVG/PNGアイコン・Service Worker・`localStorage` 全日程お気に入り保存＆絞り込み・フィルター記憶・アプリ内ヘルプ実装済み）
7. **フロントエンドのビルド構成への移行（任意）:**
   * 機能が複雑化してきた場合、単一 `index.html` から Vite + React + TypeScript 構成へ分割・移行する。