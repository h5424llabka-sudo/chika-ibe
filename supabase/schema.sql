-- ============================================================================
-- ちかイベ (Chika-Ibe) Supabase / PostgreSQL + PostGIS スキーマ定義
-- ============================================================================
-- Supabase SQL Editor でそのまま実行可能（冪等構成）

create extension if not exists postgis;

-- 1. イベントテーブル
create table if not exists public.events (
  id text primary key,                        -- 決定論的ハッシュID: evt_{YYYYMMDD}_{sha256[:12]}
  title text not null,                        -- イベント名
  start_date date not null,                   -- 開催開始日 (YYYY-MM-DD)
  end_date date not null,                     -- 開催終了日 (YYYY-MM-DD)
  start_time text,                            -- 開始時刻 (HH:MM / 不明時は NULL)
  end_time text,                              -- 終了時刻 (HH:MM / 不明時は NULL)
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

-- 2. RLS（Row Level Security）＆ 公開読み取りポリシー
alter table public.events enable row level security;

drop policy if exists "Public read access for events" on public.events;
create policy "Public read access for events"
  on public.events
  for select
  to anon, authenticated
  using (true);

-- 3. PostGIS 距離検索 RPC 関数
-- target_date が指定された場合は開催日範囲一致、NULL の場合は JST 当日以降の全イベントを対象とする
create or replace function public.search_nearby_events(
  user_lat double precision,
  user_lng double precision,
  target_date date default null,
  max_distance_km double precision default 30.0,
  filter_categories text[] default null,
  filter_tags text[] default null
)
returns table (
  id text,
  title text,
  start_date date,
  end_date date,
  start_time text,
  end_time text,
  venue_name text,
  address text,
  lat double precision,
  lng double precision,
  categories text[],
  tags text[],
  weather_policy text,
  summary text,
  source_url text,
  updated_at timestamptz,
  distance_km double precision
)
language sql
stable
as $$
  with user_pt as (
    select st_setsrid(st_makepoint(user_lng, user_lat), 4326)::geography as geom
  )
  select
    e.id,
    e.title,
    e.start_date,
    e.end_date,
    e.start_time,
    e.end_time,
    e.venue_name,
    e.address,
    e.lat,
    e.lng,
    e.categories,
    e.tags,
    e.weather_policy,
    e.summary,
    e.source_url,
    e.updated_at,
    round((st_distance(e.location, up.geom) / 1000.0)::numeric, 1)::double precision as distance_km
  from public.events e
  cross join user_pt up
  where
    (
      (target_date is not null and target_date between e.start_date and e.end_date)
      or
      (target_date is null and e.end_date >= (now() at time zone 'Asia/Tokyo')::date)
    )
    and st_dwithin(e.location, up.geom, max_distance_km * 1000.0)
    and (filter_categories is null or e.categories && filter_categories)
    and (filter_tags is null or e.tags @> filter_tags)
  order by
    distance_km asc,
    coalesce(e.start_time, '99:99') asc,
    e.start_date asc;
$$;

-- 4. 権限付与
grant usage on schema public to anon, authenticated, service_role;
grant select on table public.events to anon, authenticated;
grant all privileges on table public.events to service_role;
grant execute on function public.search_nearby_events(
  double precision,
  double precision,
  date,
  double precision,
  text[],
  text[]
) to anon, authenticated, service_role;
