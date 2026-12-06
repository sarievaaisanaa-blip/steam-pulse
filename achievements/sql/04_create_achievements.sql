-- 04_create_achievements.sql
-- Дополнение к проекту: глобальная статистика ачивок Steam.
-- Только НОВЫЕ таблицы. Существующие таблицы проекта не меняются.

-- stg: ответ API как есть, всё текстом
create table if not exists sarieva_stg.stg_achievements (
    appid        text,
    ach_name     text,
    percent      text,
    _ds          date,
    _source_file text,
    _loaded_at   timestamp default now()
);

-- ods: чистые данные, ключ (игра, ачивка, дата снимка)
create table if not exists sarieva_ods.ods_achievements (
    appid         integer       not null,
    ach_name      text          not null,
    percent       numeric(6,3)  not null check (percent between 0 and 100),
    snapshot_date date          not null,
    _updated_at   timestamp     default now(),
    primary key (appid, ach_name, snapshot_date)
);

-- витрина: одна строка = одна игра за одну дату снимка
create table if not exists sarieva_datamart.dm_game_completion (
    snapshot_date      date     not null,
    appid              integer  not null,
    name               text,
    genre              text,
    is_free            boolean,
    achievements_count integer,          -- сколько ачивок у игры (0 = нет публичных ачивок)
    easiest_pct        numeric(6,2),     -- % владельцев с самой лёгкой ачивкой
    median_pct         numeric(6,2),     -- медианный % по всем ачивкам игры
    rarest_pct         numeric(6,2),     -- % владельцев с самой редкой ачивкой
    players_online     integer,          -- реальный онлайн за этот день (из ods_steam)
    _updated_at        timestamp default now(),
    primary key (snapshot_date, appid)
);
