-- Онлайн из Steam API: сумма по всем играм каталога за день
select
    snapshot_date,
    sum(player_count) as players_online
from {{ source('ods', 'ods_steam') }}
group by snapshot_date
