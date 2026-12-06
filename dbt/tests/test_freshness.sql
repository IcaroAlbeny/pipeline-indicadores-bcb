-- Teste customizado: frescor dos dados
-- Falha se a série não tiver dados recentes (conforme threshold configurado)
{% test freshness(model, column_name, series_config_var='series_config', threshold_days=7) %}

with series_config as (
    select * from {{ ref('series_config') }}
),

ultimos_dados as (
    select
        serie_id,
        max(data_referencia) as max_data
    from {{ model }}
    where validacao_status = 'valido'
    group by serie_id
),

verificacao as (
    select
        sc.serie_id,
        sc.serie_nome,
        ud.max_data,
        current_date - ud.max_data as dias_sem_dado,
        case
            when current_date - ud.max_data > {{ threshold_days }} then 'FAIL'
            else 'PASS'
        end as status
    from series_config sc
    left join ultimos_dados ud on sc.serie_id = ud.serie_id
)

select *
from verificacao
where status = 'FAIL'
   or max_data is null

{% endtest %}