{{
    config(
        materialized='table',
        schema='gold',
        unique_key='sk_serie',
        tags=['gold', 'dimension']
    )
}}

with series as (
    select distinct
        serie_id,
        serie_nome,
        unidade,
        frequencia,
        valor_min,
        valor_max
    from {{ ref('series_config') }}
),

final as (
    select
        row_number() over (order by serie_id) as sk_serie,
        serie_id,
        serie_nome,
        unidade,
        frequencia,
        valor_min,
        valor_max,
        now() as _created_at
    from series
)

select * from final