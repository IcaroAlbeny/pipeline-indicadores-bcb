{{
    config(
        materialized='table',
        schema='gold',
        unique_key='sk_data',
        tags=['gold', 'dimension']
    )
}}

with datas as (
    select distinct
        data_referencia
    from {{ ref('sgs_tipado') }}
    where validacao_status = 'valido'
),

final as (
    select
        to_char(data_referencia, 'YYYYMMDD')::int as sk_data,
        data_referencia,
        extract(day from data_referencia)::int as dia,
        extract(month from data_referencia)::int as mes,
        extract(year from data_referencia)::int as ano,
        extract(quarter from data_referencia)::int as trimestre,
        extract(dow from data_referencia)::int as dia_semana,  -- 0=Domingo
        to_char(data_referencia, 'YYYY-MM') as ano_mes,
        to_char(data_referencia, 'YYYY-"Q"Q') as ano_trimestre,
        case
            when extract(dow from data_referencia) in (0, 6) then true
            else false
        end as eh_fim_semana,
        now() as _created_at
    from datas
)

select * from final