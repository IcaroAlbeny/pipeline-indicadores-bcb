{{
    config(
        materialized='table',
        schema='gold',
        unique_key='sk_indicador',
        tags=['gold', 'fact']
    )
}}

with silver_validos as (
    select
        s.serie_id,
        s.data_referencia,
        s.valor,
        s._processed_at
    from {{ ref('sgs_tipado') }} s
    where s.validacao_status = 'valido'
),

dim_serie as (
    select sk_serie, serie_id
    from {{ ref('dim_serie') }}
),

dim_data as (
    select sk_data, data_referencia
    from {{ ref('dim_data') }}
),

final as (
    select
        row_number() over (order by sv.serie_id, sv.data_referencia) as sk_indicador,
        ds.sk_serie,
        dd.sk_data,
        sv.valor,
        sv._processed_at as _loaded_at,
        now() as _created_at
    from silver_validos sv
    inner join dim_serie ds on sv.serie_id = ds.serie_id
    inner join dim_data dd on sv.data_referencia = dd.data_referencia
)

select * from final