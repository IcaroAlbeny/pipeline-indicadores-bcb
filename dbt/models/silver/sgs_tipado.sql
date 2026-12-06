{{
    config(
        materialized='table',
        schema='silver',
        unique_key='serie_id || \'_\' || data_referencia',
        tags=['silver', 'hourly']
    )
}}

with fonte as (
    select
        serie_id,
        serie_nome,
        data_referencia,
        (dados_brutos ->> 'valor')::numeric(20,6) as valor,
        _ingested_at,
        _run_id,
        row_number() over (partition by serie_id, data_referencia order by _ingested_at desc) as rn
    from {{ source('bronze', 'sgs_raw') }}
),

deduplicado as (
    select
        serie_id,
        serie_nome,
        data_referencia,
        valor,
        _ingested_at,
        _run_id
    from fonte
    where rn = 1
),

validado as (
    select
        d.*,
        case
            when d.valor is null then 'valor_nulo'
            when s.valor_min is not null and d.valor < s.valor_min then 'abaixo_minimo'
            when s.valor_max is not null and d.valor > s.valor_max then 'acima_maximo'
            else 'valido'
        end as validacao_status
    from deduplicado d
    left join {{ ref('series_config') }} s on d.serie_id = s.serie_id
)

select
    serie_id,
    serie_nome,
    data_referencia,
    valor,
    validacao_status,
    _ingested_at,
    _run_id,
    now() as _processed_at
from validado