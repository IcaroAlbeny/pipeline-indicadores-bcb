{{
    config(
        materialized='table',
        schema='gold',
        unique_key='sk_variacao',
        tags=['gold', 'mart']
    )
}}

with fct as (
    select
        f.sk_indicador,
        f.sk_serie,
        f.sk_data,
        f.valor,
        ds.serie_nome,
        ds.unidade,
        dd.data_referencia,
        lag(f.valor) over (partition by f.sk_serie order by f.sk_data) as valor_anterior
    from {{ ref('fct_indicador') }} f
    inner join {{ ref('dim_serie') }} ds on f.sk_serie = ds.sk_serie
    inner join {{ ref('dim_data') }} dd on f.sk_data = dd.sk_data
),

calculado as (
    select
        *,
        case
            when valor_anterior is not null and valor_anterior != 0
            then round(((valor - valor_anterior) / abs(valor_anterior)) * 100, 4)
            else null
        end as variacao_pct,
        case
            when valor_anterior is not null
            then round(valor - valor_anterior, 6)
            else null
        end as variacao_abs
    from fct
),

final as (
    select
        row_number() over (order by sk_serie, sk_data) as sk_variacao,
        sk_serie,
        sk_data,
        serie_nome,
        unidade,
        data_referencia,
        valor,
        valor_anterior,
        variacao_abs,
        variacao_pct,
        now() as _created_at
    from calculado
)

select * from final