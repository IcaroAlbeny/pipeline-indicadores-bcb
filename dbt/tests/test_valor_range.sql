-- Teste customizado: validação de faixa de valores por série
-- Usa os limites definidos em series_config
{% test valor_range(model, valor_column='valor', series_config_var='series_config') %}

with series_config as (
    select * from {{ ref('series_config') }}
),

violacoes as (
    select
        m.serie_id,
        sc.serie_nome,
        m.data_referencia,
        m.{{ valor_column }},
        sc.valor_min,
        sc.valor_max,
        case
            when m.{{ valor_column }} < sc.valor_min then 'ABAIXO_MINIMO'
            when m.{{ valor_column }} > sc.valor_max then 'ACIMA_MAXIMO'
        end as tipo_violacao
    from {{ model }} m
    inner join series_config sc on m.serie_id = sc.serie_id
    where m.validacao_status = 'valido'
      and (m.{{ valor_column }} < sc.valor_min or m.{{ valor_column }} > sc.valor_max)
)

select * from violacoes

{% endtest %}