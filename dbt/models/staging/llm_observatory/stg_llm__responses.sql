{{ config(schema='llm_observatory', materialized='view') }}

with source as (
    select * from {{ source('llm_observatory', 'raw_responses') }}
),

staged as (
    select
        id as response_id,
        collected_at,
        date(collected_at) as collected_date,
        company,
        product,
        model,
        topic_id,
        topic_name,
        topic_category,
        prompt,
        response,
        latency_ms,
        input_tokens,
        output_tokens,
        coalesce(input_tokens, 0) + coalesce(output_tokens, 0) as total_tokens,
        error,
        success
    from source
)

select * from staged
