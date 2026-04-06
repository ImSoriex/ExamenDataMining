from {{ source('megaline', 'users') }} u

left join {{ source('megaline', 'plans') }} p
    on u.plan = p.plan_name

left join {{ ref('stg_calls') }} c
    on u.user_id = c.user_id

left join {{ ref('stg_messages') }} m
    on u.user_id = m.user_id

left join {{ ref('stg_internet') }} i
    on u.user_id = i.user_id