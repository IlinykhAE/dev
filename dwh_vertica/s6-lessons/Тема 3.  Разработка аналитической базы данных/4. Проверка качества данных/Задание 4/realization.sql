(SELECT 
    min(u.registration_dt) as datestamp,
    'earliest user registration' as info
FROM MY__STAGING.users u)
UNION ALL
(SELECT
    max(u.registration_dt),
    'latest user registration'
FROM MY__STAGING.users u) 
UNION ALL
(SELECT 
    min(g.registration_dt) as datestamp,
    'earliest user registration' as info
FROM MY__STAGING.groups g)
UNION ALL
(SELECT
    max(g.registration_dt),
    'latest user registration'
FROM MY__STAGING.groups g)
UNION ALL
(SELECT 
    min(d.message_ts) as datestamp,
    'earliest user registration' as info
FROM MY__STAGING.dialogs d)
UNION ALL
(SELECT
    max(d.message_ts),
    'latest user registration'
FROM MY__STAGING.dialogs d) 