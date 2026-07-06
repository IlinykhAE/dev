(SELECT count(1), 'missing group admin info' as info
FROM VT251121CF119F__STAGING.groups AS g 
left join VT251121CF119F__STAGING.users AS u 
ON g.admin_id = u.id
WHERE u.id is null)
UNION ALL
(SELECT COUNT(1), 'missing sender info'
FROM VT251121CF119F__STAGING.dialogs AS d
left join VT251121CF119F__STAGING.users AS u 
ON d.message_from = u.id
WHERE u.id is null)
UNION ALL
(SELECT COUNT(1), 'missing receiver info'
FROM VT251121CF119F__STAGING.dialogs AS d
left join VT251121CF119F__STAGING.users AS u 
ON d.message_to = u.id
WHERE u.id is null)
UNION ALL 
(SELECT COUNT(1), 'norm receiver info'
FROM VT251121CF119F__STAGING.dialogs d
inner join VT251121CF119F__STAGING.users AS u 
ON d.message_to = u.id
);