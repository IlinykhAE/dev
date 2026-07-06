SELECT count(g.admin_id)
FROM VT251121CF119F__STAGING.groups AS g 
left join VT251121CF119F__STAGING.users AS u 
ON g.admin_id = u.id
WHERE u.id is null