select 
	count(*) as total,
	count(distinct id) as uniq,
	'users' as dataset
from VT251121CF119F__STAGING.users
union all 
select 
	count(*) as total,
	count(distinct id) as uniq,
	'groups' as dataset
from VT251121CF119F__STAGING.groups
union all 
select 
	count(*) as total,
	count(distinct message_id) as uniq,
	'dialogs' as dataset
from VT251121CF119F__STAGING.dialogs