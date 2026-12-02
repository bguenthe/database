select * from costs_view order by recorddatetime desc;

/* Kosten bei Type */
select type, sum(costs)
from costs_view
         group by type;

SELECT type,
    EXTRACT(YEAR FROM recorddatetime::timestamp) AS jahr,
    EXTRACT(MONTH FROM recorddatetime::timestamp) AS monat,
    sum(costs) AS costs
FROM costs_view
where 1=1
--and type = 'beauty'
and lower(comment) like '%kippen%'
GROUP BY type, jahr, monat
--ORDER BY jahr, monat
union all
select type, 0, 0, sum(costs) AS costs
FROM costs_view
where lower(comment) like '%kippen%'
GROUP BY type;

select * from costs_view where type = 'beauty' order by costs desc;

