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
ORDER BY jahr, monat;

select * from costs_view where type = 'beauty' order by costs desc;

min_max_kippen as
         (select min(recordDateTime)::date kleinstes_datum,
                 max(recordDateTime)::date größtest_datum
          from costs_view
          where 1 = 1
            and lower(comment) like '%kippen%'),