-- Hours are cut in the session's time zone. Fails if dbt is not running in UTC.
select current_setting('TimeZone') as time_zone
where current_setting('TimeZone') <> 'UTC'
