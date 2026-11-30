-- Query 3: hourly error analysis (error = status 400..599).
-- Step 1 groups by (date, hour, error_host) with error_host = '' for non-error requests
-- (hosts are never empty), so all non-error requests of an hour share one group.
-- error_rate = round_half_away_from_zero(errors / total, 4) with integer arithmetic:
--   k = (errors * 20000 + total) / (2 * total)   (long division), rate = k / 10000
SET job.name '$JOBNAME';
SET default_parallel 1;
IMPORT '/etl/pig/common_load.pig';
p = load_parsed('$PARSED');

flagged = FOREACH p GENERATE
    log_date, log_hour,
    ((status_code >= 400 AND status_code <= 599) ? 1 : 0) AS is_err,
    ((status_code >= 400 AND status_code <= 599) ? host : '') AS err_host;

by_hour_host = GROUP flagged BY (log_date, log_hour, err_host);
step1 = FOREACH by_hour_host GENERATE
    FLATTEN(group) AS (log_date, log_hour, err_host),
    COUNT_STAR(flagged) AS total,
    SUM(flagged.is_err) AS errors;
step1b = FOREACH step1 GENERATE
    log_date, log_hour, total, errors, (err_host == '' ? 0 : 1) AS is_err_host;

by_hour = GROUP step1b BY (log_date, log_hour);
step2 = FOREACH by_hour GENERATE
    FLATTEN(group) AS (log_date, log_hour),
    SUM(step1b.errors) AS error_request_count,
    SUM(step1b.total) AS total_request_count,
    SUM(step1b.is_err_host) AS distinct_error_hosts;

q3 = FOREACH step2 GENERATE
    log_date, log_hour, error_request_count, total_request_count,
    (double)((error_request_count * 20000L + total_request_count) / (2L * total_request_count))
        / 10000.0 AS error_rate,
    distinct_error_hosts;
q3_sorted = ORDER q3 BY log_date ASC, log_hour ASC;

STORE q3_sorted INTO '$OUT' USING PigStorage('\t');
exec;
sh echo "##SECTION:ROWS";
fs -cat $OUT/part-*;
