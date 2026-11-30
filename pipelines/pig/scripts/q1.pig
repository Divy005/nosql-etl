-- Query 1: daily traffic summary. Parameters: JOBNAME, PARSED (glob of all batches), OUT.
SET job.name '$JOBNAME';
SET default_parallel 1;
IMPORT '/etl/pig/common_load.pig';
p = load_parsed('$PARSED');

by_day_status = GROUP p BY (log_date, status_code);
q1 = FOREACH by_day_status GENERATE
    FLATTEN(group) AS (log_date, status_code),
    COUNT_STAR(p) AS request_count,
    SUM(p.bytes_transferred) AS total_bytes;
q1_sorted = ORDER q1 BY log_date ASC, status_code ASC;

STORE q1_sorted INTO '$OUT' USING PigStorage('\t');
exec;
sh echo "##SECTION:ROWS";
fs -cat $OUT/part-*;
