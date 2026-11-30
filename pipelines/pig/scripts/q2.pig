-- Query 2: top 20 resources by request count, ties broken by resource_path ascending.
-- Distinct hosts in two algebraic GROUP steps (combiner-friendly) instead of a nested
-- DISTINCT over a bag that would hold every request of a resource.
SET job.name '$JOBNAME';
SET default_parallel 1;
IMPORT '/etl/pig/common_load.pig';
p = load_parsed('$PARSED');

-- step 1: one row per distinct (resource_path, host)
by_pair = GROUP p BY (resource_path, host);
pairs = FOREACH by_pair GENERATE
    FLATTEN(group) AS (resource_path, host),
    COUNT_STAR(p) AS n,
    SUM(p.bytes_transferred) AS b;

-- step 2: per resource_path; distinct hosts = number of pair rows
by_path = GROUP pairs BY resource_path;
per_path = FOREACH by_path GENERATE
    group AS resource_path,
    SUM(pairs.n) AS request_count,
    SUM(pairs.b) AS total_bytes,
    COUNT_STAR(pairs) AS distinct_host_count;

ranked = ORDER per_path BY request_count DESC, resource_path ASC;
top20 = LIMIT ranked 20;
-- resource_path LAST: it is the only field that may contain a TAB.
q2 = FOREACH top20 GENERATE request_count, total_bytes, distinct_host_count, resource_path;

STORE q2 INTO '$OUT' USING PigStorage('\t');
exec;
sh echo "##SECTION:ROWS";
fs -cat $OUT/part-*;
