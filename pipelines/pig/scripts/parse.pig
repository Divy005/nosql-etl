-- Pig pipeline, per batch: load one raw batch into HDFS and parse it with Pig Latin.
--
-- Parameters: JOBNAME, STAGED (batch file in the container), RAW (its HDFS copy),
--             PARSED, MALFORMED, COUNTS (HDFS output folders of this batch).
-- Input lines:  <line_no> TAB <raw log line>       (the prefix is framing only)
-- Output:  PARSED     BinStorage, one typed tuple per parsed line (all derived fields)
--          MALFORMED  line_no TAB raw line, one per malformed line (never dropped)
--          COUNTS     ok TAB n   (ok = 1 parsed, 0 malformed)
--
-- Regexes = spec/parsing_spec.md, byte for byte (unit test: tests/test_pig_scripts.py).
-- Backslashes are doubled because Pig string literals unescape them. "(?d)" (UNIX_LINES)
-- makes Java's "." and "$" treat only \n as a line terminator, like Python and PCRE.
-- REGEX_EXTRACT_ALL uses Matcher.matches(), i.e. it must match the WHOLE line.

SET job.name '$JOBNAME';
SET default_parallel 1;

-- 1. Load: raw batch -> HDFS.
fs -put -f $STAGED $RAW;

raw_lines = LOAD '$RAW' USING TextLoader() AS (rec:chararray);

framed = FOREACH raw_lines GENERATE
    FLATTEN(REGEX_EXTRACT_ALL(rec, '(?d)^(\\d+)\\t(.*)$')) AS (line_no_s:chararray, line:chararray);

-- 2. Line regex (11 groups) and month check. No match or a month outside Jan..Dec
--    (case-sensitive) = malformed.
matched = FOREACH framed GENERATE
    (long)line_no_s AS line_no,
    line,
    REGEX_EXTRACT_ALL(line, '(?d)^(\\S+) \\S+ \\S+ \\[(\\d{2})/([A-Za-z]{3})/(\\d{4}):(\\d{2}):(\\d{2}):(\\d{2}) ([+-]\\d{4})\\] "(.*)" (\\d{3}) (\\d+|-)\\s*$') AS g;

tagged = FOREACH matched GENERATE
    line_no, line, g,
    (g is null ? 0 : ((chararray)g.$2 matches 'Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec' ? 1 : 0)) AS ok;

SPLIT tagged INTO good IF ok == 1, bad IF ok == 0;

-- 3. Derived fields of parsed lines.
fields = FOREACH good GENERATE
    line_no,
    (chararray)g.$0 AS host,
    (chararray)g.$1 AS dd,
    (CASE (chararray)g.$2
        WHEN 'Jan' THEN '01' WHEN 'Feb' THEN '02' WHEN 'Mar' THEN '03' WHEN 'Apr' THEN '04'
        WHEN 'May' THEN '05' WHEN 'Jun' THEN '06' WHEN 'Jul' THEN '07' WHEN 'Aug' THEN '08'
        WHEN 'Sep' THEN '09' WHEN 'Oct' THEN '10' WHEN 'Nov' THEN '11' WHEN 'Dec' THEN '12'
     END) AS mm,
    (chararray)g.$3 AS yyyy,
    (chararray)g.$4 AS hh,
    (chararray)g.$5 AS mi,
    (chararray)g.$6 AS ss,
    -- request split; no match (e.g. empty request "") -> method/path/protocol all ''
    REGEX_EXTRACT_ALL((chararray)g.$8, '(?d)^(\\S+)\\s+(.*?)(?:\\s+(HTTP/\\S+))?\\s*$') AS req,
    (chararray)g.$9 AS st,
    (chararray)g.$10 AS nbytes;

parsed = FOREACH fields GENERATE
    line_no,
    host,
    CONCAT(yyyy, '-', mm, '-', dd, ' ', hh, ':', mi, ':', ss) AS log_timestamp,
    CONCAT(yyyy, '-', mm, '-', dd) AS log_date,
    (int)hh AS log_hour,
    ((chararray)req.$0 is null ? '' : (chararray)req.$0) AS http_method,
    ((chararray)req.$1 is null ? '' : (chararray)req.$1) AS resource_path,
    ((chararray)req.$2 is null ? '' : (chararray)req.$2) AS protocol_version,
    (int)st AS status_code,
    (nbytes == '-' ? 0L : (long)nbytes) AS bytes_transferred;

malformed = FOREACH bad GENERATE line_no, line;

counts = FOREACH (GROUP tagged BY ok) GENERATE group AS ok, COUNT_STAR(tagged) AS n;

STORE parsed INTO '$PARSED' USING BinStorage();
STORE malformed INTO '$MALFORMED' USING PigStorage('\t');
STORE counts INTO '$COUNTS' USING PigStorage('\t');

-- Run the stores above now (multi-query: one scan of the batch), then report back.
exec;

fs -rm -f -skipTrash $RAW;
sh echo "##SECTION:COUNTS";
fs -cat $COUNTS/part-*;
sh echo "##SECTION:MALFORMED";
fs -cat $MALFORMED/part-*;
