-- Macro shared by q1/q2/q3.pig: every parsed record of every batch of the run.
DEFINE load_parsed(path) RETURNS records {
    $records = LOAD '$path' USING BinStorage() AS (
        line_no:long, host:chararray, log_timestamp:chararray, log_date:chararray,
        log_hour:int, http_method:chararray, resource_path:chararray,
        protocol_version:chararray, status_code:int, bytes_transferred:long);
};
