package com.zcj.ingestion.cluster;

import com.zcj.common.RecordFile;
import com.zcj.common.cluster.IngestInFlight;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * CSV of the ingestion tasks executed by this worker
 * ({@code EVIDENCE_DIR/<worker>-ingest-tasks.csv}), one line per task, appended and forced to
 * disk. It is the ingestion column of the node-by-task matrix and the raw data of the
 * ingestion throughput ({@code confirmed_at} is the completion point of each document).
 *
 * <pre>
 *   status: downloaded         this worker fetched the book from the source and confirmed it
 *           already_confirmed  a repeated delivery: the document was already confirmed, only
 *                              its indexing task was enqueued again
 *           failed             dead-lettered (does not exist / invalid) or will be retried
 * </pre>
 */
public class IngestEvidence {

    static final String HEADER = "task_id,book_id,attempt,worker,origin,status,enqueued_at,taken_at,stored_at,"
            + "confirmed_at,replicas,holders,body_sha256,index_task_id,detail";

    private final Path file;
    private final String worker;

    public IngestEvidence(Path dir, String worker) throws IOException {
        Files.createDirectories(dir);
        this.file = dir.resolve(worker + "-ingest-tasks.csv");
        this.worker = worker;
        if (!Files.exists(file)) {
            RecordFile.append(file, HEADER);
        }
    }

    public synchronized void record(IngestInFlight task, String status, long storedAt, long confirmedAt,
                                    int replicas, String holders, String bodySha, String indexTaskId,
                                    String detail) throws IOException {
        RecordFile.append(file, String.join(",",
                task.task().taskId(), Integer.toString(task.task().bookId()),
                Integer.toString(task.task().attempt()), worker, clean(task.task().origin()), status,
                Long.toString(task.task().enqueuedAt()), Long.toString(task.takenAt()),
                Long.toString(storedAt), Long.toString(confirmedAt), Integer.toString(replicas),
                clean(holders), bodySha == null ? "" : bodySha, indexTaskId == null ? "" : indexTaskId,
                clean(detail)));
    }

    private static String clean(String value) {
        return value == null ? "" : value.replace(',', ';').replace('\n', ' ').replace('\r', ' ');
    }

    public Path file() {
        return file;
    }
}
