package com.zcj.indexing.cluster;

import com.zcj.common.RecordFile;
import com.zcj.common.cluster.InFlightTask;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * CSV of the tasks acknowledged by this worker ({@code EVIDENCE_DIR/<worker>-index-tasks.csv}),
 * one line per task, appended and forced to disk. It is the indexing column of the
 * node-by-task matrix and the input of the freshness measurement. Same format in both
 * designs: {@code version} is the shard version (A) or the book generation (B).
 */
public class EvidenceLog {

    static final String HEADER = "task_id,book_id,shard,attempt,worker,origin,enqueued_at,taken_at,"
            + "committed_at,published_at,version,epoch,design";

    private final Path file;
    private final String worker;
    private final String design;

    public EvidenceLog(Path dir, String worker, String design) throws IOException {
        Files.createDirectories(dir);
        this.file = dir.resolve(worker + "-index-tasks.csv");
        this.worker = worker;
        this.design = design;
        if (!Files.exists(file)) {
            RecordFile.append(file, HEADER);
        }
    }

    public void acknowledged(InFlightTask task, int shard, long committedAt, long publishedAt,
                             long version, long epoch) throws IOException {
        RecordFile.append(file, String.join(",",
                task.task().taskId(), Integer.toString(task.task().bookId()), Integer.toString(shard),
                Integer.toString(task.task().attempt()), worker, task.task().origin(),
                Long.toString(task.task().enqueuedAt()), Long.toString(task.takenAt()),
                Long.toString(committedAt), Long.toString(publishedAt),
                Long.toString(version), Long.toString(epoch), design));
    }

    public Path file() {
        return file;
    }
}
