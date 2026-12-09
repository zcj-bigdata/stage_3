package com.zcj.common.cluster;

import java.io.Serializable;

/**
 * An ingestion task taken by a worker and not acknowledged yet ({@link Ingest#IN_FLIGHT_MAP}).
 * It is written in the same Hazelcast transaction as the poll from the queue, so a task is
 * always either queued or in flight. If {@code deadline} passes (the worker died or hangs),
 * any ingestion worker moves it back to the queue with {@code attempt + 1}.
 */
public record IngestInFlight(IngestTask task, String worker, long takenAt, long deadline)
        implements Serializable {
}
