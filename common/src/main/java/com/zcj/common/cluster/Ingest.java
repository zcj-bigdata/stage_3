package com.zcj.common.cluster;

/**
 * Names of the Hazelcast structures of distributed ingestion (Stage 3), shared by the
 * ingestion workers, the indexers (which read documents through {@link DocumentReplicas})
 * and the tools. All of them keep Hazelcast's default of one synchronous backup.
 *
 * <pre>
 *   ingest-tasks       IQueue   IngestTask                 books waiting to be downloaded
 *   ingest-in-flight   IMap     taskId -> IngestInFlight   taken, not acknowledged (lease)
 *   ingest-dead-letter IMap     bookId -> reason           failed permanently / too often
 *   ingest-requested   IMap     bookId -> taskId           one pending task per book (dedup)
 *   ingest-documents   IMap     bookId -> DocumentRecord   confirmed documents and their holders
 *   ingest-workers     IMap/TTL workerId -> URL            live ingestion workers (heartbeat)
 * </pre>
 */
public final class Ingest {

    public static final String TASK_QUEUE = "ingest-tasks";
    public static final String IN_FLIGHT_MAP = "ingest-in-flight";
    public static final String DEAD_LETTER_MAP = "ingest-dead-letter";
    public static final String REQUESTED_MAP = "ingest-requested";
    public static final String DOCUMENTS_MAP = "ingest-documents";
    public static final String WORKERS_MAP = "ingest-workers";

    private Ingest() {
    }
}
