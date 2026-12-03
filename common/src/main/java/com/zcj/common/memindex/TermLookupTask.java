package com.zcj.common.memindex;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.core.HazelcastInstanceAware;
import com.hazelcast.map.IMap;
import com.hazelcast.query.Predicates;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;

/**
 * Looks up one term on the member that owns its partition (sent with
 * {@code IExecutorService.submitToKeyOwner(task, term)}). The postings of the term are read
 * locally and only the number of occurrences per book travels back, not the positions.
 */
public class TermLookupTask implements Callable<TermHits>, HazelcastInstanceAware, Serializable {

    private final String term;
    private transient HazelcastInstance hz;

    public TermLookupTask(String term) {
        this.term = term;
    }

    @Override
    public void setHazelcastInstance(HazelcastInstance hazelcastInstance) {
        this.hz = hazelcastInstance;
    }

    @Override
    public TermHits call() {
        long start = System.nanoTime();
        IMap<PostingKey, String> postings = hz.getMap(MemoryIndex.POSTINGS_MAP);
        List<TermHits.Hit> hits = new ArrayList<>();
        for (Map.Entry<PostingKey, String> e : postings.entrySet(
                Predicates.partitionPredicate(term, Predicates.equal("__key.term", term)))) {
            hits.add(new TermHits.Hit(e.getKey().getBookId(), e.getKey().getGeneration(),
                    MemoryIndex.occurrences(e.getValue())));
        }
        int partition = hz.getPartitionService().getPartition(term).getPartitionId();
        return new TermHits(term, MemoryIndex.memberName(hz.getCluster().getLocalMember()), partition, hits,
                (System.nanoTime() - start) / 1000);
    }
}
