package com.zcj.indexing.cluster;

import java.lang.management.ManagementFactory;
import java.lang.management.MemoryUsage;

/**
 * CPU and memory of this process, reported by {@code GET /index/cluster/status} and sampled
 * every second by the benchmark. CPU loads are fractions of the whole host (0..1), as
 * reported by the JVM; {@code process_cpu_cores} converts the process load into cores.
 */
public record ResourceUsage(
        long timestamp,
        double processCpuLoad,
        double systemCpuLoad,
        double processCpuCores,
        int availableProcessors,
        long heapUsedMb,
        long heapMaxMb,
        long rssApproxMb
) {

    public static ResourceUsage sample() {
        double process = -1;
        double system = -1;
        if (ManagementFactory.getOperatingSystemMXBean() instanceof com.sun.management.OperatingSystemMXBean os) {
            process = os.getProcessCpuLoad();
            system = os.getCpuLoad();
        }
        int cpus = Runtime.getRuntime().availableProcessors();
        MemoryUsage heap = ManagementFactory.getMemoryMXBean().getHeapMemoryUsage();
        MemoryUsage nonHeap = ManagementFactory.getMemoryMXBean().getNonHeapMemoryUsage();
        long mb = 1024 * 1024;
        return new ResourceUsage(System.currentTimeMillis(), process, system,
                process < 0 ? -1 : process * cpus, cpus,
                heap.getUsed() / mb, heap.getMax() / mb, (heap.getCommitted() + nonHeap.getCommitted()) / mb);
    }
}
