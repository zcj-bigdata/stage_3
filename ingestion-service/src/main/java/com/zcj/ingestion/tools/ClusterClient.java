package com.zcj.ingestion.tools;

import com.hazelcast.client.HazelcastClient;
import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.core.HazelcastInstance;
import com.zcj.common.Config;

import java.util.Arrays;

/**
 * Connects the ingestion tools to the cluster as a Hazelcast <b>client</b>: it can enqueue
 * tasks and read the maps, but stores no partition, so it does not change the placement or
 * the load of the members being measured.
 */
final class ClusterClient {

    private ClusterClient() {
    }

    static HazelcastInstance connect(Args args) {
        ClientConfig config = new ClientConfig();
        config.setClusterName(args.get("cluster", Config.get("HZ_CLUSTER_NAME", "zcj-search")));
        String members = args.get("members", Config.get("HZ_MEMBERS", "127.0.0.1"));
        config.getNetworkConfig().addAddress(Arrays.stream(members.split("[,\\s]+"))
                .filter(s -> !s.isBlank()).toArray(String[]::new));
        config.setProperty("hazelcast.logging.type", "slf4j");
        return HazelcastClient.newHazelcastClient(config);
    }

    static java.util.List<String> split(String value) {
        return Arrays.stream(value.split(",")).map(String::trim).filter(s -> !s.isEmpty()).toList();
    }
}
