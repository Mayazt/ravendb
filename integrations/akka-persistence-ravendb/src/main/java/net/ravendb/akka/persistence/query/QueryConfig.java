package net.ravendb.akka.persistence.query;

import com.typesafe.config.Config;
import net.ravendb.akka.persistence.RavenDbConfig;

public final class QueryConfig extends RavenDbConfig {

    private final String tagCollection;
    private final long refreshInterval;
    private final int maxBufferSize;

    public QueryConfig(Config config) {
        super(config);
        this.tagCollection = config.getString("tag-collection");
        this.refreshInterval = config.getLong("refresh-interval");
        this.maxBufferSize = config.getInt("max-buffer-size");
    }

    public String tagCollection() {
        return tagCollection;
    }

    public long refreshInterval() {
        return refreshInterval;
    }

    public int maxBufferSize() {
        return maxBufferSize;
    }
}
