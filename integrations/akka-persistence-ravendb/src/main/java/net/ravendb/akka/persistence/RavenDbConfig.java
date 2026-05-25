package net.ravendb.akka.persistence;

import com.typesafe.config.Config;

import java.util.List;
import java.util.Objects;

public final class RavenDbConfig {

    private final List<String> urls;
    private final String database;
    private final String certificatePath;
    private final String certificatePassword;
    private final String collection;
    private final boolean clusterWideTransaction;
    private final int writeTimeout;

    public RavenDbConfig(Config config) {
        this.urls = config.getStringList("urls");
        this.database = config.getString("database");
        this.certificatePath = config.getString("certificate-path");
        this.certificatePassword = config.getString("certificate-password");
        this.collection = config.getString("collection");
        this.clusterWideTransaction = config.getBoolean("cluster-wide-transaction");
        this.writeTimeout = config.getInt("write-timeout");
    }

    public List<String> urls() {
        return urls;
    }

    public String database() {
        return database;
    }

    public String certificatePath() {
        return certificatePath;
    }

    public String certificatePassword() {
        return certificatePassword;
    }

    public String collection() {
        return collection;
    }

    public boolean clusterWideTransaction() {
        return clusterWideTransaction;
    }

    public int writeTimeout() {
        return writeTimeout;
    }

    public String storeKey() {
        return String.join(",", urls) + "/" + database;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        RavenDbConfig that = (RavenDbConfig) o;
        return Objects.equals(urls, that.urls) && Objects.equals(database, that.database);
    }

    @Override
    public int hashCode() {
        return Objects.hash(urls, database);
    }
}
