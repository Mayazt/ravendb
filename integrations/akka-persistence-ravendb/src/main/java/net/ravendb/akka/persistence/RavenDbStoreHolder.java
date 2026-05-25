package net.ravendb.akka.persistence;

import net.ravendb.client.documents.DocumentStore;
import net.ravendb.client.documents.IDocumentStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.security.KeyStore;
import java.io.FileInputStream;
import java.util.concurrent.ConcurrentHashMap;

public final class RavenDbStoreHolder {

    private static final Logger log = LoggerFactory.getLogger(RavenDbStoreHolder.class);
    private static final ConcurrentHashMap<String, IDocumentStore> stores = new ConcurrentHashMap<>();

    private RavenDbStoreHolder() {
    }

    public static IDocumentStore getOrCreate(RavenDbConfig config) {
        String key = config.storeKey();
        return stores.computeIfAbsent(key, k -> createStore(config));
    }

    private static IDocumentStore createStore(RavenDbConfig config) {
        log.info("Creating RavenDB DocumentStore for database '{}' at {}", config.database(), config.urls());

        DocumentStore store = new DocumentStore();
        store.setUrls(config.urls().toArray(new String[0]));
        store.setDatabase(config.database());

        if (config.certificatePath() != null && !config.certificatePath().isEmpty()) {
            try {
                KeyStore clientStore = KeyStore.getInstance("PKCS12");
                char[] password = config.certificatePassword() != null
                        ? config.certificatePassword().toCharArray()
                        : new char[0];
                try (FileInputStream fis = new FileInputStream(config.certificatePath())) {
                    clientStore.load(fis, password);
                }
                store.setCertificate(clientStore);
            } catch (Exception e) {
                throw new RuntimeException("Failed to load RavenDB client certificate from: " + config.certificatePath(), e);
            }
        }

        store.initialize();
        return store;
    }

    public static void closeAll() {
        stores.forEach((key, store) -> {
            try {
                store.close();
            } catch (Exception e) {
                log.warn("Error closing DocumentStore {}", key, e);
            }
        });
        stores.clear();
    }
}
