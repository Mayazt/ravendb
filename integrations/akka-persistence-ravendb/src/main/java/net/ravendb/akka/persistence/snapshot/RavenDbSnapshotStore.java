package net.ravendb.akka.persistence.snapshot;

import akka.actor.ActorSystem;
import akka.dispatch.Futures;
import akka.persistence.SelectedSnapshot;
import akka.persistence.SnapshotMetadata;
import akka.persistence.SnapshotSelectionCriteria;
import akka.persistence.snapshot.japi.SnapshotStore;
import akka.serialization.Serialization;
import akka.serialization.SerializationExtension;
import akka.serialization.Serializer;
import com.typesafe.config.Config;
import net.ravendb.akka.persistence.RavenDbConfig;
import net.ravendb.akka.persistence.RavenDbStoreHolder;
import net.ravendb.client.documents.IDocumentStore;
import net.ravendb.client.documents.session.IDocumentSession;
import net.ravendb.client.documents.session.SessionOptions;
import net.ravendb.client.documents.session.TransactionMode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import scala.concurrent.Future;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

public class RavenDbSnapshotStore extends SnapshotStore {

    private static final Logger log = LoggerFactory.getLogger(RavenDbSnapshotStore.class);

    private final IDocumentStore store;
    private final RavenDbConfig config;
    private final Serialization serialization;

    public RavenDbSnapshotStore(Config snapshotConfig) {
        this.config = new RavenDbConfig(snapshotConfig);
        ActorSystem system = context().system();
        this.serialization = SerializationExtension.get(system);
        this.store = RavenDbStoreHolder.getOrCreate(config);
    }

    @Override
    public Future<Optional<SelectedSnapshot>> doLoadAsync(String persistenceId,
                                                           SnapshotSelectionCriteria criteria) {
        return Futures.future(() -> {
            try (IDocumentSession session = store.openSession()) {
                List<SnapshotEntry> entries = session.query(SnapshotEntry.class)
                        .whereEquals("persistenceId", persistenceId)
                        .whereLessThanOrEqual("sequenceNr", criteria.maxSequenceNr())
                        .orderByDescending("sequenceNr")
                        .toList();

                for (SnapshotEntry entry : entries) {
                    long entryTimestamp = entry.getTimestamp().toEpochMilli();
                    if (entryTimestamp <= criteria.maxTimestamp()
                            && entry.getSequenceNr() >= criteria.minSequenceNr()
                            && entryTimestamp >= criteria.minTimestamp()) {

                        Object snapshot = deserializeSnapshot(entry);
                        SnapshotMetadata metadata = new SnapshotMetadata(
                                persistenceId,
                                entry.getSequenceNr(),
                                entry.getTimestamp().toEpochMilli()
                        );
                        log.debug("Loaded snapshot for persistenceId={} seqNr={}",
                                persistenceId, entry.getSequenceNr());
                        return Optional.of(new SelectedSnapshot(metadata, snapshot));
                    }
                }

                log.debug("No snapshot found for persistenceId={} matching criteria", persistenceId);
                return Optional.empty();
            }
        }, context().dispatcher());
    }

    @Override
    public Future<Void> doSaveAsync(SnapshotMetadata metadata, Object snapshot) {
        return Futures.future(() -> {
            SessionOptions options = new SessionOptions();
            if (config.clusterWideTransaction()) {
                options.setTransactionMode(TransactionMode.CLUSTER_WIDE);
            }

            try (IDocumentSession session = store.openSession(options)) {
                Serializer serializer = serialization.findSerializerFor(snapshot);
                byte[] serializedPayload = serializer.toBinary(snapshot);
                String manifest = serializer.includeManifest()
                        ? snapshot.getClass().getName()
                        : "";

                SnapshotEntry entry = new SnapshotEntry(
                        metadata.persistenceId(),
                        metadata.sequenceNr(),
                        manifest,
                        serializer.identifier(),
                        serializedPayload,
                        snapshot.getClass().getName(),
                        Instant.ofEpochMilli(metadata.timestamp())
                );

                session.store(entry, entry.getId());
                session.saveChanges();

                log.debug("Saved snapshot for persistenceId={} seqNr={}",
                        metadata.persistenceId(), metadata.sequenceNr());
            }
            return null;
        }, context().dispatcher());
    }

    @Override
    public Future<Void> doDeleteAsync(SnapshotMetadata metadata) {
        return Futures.future(() -> {
            try (IDocumentSession session = store.openSession()) {
                String docId = SnapshotEntry.toDocumentId(metadata.persistenceId(), metadata.sequenceNr());
                session.delete(docId);
                session.saveChanges();

                log.debug("Deleted snapshot for persistenceId={} seqNr={}",
                        metadata.persistenceId(), metadata.sequenceNr());
            }
            return null;
        }, context().dispatcher());
    }

    @Override
    public Future<Void> doDeleteAsync(String persistenceId, SnapshotSelectionCriteria criteria) {
        return Futures.future(() -> {
            try (IDocumentSession session = store.openSession()) {
                List<SnapshotEntry> entries = session.query(SnapshotEntry.class)
                        .whereEquals("persistenceId", persistenceId)
                        .whereLessThanOrEqual("sequenceNr", criteria.maxSequenceNr())
                        .whereGreaterThanOrEqual("sequenceNr", criteria.minSequenceNr())
                        .toList();

                for (SnapshotEntry entry : entries) {
                    long entryTimestamp = entry.getTimestamp().toEpochMilli();
                    if (entryTimestamp <= criteria.maxTimestamp()
                            && entryTimestamp >= criteria.minTimestamp()) {
                        session.delete(entry.getId());
                    }
                }

                session.saveChanges();
                log.debug("Deleted snapshots for persistenceId={} matching criteria", persistenceId);
            }
            return null;
        }, context().dispatcher());
    }

    private Object deserializeSnapshot(SnapshotEntry entry) {
        Serializer serializer = serialization.serializerByIdentity().apply(entry.getSerializerId());

        if (entry.getManifest() != null && !entry.getManifest().isEmpty()) {
            try {
                Class<?> clazz = Class.forName(entry.getManifest());
                return serializer.fromBinary(entry.getPayload(), clazz);
            } catch (ClassNotFoundException e) {
                return serializer.fromBinary(entry.getPayload(), Object.class);
            }
        }
        return serializer.fromBinary(entry.getPayload(), Object.class);
    }
}
