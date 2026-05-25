package net.ravendb.akka.persistence.journal;

import akka.actor.ActorSystem;
import akka.dispatch.Futures;
import akka.persistence.AtomicWrite;
import akka.persistence.PersistentRepr;
import akka.persistence.journal.japi.AsyncWriteJournal;
import akka.serialization.Serialization;
import akka.serialization.SerializationExtension;
import akka.serialization.Serializer;
import com.typesafe.config.Config;
import net.ravendb.akka.persistence.RavenDbConfig;
import net.ravendb.akka.persistence.RavenDbStoreHolder;
import net.ravendb.akka.persistence.query.EventTagEntry;
import net.ravendb.client.documents.IDocumentStore;
import net.ravendb.client.documents.session.IDocumentSession;
import net.ravendb.client.documents.session.IMetadataDictionary;
import net.ravendb.client.documents.session.SessionOptions;
import net.ravendb.client.documents.session.TransactionMode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import scala.collection.Iterator;
import scala.collection.immutable.Seq;
import scala.concurrent.Future;
import scala.jdk.javaapi.CollectionConverters;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

public class RavenDbJournal extends AsyncWriteJournal {

    private static final Logger log = LoggerFactory.getLogger(RavenDbJournal.class);

    private final IDocumentStore store;
    private final RavenDbConfig config;
    private final Serialization serialization;
    private final AtomicLong globalOrdering = new AtomicLong(System.currentTimeMillis());

    public RavenDbJournal(Config journalConfig) {
        this.config = new RavenDbConfig(journalConfig);
        ActorSystem system = context().system();
        this.serialization = SerializationExtension.get(system);
        this.store = RavenDbStoreHolder.getOrCreate(config);
    }

    @Override
    public Future<Iterable<Optional<Exception>>> doAsyncWriteMessages(Iterable<AtomicWrite> messages) {
        return Futures.future(() -> {
            List<Optional<Exception>> results = new ArrayList<>();

            for (AtomicWrite atomicWrite : messages) {
                try {
                    writeAtomicBatch(atomicWrite);
                    results.add(Optional.empty());
                } catch (Exception e) {
                    log.error("Failed to write atomic batch for persistenceId={}", atomicWrite.persistenceId(), e);
                    results.add(Optional.of(e));
                }
            }
            return results;
        }, context().dispatcher());
    }

    private void writeAtomicBatch(AtomicWrite atomicWrite) {
        SessionOptions options = new SessionOptions();
        if (config.clusterWideTransaction()) {
            options.setTransactionMode(TransactionMode.CLUSTER_WIDE);
        }

        try (IDocumentSession session = store.openSession(options)) {
            Seq<PersistentRepr> payloads = atomicWrite.payload();
            List<PersistentRepr> events = CollectionConverters.asJava(payloads);

            for (PersistentRepr repr : events) {
                Serializer serializer = serialization.findSerializerFor(repr.payload());
                byte[] serializedPayload = serializer.toBinary(repr.payload());
                String manifest = serializer.includeManifest()
                        ? repr.payload().getClass().getName()
                        : "";

                Set<String> tags = extractTags(repr);
                Instant now = Instant.now();

                JournalEntry entry = new JournalEntry(
                        repr.persistenceId(),
                        repr.sequenceNr(),
                        manifest,
                        repr.writerUuid(),
                        serializer.identifier(),
                        serializedPayload,
                        repr.payload().getClass().getName(),
                        now,
                        tags
                );

                session.store(entry, entry.getId());

                if (tags != null && !tags.isEmpty()) {
                    long ordering = globalOrdering.incrementAndGet();
                    for (String tag : tags) {
                        EventTagEntry tagEntry = new EventTagEntry(
                                tag,
                                repr.persistenceId(),
                                repr.sequenceNr(),
                                entry.getId(),
                                now,
                                ordering
                        );
                        session.store(tagEntry, tagEntry.getId());
                    }
                }
            }

            session.saveChanges();
            log.debug("Wrote {} events for persistenceId={}", events.size(), atomicWrite.persistenceId());
        }
    }

    @SuppressWarnings("unchecked")
    private Set<String> extractTags(PersistentRepr repr) {
        Set<String> tags = new HashSet<>();
        if (repr.payload() instanceof Tagged) {
            Tagged tagged = (Tagged) repr.payload();
            tags.addAll(CollectionConverters.asJava(tagged.tags()));
        }
        return tags;
    }

    @Override
    public Future<Void> doAsyncDeleteMessagesTo(String persistenceId, long toSequenceNr) {
        return Futures.future(() -> {
            try (IDocumentSession session = store.openSession()) {
                String prefix = JournalEntry.toDocumentIdPrefix(persistenceId);

                List<JournalEntry> entries = session.query(JournalEntry.class)
                        .whereEquals("persistenceId", persistenceId)
                        .whereLessThanOrEqual("sequenceNr", toSequenceNr)
                        .toList();

                for (JournalEntry entry : entries) {
                    entry.setDeleted(true);
                    session.store(entry, entry.getId());
                }

                session.saveChanges();
                log.debug("Marked {} events as deleted for persistenceId={} up to seqNr={}",
                        entries.size(), persistenceId, toSequenceNr);
            }
            return null;
        }, context().dispatcher());
    }

    @Override
    public Future<Void> doAsyncReplayMessages(String persistenceId, long fromSequenceNr,
                                               long toSequenceNr, long max,
                                               Consumer<PersistentRepr> replayCallback) {
        return Futures.future(() -> {
            try (IDocumentSession session = store.openSession()) {
                int take = (int) Math.min(max, Integer.MAX_VALUE);

                List<JournalEntry> entries = session.query(JournalEntry.class)
                        .whereEquals("persistenceId", persistenceId)
                        .whereGreaterThanOrEqual("sequenceNr", fromSequenceNr)
                        .whereLessThanOrEqual("sequenceNr", toSequenceNr)
                        .whereEquals("deleted", false)
                        .orderBy("sequenceNr")
                        .take(take)
                        .toList();

                for (JournalEntry entry : entries) {
                    PersistentRepr repr = deserializeEvent(entry);
                    replayCallback.accept(repr);
                }

                log.debug("Replayed {} events for persistenceId={} from {} to {}",
                        entries.size(), persistenceId, fromSequenceNr, toSequenceNr);
            }
            return null;
        }, context().dispatcher());
    }

    @Override
    public Future<Long> doAsyncReadHighestSequenceNr(String persistenceId, long fromSequenceNr) {
        return Futures.future(() -> {
            try (IDocumentSession session = store.openSession()) {
                JournalEntry entry = session.query(JournalEntry.class)
                        .whereEquals("persistenceId", persistenceId)
                        .orderByDescending("sequenceNr")
                        .firstOrDefault();

                long highestSeqNr = entry != null ? entry.getSequenceNr() : 0L;
                log.debug("Highest sequence number for persistenceId={} is {}", persistenceId, highestSeqNr);
                return highestSeqNr;
            }
        }, context().dispatcher());
    }

    private PersistentRepr deserializeEvent(JournalEntry entry) {
        Serializer serializer = serialization.serializerByIdentity().apply(entry.getSerializerId());
        Object payload;

        if (entry.getManifest() != null && !entry.getManifest().isEmpty()) {
            try {
                Class<?> clazz = Class.forName(entry.getManifest());
                payload = serializer.fromBinary(entry.getPayload(), clazz);
            } catch (ClassNotFoundException e) {
                payload = serializer.fromBinary(entry.getPayload(), Object.class);
            }
        } else {
            payload = serializer.fromBinary(entry.getPayload(), Object.class);
        }

        return PersistentRepr.apply(
                payload,
                entry.getSequenceNr(),
                entry.getPersistenceId(),
                entry.getManifest(),
                entry.isDeleted(),
                null,
                entry.getWriterUuid()
        );
    }

    public static final class Tagged {
        private final Object payload;
        private final scala.collection.immutable.Set<String> tags;

        public Tagged(Object payload, scala.collection.immutable.Set<String> tags) {
            this.payload = payload;
            this.tags = tags;
        }

        public Object payload() { return payload; }
        public scala.collection.immutable.Set<String> tags() { return tags; }
    }
}
