package net.ravendb.akka.persistence.query;

import akka.NotUsed;
import akka.actor.ExtendedActorSystem;
import akka.persistence.query.EventEnvelope;
import akka.persistence.query.Offset;
import akka.persistence.query.javadsl.*;
import akka.serialization.Serialization;
import akka.serialization.SerializationExtension;
import akka.serialization.Serializer;
import akka.stream.javadsl.Source;
import com.typesafe.config.Config;
import net.ravendb.akka.persistence.RavenDbStoreHolder;
import net.ravendb.akka.persistence.journal.JournalEntry;
import net.ravendb.client.documents.IDocumentStore;
import net.ravendb.client.documents.session.IDocumentSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.stream.Collectors;

public class RavenDbReadJournal
        extends akka.persistence.query.javadsl.ReadJournal
        implements CurrentEventsByPersistenceIdQuery,
                   EventsByPersistenceIdQuery,
                   CurrentEventsByTagQuery,
                   EventsByTagQuery,
                   CurrentPersistenceIdsQuery,
                   PersistenceIdsQuery {

    public static final String IDENTIFIER = "akka.persistence.query.ravendb";

    private static final Logger log = LoggerFactory.getLogger(RavenDbReadJournal.class);

    private final ExtendedActorSystem system;
    private final QueryConfig config;
    private final IDocumentStore store;
    private final Serialization serialization;

    public RavenDbReadJournal(ExtendedActorSystem system, Config config) {
        this.system = system;
        this.config = new QueryConfig(config);
        this.serialization = SerializationExtension.get(system);
        this.store = RavenDbStoreHolder.getOrCreate(this.config);
    }

    @Override
    public Source<EventEnvelope, NotUsed> currentEventsByPersistenceId(
            String persistenceId, long fromSequenceNr, long toSequenceNr) {

        return Source.unfold(fromSequenceNr, currentSeqNr -> {
            if (currentSeqNr > toSequenceNr) {
                return Optional.empty();
            }

            try (IDocumentSession session = store.openSession()) {
                long batchEnd = Math.min(currentSeqNr + config.maxBufferSize() - 1, toSequenceNr);

                List<JournalEntry> entries = session.query(JournalEntry.class)
                        .whereEquals("persistenceId", persistenceId)
                        .whereGreaterThanOrEqual("sequenceNr", currentSeqNr)
                        .whereLessThanOrEqual("sequenceNr", batchEnd)
                        .whereEquals("deleted", false)
                        .orderBy("sequenceNr")
                        .take(config.maxBufferSize())
                        .toList();

                if (entries.isEmpty()) {
                    return Optional.empty();
                }

                List<EventEnvelope> envelopes = entries.stream()
                        .map(this::toEventEnvelope)
                        .collect(Collectors.toList());

                long nextSeqNr = entries.get(entries.size() - 1).getSequenceNr() + 1;
                return Optional.of(akka.japi.Pair.create(nextSeqNr, envelopes));
            }
        }).mapConcat(list -> list);
    }

    @Override
    public Source<EventEnvelope, NotUsed> eventsByPersistenceId(
            String persistenceId, long fromSequenceNr, long toSequenceNr) {

        return currentEventsByPersistenceId(persistenceId, fromSequenceNr, toSequenceNr)
                .concat(Source.tick(
                        Duration.ofMillis(config.refreshInterval()),
                        Duration.ofMillis(config.refreshInterval()),
                        "tick"
                ).flatMapConcat(tick -> {
                    try (IDocumentSession session = store.openSession()) {
                        JournalEntry latest = session.query(JournalEntry.class)
                                .whereEquals("persistenceId", persistenceId)
                                .orderByDescending("sequenceNr")
                                .firstOrDefault();

                        if (latest != null && latest.getSequenceNr() > toSequenceNr) {
                            return currentEventsByPersistenceId(
                                    persistenceId, toSequenceNr + 1, latest.getSequenceNr());
                        }
                        return Source.empty();
                    }
                }));
    }

    @Override
    public Source<EventEnvelope, NotUsed> currentEventsByTag(String tag, Offset offset) {
        long fromOrdering = resolveOffset(offset);

        return Source.unfold(fromOrdering, currentOffset -> {
            try (IDocumentSession session = store.openSession()) {
                List<EventTagEntry> tagEntries = session.query(EventTagEntry.class)
                        .whereEquals("tag", tag)
                        .whereGreaterThan("ordering", currentOffset)
                        .orderBy("ordering")
                        .take(config.maxBufferSize())
                        .toList();

                if (tagEntries.isEmpty()) {
                    return Optional.empty();
                }

                List<EventEnvelope> envelopes = new ArrayList<>();
                for (EventTagEntry tagEntry : tagEntries) {
                    JournalEntry journalEntry = session.load(JournalEntry.class, tagEntry.getJournalEntryId());
                    if (journalEntry != null && !journalEntry.isDeleted()) {
                        envelopes.add(toEventEnvelope(journalEntry, tagEntry.getOrdering()));
                    }
                }

                long nextOffset = tagEntries.get(tagEntries.size() - 1).getOrdering();
                return Optional.of(akka.japi.Pair.create(nextOffset, envelopes));
            }
        }).mapConcat(list -> list);
    }

    @Override
    public Source<EventEnvelope, NotUsed> eventsByTag(String tag, Offset offset) {
        long fromOrdering = resolveOffset(offset);

        return Source.unfold(fromOrdering, currentOffset -> {
            try (IDocumentSession session = store.openSession()) {
                List<EventTagEntry> tagEntries = session.query(EventTagEntry.class)
                        .whereEquals("tag", tag)
                        .whereGreaterThan("ordering", currentOffset)
                        .orderBy("ordering")
                        .take(config.maxBufferSize())
                        .toList();

                List<EventEnvelope> envelopes = new ArrayList<>();
                long nextOffset = currentOffset;

                for (EventTagEntry tagEntry : tagEntries) {
                    JournalEntry journalEntry = session.load(JournalEntry.class, tagEntry.getJournalEntryId());
                    if (journalEntry != null && !journalEntry.isDeleted()) {
                        envelopes.add(toEventEnvelope(journalEntry, tagEntry.getOrdering()));
                        nextOffset = tagEntry.getOrdering();
                    }
                }

                if (envelopes.isEmpty()) {
                    try {
                        Thread.sleep(config.refreshInterval());
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return Optional.empty();
                    }
                }

                return Optional.of(akka.japi.Pair.create(nextOffset, envelopes));
            }
        }).mapConcat(list -> list);
    }

    @Override
    public Source<String, NotUsed> currentPersistenceIds() {
        return Source.lazily(() -> {
            try (IDocumentSession session = store.openSession()) {
                List<String> ids = session.query(JournalEntry.class)
                        .selectFields(String.class, "persistenceId")
                        .distinct()
                        .toList();

                return Source.from(ids);
            }
        });
    }

    @Override
    public Source<String, NotUsed> persistenceIds() {
        return currentPersistenceIds()
                .concat(Source.tick(
                        Duration.ofMillis(config.refreshInterval()),
                        Duration.ofMillis(config.refreshInterval()),
                        "tick"
                ).flatMapConcat(tick -> {
                    try (IDocumentSession session = store.openSession()) {
                        List<String> ids = session.query(JournalEntry.class)
                                .selectFields(String.class, "persistenceId")
                                .distinct()
                                .toList();
                        return Source.from(ids);
                    }
                }));
    }

    private EventEnvelope toEventEnvelope(JournalEntry entry) {
        return toEventEnvelope(entry, entry.getSequenceNr());
    }

    private EventEnvelope toEventEnvelope(JournalEntry entry, long offset) {
        Object payload = deserializePayload(entry);
        return new EventEnvelope(
                Offset.sequence(offset),
                entry.getPersistenceId(),
                entry.getSequenceNr(),
                payload,
                entry.getTimestamp().toEpochMilli()
        );
    }

    private Object deserializePayload(JournalEntry entry) {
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

    private long resolveOffset(Offset offset) {
        if (offset instanceof akka.persistence.query.Sequence) {
            return ((akka.persistence.query.Sequence) offset).value();
        } else if (offset instanceof RavenDbOffset) {
            return ((RavenDbOffset) offset).sequenceOffset();
        }
        return 0L;
    }
}
