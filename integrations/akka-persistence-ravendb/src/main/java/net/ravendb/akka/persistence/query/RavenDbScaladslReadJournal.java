package net.ravendb.akka.persistence.query;

import akka.NotUsed;
import akka.persistence.query.EventEnvelope;
import akka.persistence.query.Offset;
import akka.persistence.query.scaladsl.*;
import akka.stream.scaladsl.Source;

public class RavenDbScaladslReadJournal
        extends akka.persistence.query.scaladsl.ReadJournal
        implements CurrentEventsByPersistenceIdQuery,
                   EventsByPersistenceIdQuery,
                   CurrentEventsByTagQuery,
                   EventsByTagQuery,
                   CurrentPersistenceIdsQuery,
                   PersistenceIdsQuery {

    private final RavenDbReadJournal javadsl;

    public RavenDbScaladslReadJournal(RavenDbReadJournal javadsl) {
        this.javadsl = javadsl;
    }

    @Override
    public Source<EventEnvelope, NotUsed> currentEventsByPersistenceId(
            String persistenceId, long fromSequenceNr, long toSequenceNr) {
        return javadsl.currentEventsByPersistenceId(persistenceId, fromSequenceNr, toSequenceNr).asScala();
    }

    @Override
    public Source<EventEnvelope, NotUsed> eventsByPersistenceId(
            String persistenceId, long fromSequenceNr, long toSequenceNr) {
        return javadsl.eventsByPersistenceId(persistenceId, fromSequenceNr, toSequenceNr).asScala();
    }

    @Override
    public Source<EventEnvelope, NotUsed> currentEventsByTag(String tag, Offset offset) {
        return javadsl.currentEventsByTag(tag, offset).asScala();
    }

    @Override
    public Source<EventEnvelope, NotUsed> eventsByTag(String tag, Offset offset) {
        return javadsl.eventsByTag(tag, offset).asScala();
    }

    @Override
    public Source<String, NotUsed> currentPersistenceIds() {
        return javadsl.currentPersistenceIds().asScala();
    }

    @Override
    public Source<String, NotUsed> persistenceIds() {
        return javadsl.persistenceIds().asScala();
    }
}
