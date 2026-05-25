package net.ravendb.akka.persistence.query;

import java.time.Instant;

public class EventTagEntry {

    private String id;
    private String tag;
    private String persistenceId;
    private long sequenceNr;
    private String journalEntryId;
    private Instant timestamp;
    private long ordering;

    public EventTagEntry() {
    }

    public EventTagEntry(String tag, String persistenceId, long sequenceNr,
                         String journalEntryId, Instant timestamp, long ordering) {
        this.id = toDocumentId(tag, ordering);
        this.tag = tag;
        this.persistenceId = persistenceId;
        this.sequenceNr = sequenceNr;
        this.journalEntryId = journalEntryId;
        this.timestamp = timestamp;
        this.ordering = ordering;
    }

    public static String toDocumentId(String tag, long ordering) {
        return "EventTags/" + tag + "/" + String.format("%019d", ordering);
    }

    public String getId() { return id; }
    public void setId(String id) { this.id = id; }

    public String getTag() { return tag; }
    public void setTag(String tag) { this.tag = tag; }

    public String getPersistenceId() { return persistenceId; }
    public void setPersistenceId(String persistenceId) { this.persistenceId = persistenceId; }

    public long getSequenceNr() { return sequenceNr; }
    public void setSequenceNr(long sequenceNr) { this.sequenceNr = sequenceNr; }

    public String getJournalEntryId() { return journalEntryId; }
    public void setJournalEntryId(String journalEntryId) { this.journalEntryId = journalEntryId; }

    public Instant getTimestamp() { return timestamp; }
    public void setTimestamp(Instant timestamp) { this.timestamp = timestamp; }

    public long getOrdering() { return ordering; }
    public void setOrdering(long ordering) { this.ordering = ordering; }
}
