package net.ravendb.akka.persistence.journal;

import java.time.Instant;
import java.util.Set;

public class JournalEntry {

    private String id;
    private String persistenceId;
    private long sequenceNr;
    private String manifest;
    private String writerUuid;
    private int serializerId;
    private byte[] payload;
    private String payloadType;
    private Instant timestamp;
    private Set<String> tags;
    private boolean deleted;

    public JournalEntry() {
    }

    public JournalEntry(String persistenceId, long sequenceNr, String manifest,
                        String writerUuid, int serializerId, byte[] payload,
                        String payloadType, Instant timestamp, Set<String> tags) {
        this.id = toDocumentId(persistenceId, sequenceNr);
        this.persistenceId = persistenceId;
        this.sequenceNr = sequenceNr;
        this.manifest = manifest;
        this.writerUuid = writerUuid;
        this.serializerId = serializerId;
        this.payload = payload;
        this.payloadType = payloadType;
        this.timestamp = timestamp;
        this.tags = tags;
        this.deleted = false;
    }

    public static String toDocumentId(String persistenceId, long sequenceNr) {
        return "JournalEvents/" + sanitize(persistenceId) + "/" + String.format("%019d", sequenceNr);
    }

    public static String toDocumentIdPrefix(String persistenceId) {
        return "JournalEvents/" + sanitize(persistenceId) + "/";
    }

    private static String sanitize(String persistenceId) {
        return persistenceId.replace('/', '-');
    }

    public String getId() { return id; }
    public void setId(String id) { this.id = id; }

    public String getPersistenceId() { return persistenceId; }
    public void setPersistenceId(String persistenceId) { this.persistenceId = persistenceId; }

    public long getSequenceNr() { return sequenceNr; }
    public void setSequenceNr(long sequenceNr) { this.sequenceNr = sequenceNr; }

    public String getManifest() { return manifest; }
    public void setManifest(String manifest) { this.manifest = manifest; }

    public String getWriterUuid() { return writerUuid; }
    public void setWriterUuid(String writerUuid) { this.writerUuid = writerUuid; }

    public int getSerializerId() { return serializerId; }
    public void setSerializerId(int serializerId) { this.serializerId = serializerId; }

    public byte[] getPayload() { return payload; }
    public void setPayload(byte[] payload) { this.payload = payload; }

    public String getPayloadType() { return payloadType; }
    public void setPayloadType(String payloadType) { this.payloadType = payloadType; }

    public Instant getTimestamp() { return timestamp; }
    public void setTimestamp(Instant timestamp) { this.timestamp = timestamp; }

    public Set<String> getTags() { return tags; }
    public void setTags(Set<String> tags) { this.tags = tags; }

    public boolean isDeleted() { return deleted; }
    public void setDeleted(boolean deleted) { this.deleted = deleted; }
}
