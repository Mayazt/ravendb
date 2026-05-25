package net.ravendb.akka.persistence.snapshot;

import java.time.Instant;

public class SnapshotEntry {

    private String id;
    private String persistenceId;
    private long sequenceNr;
    private String manifest;
    private int serializerId;
    private byte[] payload;
    private String payloadType;
    private Instant timestamp;

    public SnapshotEntry() {
    }

    public SnapshotEntry(String persistenceId, long sequenceNr, String manifest,
                         int serializerId, byte[] payload, String payloadType,
                         Instant timestamp) {
        this.id = toDocumentId(persistenceId, sequenceNr);
        this.persistenceId = persistenceId;
        this.sequenceNr = sequenceNr;
        this.manifest = manifest;
        this.serializerId = serializerId;
        this.payload = payload;
        this.payloadType = payloadType;
        this.timestamp = timestamp;
    }

    public static String toDocumentId(String persistenceId, long sequenceNr) {
        return "Snapshots/" + sanitize(persistenceId) + "/" + String.format("%019d", sequenceNr);
    }

    public static String toDocumentIdPrefix(String persistenceId) {
        return "Snapshots/" + sanitize(persistenceId) + "/";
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

    public int getSerializerId() { return serializerId; }
    public void setSerializerId(int serializerId) { this.serializerId = serializerId; }

    public byte[] getPayload() { return payload; }
    public void setPayload(byte[] payload) { this.payload = payload; }

    public String getPayloadType() { return payloadType; }
    public void setPayloadType(String payloadType) { this.payloadType = payloadType; }

    public Instant getTimestamp() { return timestamp; }
    public void setTimestamp(Instant timestamp) { this.timestamp = timestamp; }
}
