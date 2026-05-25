package net.ravendb.akka.persistence.query;

import akka.persistence.query.Offset;

import java.time.Instant;
import java.util.Objects;

public final class RavenDbOffset extends Offset {

    private final long sequenceOffset;
    private final Instant timestampOffset;

    public RavenDbOffset(long sequenceOffset, Instant timestampOffset) {
        this.sequenceOffset = sequenceOffset;
        this.timestampOffset = timestampOffset;
    }

    public static RavenDbOffset sequence(long offset) {
        return new RavenDbOffset(offset, Instant.EPOCH);
    }

    public static RavenDbOffset timestamp(Instant offset) {
        return new RavenDbOffset(0, offset);
    }

    public long sequenceOffset() {
        return sequenceOffset;
    }

    public Instant timestampOffset() {
        return timestampOffset;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        RavenDbOffset that = (RavenDbOffset) o;
        return sequenceOffset == that.sequenceOffset && Objects.equals(timestampOffset, that.timestampOffset);
    }

    @Override
    public int hashCode() {
        return Objects.hash(sequenceOffset, timestampOffset);
    }

    @Override
    public String toString() {
        return "RavenDbOffset(sequence=" + sequenceOffset + ", timestamp=" + timestampOffset + ")";
    }
}
