package net.ravendb.akka.persistence.query;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class RavenDbOffsetTest {

    @Test
    void shouldCreateSequenceOffset() {
        RavenDbOffset offset = RavenDbOffset.sequence(42);

        assertThat(offset.sequenceOffset()).isEqualTo(42);
        assertThat(offset.timestampOffset()).isEqualTo(Instant.EPOCH);
    }

    @Test
    void shouldCreateTimestampOffset() {
        Instant now = Instant.now();
        RavenDbOffset offset = RavenDbOffset.timestamp(now);

        assertThat(offset.sequenceOffset()).isEqualTo(0);
        assertThat(offset.timestampOffset()).isEqualTo(now);
    }

    @Test
    void shouldBeEqualForSameValues() {
        Instant ts = Instant.ofEpochMilli(1000);
        RavenDbOffset a = new RavenDbOffset(5, ts);
        RavenDbOffset b = new RavenDbOffset(5, ts);

        assertThat(a).isEqualTo(b);
        assertThat(a.hashCode()).isEqualTo(b.hashCode());
    }

    @Test
    void shouldNotBeEqualForDifferentValues() {
        RavenDbOffset a = RavenDbOffset.sequence(1);
        RavenDbOffset b = RavenDbOffset.sequence(2);

        assertThat(a).isNotEqualTo(b);
    }

    @Test
    void shouldHaveReadableToString() {
        RavenDbOffset offset = new RavenDbOffset(10, Instant.EPOCH);

        assertThat(offset.toString()).contains("sequence=10");
        assertThat(offset.toString()).contains("timestamp=");
    }
}
