package net.ravendb.akka.persistence.query;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class EventTagEntryTest {

    @Test
    void shouldGenerateCorrectDocumentId() {
        String id = EventTagEntry.toDocumentId("my-tag", 100);
        assertThat(id).isEqualTo("EventTags/my-tag/0000000000000000100");
    }

    @Test
    void shouldCreateEntryWithAllFields() {
        Instant now = Instant.now();
        EventTagEntry entry = new EventTagEntry(
                "order-placed", "order-actor-1", 5,
                "JournalEvents/order-actor-1/0000000000000000005", now, 42
        );

        assertThat(entry.getTag()).isEqualTo("order-placed");
        assertThat(entry.getPersistenceId()).isEqualTo("order-actor-1");
        assertThat(entry.getSequenceNr()).isEqualTo(5);
        assertThat(entry.getJournalEntryId()).isEqualTo("JournalEvents/order-actor-1/0000000000000000005");
        assertThat(entry.getTimestamp()).isEqualTo(now);
        assertThat(entry.getOrdering()).isEqualTo(42);
        assertThat(entry.getId()).isEqualTo("EventTags/order-placed/0000000000000000042");
    }
}
