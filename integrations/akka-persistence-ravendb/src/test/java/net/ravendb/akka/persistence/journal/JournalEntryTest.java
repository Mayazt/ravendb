package net.ravendb.akka.persistence.journal;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.HashSet;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class JournalEntryTest {

    @Test
    void shouldGenerateCorrectDocumentId() {
        String id = JournalEntry.toDocumentId("actor-1", 42);
        assertThat(id).isEqualTo("JournalEvents/actor-1/0000000000000000042");
    }

    @Test
    void shouldSanitizeSlashesInPersistenceId() {
        String id = JournalEntry.toDocumentId("system/actor/child", 1);
        assertThat(id).isEqualTo("JournalEvents/system-actor-child/0000000000000000001");
    }

    @Test
    void shouldGenerateCorrectDocumentIdPrefix() {
        String prefix = JournalEntry.toDocumentIdPrefix("my-actor");
        assertThat(prefix).isEqualTo("JournalEvents/my-actor/");
    }

    @Test
    void shouldCreateEntryWithAllFields() {
        Set<String> tags = new HashSet<>();
        tags.add("tag1");
        tags.add("tag2");
        Instant now = Instant.now();

        JournalEntry entry = new JournalEntry(
                "test-actor", 5, "manifest", "writer-1",
                42, new byte[]{1, 2, 3}, "java.lang.String", now, tags
        );

        assertThat(entry.getPersistenceId()).isEqualTo("test-actor");
        assertThat(entry.getSequenceNr()).isEqualTo(5);
        assertThat(entry.getManifest()).isEqualTo("manifest");
        assertThat(entry.getWriterUuid()).isEqualTo("writer-1");
        assertThat(entry.getSerializerId()).isEqualTo(42);
        assertThat(entry.getPayload()).containsExactly(1, 2, 3);
        assertThat(entry.getPayloadType()).isEqualTo("java.lang.String");
        assertThat(entry.getTimestamp()).isEqualTo(now);
        assertThat(entry.getTags()).containsExactlyInAnyOrder("tag1", "tag2");
        assertThat(entry.isDeleted()).isFalse();
    }

    @Test
    void shouldPadSequenceNumberToNineteenDigits() {
        assertThat(JournalEntry.toDocumentId("a", 1))
                .endsWith("/0000000000000000001");
        assertThat(JournalEntry.toDocumentId("a", 999999999999L))
                .endsWith("/0000000999999999999");
    }
}
