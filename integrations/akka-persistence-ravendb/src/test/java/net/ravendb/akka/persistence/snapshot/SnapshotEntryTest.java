package net.ravendb.akka.persistence.snapshot;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class SnapshotEntryTest {

    @Test
    void shouldGenerateCorrectDocumentId() {
        String id = SnapshotEntry.toDocumentId("my-actor", 10);
        assertThat(id).isEqualTo("Snapshots/my-actor/0000000000000000010");
    }

    @Test
    void shouldSanitizeSlashesInPersistenceId() {
        String id = SnapshotEntry.toDocumentId("system/actor", 1);
        assertThat(id).isEqualTo("Snapshots/system-actor/0000000000000000001");
    }

    @Test
    void shouldGenerateCorrectDocumentIdPrefix() {
        String prefix = SnapshotEntry.toDocumentIdPrefix("snap-actor");
        assertThat(prefix).isEqualTo("Snapshots/snap-actor/");
    }

    @Test
    void shouldCreateEntryWithAllFields() {
        Instant now = Instant.now();

        SnapshotEntry entry = new SnapshotEntry(
                "snap-actor", 3, "manifest",
                42, new byte[]{4, 5, 6}, "java.util.ArrayList", now
        );

        assertThat(entry.getPersistenceId()).isEqualTo("snap-actor");
        assertThat(entry.getSequenceNr()).isEqualTo(3);
        assertThat(entry.getManifest()).isEqualTo("manifest");
        assertThat(entry.getSerializerId()).isEqualTo(42);
        assertThat(entry.getPayload()).containsExactly(4, 5, 6);
        assertThat(entry.getPayloadType()).isEqualTo("java.util.ArrayList");
        assertThat(entry.getTimestamp()).isEqualTo(now);
        assertThat(entry.getId()).isEqualTo("Snapshots/snap-actor/0000000000000000003");
    }
}
