package net.ravendb.akka.persistence.query;

import akka.actor.ActorRef;
import akka.actor.Props;
import akka.persistence.query.EventEnvelope;
import akka.persistence.query.Offset;
import akka.persistence.query.PersistenceQuery;
import akka.stream.Materializer;
import akka.stream.javadsl.Sink;
import akka.testkit.javadsl.TestKit;
import net.ravendb.akka.persistence.RavenDbTestBase;
import net.ravendb.akka.persistence.TestPersistentActor;
import net.ravendb.akka.persistence.TestPersistentActor.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class RavenDbReadJournalTest extends RavenDbTestBase {

    private RavenDbReadJournal readJournal;
    private Materializer materializer;
    private String persistenceId;

    @BeforeEach
    void beforeEach() {
        persistenceId = "query-test-" + UUID.randomUUID().toString().substring(0, 8);
        readJournal = PersistenceQuery.get(system)
                .getReadJournalFor(RavenDbReadJournal.class, RavenDbReadJournal.IDENTIFIER);
        materializer = Materializer.createMaterializer(system);
    }

    @Test
    void shouldQueryCurrentEventsByPersistenceId() throws Exception {
        new TestKit(system) {{
            ActorRef actor = system.actorOf(Props.create(
                    TestPersistentActor.class, () -> new TestPersistentActor(persistenceId)));

            actor.tell(new Cmd("event-1"), getRef());
            expectMsgClass(Duration.ofSeconds(10), Ack.class);

            actor.tell(new Cmd("event-2"), getRef());
            expectMsgClass(Duration.ofSeconds(10), Ack.class);

            actor.tell(new Cmd("event-3"), getRef());
            expectMsgClass(Duration.ofSeconds(10), Ack.class);

            Thread.sleep(1000);

            CompletionStage<List<EventEnvelope>> result = readJournal
                    .currentEventsByPersistenceId(persistenceId, 1, Long.MAX_VALUE)
                    .runWith(Sink.seq(), materializer);

            List<EventEnvelope> envelopes = result.toCompletableFuture().get(10, TimeUnit.SECONDS);

            assertThat(envelopes).hasSize(3);
            assertThat(envelopes.get(0).persistenceId()).isEqualTo(persistenceId);
            assertThat(envelopes.get(0).sequenceNr()).isEqualTo(1);
            assertThat(envelopes.get(1).sequenceNr()).isEqualTo(2);
            assertThat(envelopes.get(2).sequenceNr()).isEqualTo(3);
        }};
    }

    @Test
    void shouldQueryCurrentEventsByPersistenceIdWithRange() throws Exception {
        new TestKit(system) {{
            ActorRef actor = system.actorOf(Props.create(
                    TestPersistentActor.class, () -> new TestPersistentActor(persistenceId)));

            for (int i = 1; i <= 5; i++) {
                actor.tell(new Cmd("event-" + i), getRef());
                expectMsgClass(Duration.ofSeconds(10), Ack.class);
            }

            Thread.sleep(1000);

            CompletionStage<List<EventEnvelope>> result = readJournal
                    .currentEventsByPersistenceId(persistenceId, 2, 4)
                    .runWith(Sink.seq(), materializer);

            List<EventEnvelope> envelopes = result.toCompletableFuture().get(10, TimeUnit.SECONDS);

            assertThat(envelopes).hasSize(3);
            assertThat(envelopes.get(0).sequenceNr()).isEqualTo(2);
            assertThat(envelopes.get(1).sequenceNr()).isEqualTo(3);
            assertThat(envelopes.get(2).sequenceNr()).isEqualTo(4);
        }};
    }

    @Test
    void shouldReturnEmptyForNonExistentPersistenceId() throws Exception {
        CompletionStage<List<EventEnvelope>> result = readJournal
                .currentEventsByPersistenceId("nonexistent-" + UUID.randomUUID(), 1, Long.MAX_VALUE)
                .runWith(Sink.seq(), materializer);

        List<EventEnvelope> envelopes = result.toCompletableFuture().get(10, TimeUnit.SECONDS);

        assertThat(envelopes).isEmpty();
    }

    @Test
    void shouldQueryCurrentPersistenceIds() throws Exception {
        new TestKit(system) {{
            String id1 = persistenceId + "-a";
            String id2 = persistenceId + "-b";

            ActorRef actor1 = system.actorOf(Props.create(
                    TestPersistentActor.class, () -> new TestPersistentActor(id1)));
            ActorRef actor2 = system.actorOf(Props.create(
                    TestPersistentActor.class, () -> new TestPersistentActor(id2)));

            actor1.tell(new Cmd("e1"), getRef());
            expectMsgClass(Duration.ofSeconds(10), Ack.class);

            actor2.tell(new Cmd("e2"), getRef());
            expectMsgClass(Duration.ofSeconds(10), Ack.class);

            Thread.sleep(1000);

            CompletionStage<List<String>> result = readJournal
                    .currentPersistenceIds()
                    .runWith(Sink.seq(), materializer);

            List<String> ids = result.toCompletableFuture().get(10, TimeUnit.SECONDS);

            assertThat(ids).contains(id1, id2);
        }};
    }

    @Test
    void shouldQueryCurrentEventsByTag() throws Exception {
        new TestKit(system) {{
            ActorRef actor = system.actorOf(Props.create(
                    TaggedTestActor.class, () -> new TaggedTestActor(persistenceId)));

            actor.tell(new TaggedCmd("tagged-event-1", "test-tag"), getRef());
            expectMsgClass(Duration.ofSeconds(10), Ack.class);

            actor.tell(new TaggedCmd("tagged-event-2", "test-tag"), getRef());
            expectMsgClass(Duration.ofSeconds(10), Ack.class);

            Thread.sleep(1000);

            CompletionStage<List<EventEnvelope>> result = readJournal
                    .currentEventsByTag("test-tag", Offset.noOffset())
                    .runWith(Sink.seq(), materializer);

            List<EventEnvelope> envelopes = result.toCompletableFuture().get(10, TimeUnit.SECONDS);

            assertThat(envelopes).hasSize(2);
        }};
    }

    public static class TaggedCmd implements java.io.Serializable {
        public final String data;
        public final String tag;
        public TaggedCmd(String data, String tag) {
            this.data = data;
            this.tag = tag;
        }
    }

    public static class TaggedTestActor extends akka.persistence.AbstractPersistentActor {
        private final String id;

        public TaggedTestActor(String id) { this.id = id; }

        @Override
        public String persistenceId() { return id; }

        @Override
        public Receive createReceiveRecover() {
            return receiveBuilder()
                    .matchAny(msg -> {})
                    .build();
        }

        @Override
        public Receive createReceive() {
            return receiveBuilder()
                    .match(TaggedCmd.class, cmd -> {
                        scala.collection.immutable.Set<String> tags =
                                scala.collection.immutable.Set$.MODULE$.<String>empty()
                                        .$plus(cmd.tag);
                        net.ravendb.akka.persistence.journal.RavenDbJournal.Tagged tagged =
                                new net.ravendb.akka.persistence.journal.RavenDbJournal.Tagged(cmd.data, tags);
                        persist(tagged, evt -> {
                            getSender().tell(new Ack(cmd.data), getSelf());
                        });
                    })
                    .build();
        }
    }
}
