package net.ravendb.akka.persistence.snapshot;

import akka.actor.ActorRef;
import akka.actor.Props;
import akka.persistence.*;
import akka.testkit.javadsl.TestKit;
import net.ravendb.akka.persistence.RavenDbTestBase;
import net.ravendb.akka.persistence.TestPersistentActor;
import net.ravendb.akka.persistence.TestPersistentActor.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class RavenDbSnapshotStoreTest extends RavenDbTestBase {

    private String persistenceId;

    @BeforeEach
    void beforeEach() {
        persistenceId = "snap-test-" + UUID.randomUUID().toString().substring(0, 8);
    }

    @Test
    void shouldSaveAndRecoverFromSnapshot() {
        new TestKit(system) {{
            ActorRef actor = system.actorOf(Props.create(
                    SnapshotTestActor.class, () -> new SnapshotTestActor(persistenceId)));

            actor.tell(new Cmd("event-1"), getRef());
            expectMsgClass(Duration.ofSeconds(10), Ack.class);

            actor.tell(new Cmd("event-2"), getRef());
            expectMsgClass(Duration.ofSeconds(10), Ack.class);

            actor.tell(new TakeSnapshot(), getRef());
            expectMsgClass(Duration.ofSeconds(10), SnapshotAck.class);

            actor.tell(new Cmd("event-3"), getRef());
            expectMsgClass(Duration.ofSeconds(10), Ack.class);

            system.stop(actor);
            Thread.sleep(500);

            ActorRef recovered = system.actorOf(Props.create(
                    SnapshotTestActor.class, () -> new SnapshotTestActor(persistenceId)));

            recovered.tell(new GetEvents(), getRef());
            EventList result = expectMsgClass(Duration.ofSeconds(10), EventList.class);

            assertThat(result.events).containsExactly("event-1", "event-2", "event-3");
        }};
    }

    @Test
    void shouldRecoverFromLatestSnapshot() {
        new TestKit(system) {{
            ActorRef actor = system.actorOf(Props.create(
                    SnapshotTestActor.class, () -> new SnapshotTestActor(persistenceId)));

            actor.tell(new Cmd("event-1"), getRef());
            expectMsgClass(Duration.ofSeconds(10), Ack.class);

            actor.tell(new TakeSnapshot(), getRef());
            expectMsgClass(Duration.ofSeconds(10), SnapshotAck.class);

            actor.tell(new Cmd("event-2"), getRef());
            expectMsgClass(Duration.ofSeconds(10), Ack.class);

            actor.tell(new TakeSnapshot(), getRef());
            expectMsgClass(Duration.ofSeconds(10), SnapshotAck.class);

            actor.tell(new Cmd("event-3"), getRef());
            expectMsgClass(Duration.ofSeconds(10), Ack.class);

            system.stop(actor);
            Thread.sleep(500);

            ActorRef recovered = system.actorOf(Props.create(
                    SnapshotTestActor.class, () -> new SnapshotTestActor(persistenceId)));

            recovered.tell(new GetEvents(), getRef());
            EventList result = expectMsgClass(Duration.ofSeconds(10), EventList.class);

            assertThat(result.events).containsExactly("event-1", "event-2", "event-3");
        }};
    }

    @Test
    void shouldRecoverWithoutSnapshotUsingEventsOnly() {
        new TestKit(system) {{
            ActorRef actor = system.actorOf(Props.create(
                    SnapshotTestActor.class, () -> new SnapshotTestActor(persistenceId)));

            actor.tell(new Cmd("event-1"), getRef());
            expectMsgClass(Duration.ofSeconds(10), Ack.class);

            actor.tell(new Cmd("event-2"), getRef());
            expectMsgClass(Duration.ofSeconds(10), Ack.class);

            system.stop(actor);
            Thread.sleep(500);

            ActorRef recovered = system.actorOf(Props.create(
                    SnapshotTestActor.class, () -> new SnapshotTestActor(persistenceId)));

            recovered.tell(new GetEvents(), getRef());
            EventList result = expectMsgClass(Duration.ofSeconds(10), EventList.class);

            assertThat(result.events).containsExactly("event-1", "event-2");
        }};
    }

    public static class TakeSnapshot implements java.io.Serializable {}

    public static class SnapshotAck implements java.io.Serializable {
        public final String message;
        public SnapshotAck(String message) { this.message = message; }
    }

    public static class SnapshotTestActor extends AbstractPersistentActor {
        private final String id;
        private final java.util.List<String> events = new java.util.ArrayList<>();

        public SnapshotTestActor(String id) { this.id = id; }

        @Override
        public String persistenceId() { return id; }

        @Override
        public Receive createReceiveRecover() {
            return receiveBuilder()
                    .match(String.class, events::add)
                    .match(SnapshotOffer.class, ss -> {
                        @SuppressWarnings("unchecked")
                        java.util.List<String> snap = (java.util.List<String>) ss.snapshot();
                        events.addAll(snap);
                    })
                    .build();
        }

        @Override
        public Receive createReceive() {
            return receiveBuilder()
                    .match(Cmd.class, cmd -> {
                        persist(cmd.data, evt -> {
                            events.add(evt);
                            getSender().tell(new Ack(evt), getSelf());
                        });
                    })
                    .match(TakeSnapshot.class, cmd -> {
                        saveSnapshot(new java.util.ArrayList<>(events));
                    })
                    .match(SaveSnapshotSuccess.class, success -> {
                        context().parent().tell(new SnapshotAck("saved"), getSelf());
                    })
                    .match(GetEvents.class, cmd -> {
                        getSender().tell(new EventList(new java.util.ArrayList<>(events)), getSelf());
                    })
                    .build();
        }
    }
}
