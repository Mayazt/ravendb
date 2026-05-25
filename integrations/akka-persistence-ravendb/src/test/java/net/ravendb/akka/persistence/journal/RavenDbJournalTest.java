package net.ravendb.akka.persistence.journal;

import akka.actor.ActorRef;
import akka.actor.Props;
import akka.testkit.javadsl.TestKit;
import net.ravendb.akka.persistence.RavenDbTestBase;
import net.ravendb.akka.persistence.TestPersistentActor;
import net.ravendb.akka.persistence.TestPersistentActor.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class RavenDbJournalTest extends RavenDbTestBase {

    private String persistenceId;

    @BeforeEach
    void beforeEach() {
        persistenceId = "journal-test-" + UUID.randomUUID().toString().substring(0, 8);
    }

    @Test
    void shouldPersistAndRecoverSingleEvent() {
        new TestKit(system) {{
            ActorRef actor = system.actorOf(Props.create(TestPersistentActor.class, () -> new TestPersistentActor(persistenceId)));

            actor.tell(new Cmd("event-1"), getRef());
            expectMsgClass(Duration.ofSeconds(10), Ack.class);

            system.stop(actor);
            Thread.sleep(500);

            ActorRef recovered = system.actorOf(Props.create(TestPersistentActor.class, () -> new TestPersistentActor(persistenceId)));

            recovered.tell(new GetEvents(), getRef());
            EventList result = expectMsgClass(Duration.ofSeconds(10), EventList.class);

            assertThat(result.events).containsExactly("event-1");
        }};
    }

    @Test
    void shouldPersistAndRecoverMultipleEvents() {
        new TestKit(system) {{
            ActorRef actor = system.actorOf(Props.create(TestPersistentActor.class, () -> new TestPersistentActor(persistenceId)));

            actor.tell(new Cmd("event-1"), getRef());
            expectMsgClass(Duration.ofSeconds(10), Ack.class);

            actor.tell(new Cmd("event-2"), getRef());
            expectMsgClass(Duration.ofSeconds(10), Ack.class);

            actor.tell(new Cmd("event-3"), getRef());
            expectMsgClass(Duration.ofSeconds(10), Ack.class);

            system.stop(actor);
            Thread.sleep(500);

            ActorRef recovered = system.actorOf(Props.create(TestPersistentActor.class, () -> new TestPersistentActor(persistenceId)));

            recovered.tell(new GetEvents(), getRef());
            EventList result = expectMsgClass(Duration.ofSeconds(10), EventList.class);

            assertThat(result.events).containsExactly("event-1", "event-2", "event-3");
        }};
    }

    @Test
    void shouldMaintainEventOrderingAfterRecovery() {
        new TestKit(system) {{
            ActorRef actor = system.actorOf(Props.create(TestPersistentActor.class, () -> new TestPersistentActor(persistenceId)));

            for (int i = 1; i <= 10; i++) {
                actor.tell(new Cmd("event-" + i), getRef());
                expectMsgClass(Duration.ofSeconds(10), Ack.class);
            }

            system.stop(actor);
            Thread.sleep(500);

            ActorRef recovered = system.actorOf(Props.create(TestPersistentActor.class, () -> new TestPersistentActor(persistenceId)));

            recovered.tell(new GetEvents(), getRef());
            EventList result = expectMsgClass(Duration.ofSeconds(10), EventList.class);

            assertThat(result.events).hasSize(10);
            for (int i = 0; i < 10; i++) {
                assertThat(result.events.get(i)).isEqualTo("event-" + (i + 1));
            }
        }};
    }

    @Test
    void shouldHandleIndependentPersistenceIds() {
        new TestKit(system) {{
            String id1 = persistenceId + "-a";
            String id2 = persistenceId + "-b";

            ActorRef actor1 = system.actorOf(Props.create(TestPersistentActor.class, () -> new TestPersistentActor(id1)));
            ActorRef actor2 = system.actorOf(Props.create(TestPersistentActor.class, () -> new TestPersistentActor(id2)));

            actor1.tell(new Cmd("a-event-1"), getRef());
            expectMsgClass(Duration.ofSeconds(10), Ack.class);

            actor2.tell(new Cmd("b-event-1"), getRef());
            expectMsgClass(Duration.ofSeconds(10), Ack.class);

            actor1.tell(new Cmd("a-event-2"), getRef());
            expectMsgClass(Duration.ofSeconds(10), Ack.class);

            system.stop(actor1);
            system.stop(actor2);
            Thread.sleep(500);

            ActorRef recovered1 = system.actorOf(Props.create(TestPersistentActor.class, () -> new TestPersistentActor(id1)));
            ActorRef recovered2 = system.actorOf(Props.create(TestPersistentActor.class, () -> new TestPersistentActor(id2)));

            recovered1.tell(new GetEvents(), getRef());
            EventList result1 = expectMsgClass(Duration.ofSeconds(10), EventList.class);
            assertThat(result1.events).containsExactly("a-event-1", "a-event-2");

            recovered2.tell(new GetEvents(), getRef());
            EventList result2 = expectMsgClass(Duration.ofSeconds(10), EventList.class);
            assertThat(result2.events).containsExactly("b-event-1");
        }};
    }

    @Test
    void shouldRecoverAfterMultipleRestarts() {
        new TestKit(system) {{
            ActorRef actor = system.actorOf(Props.create(TestPersistentActor.class, () -> new TestPersistentActor(persistenceId)));

            actor.tell(new Cmd("event-1"), getRef());
            expectMsgClass(Duration.ofSeconds(10), Ack.class);

            system.stop(actor);
            Thread.sleep(500);

            ActorRef recovered1 = system.actorOf(Props.create(TestPersistentActor.class, () -> new TestPersistentActor(persistenceId)));
            recovered1.tell(new Cmd("event-2"), getRef());
            expectMsgClass(Duration.ofSeconds(10), Ack.class);

            system.stop(recovered1);
            Thread.sleep(500);

            ActorRef recovered2 = system.actorOf(Props.create(TestPersistentActor.class, () -> new TestPersistentActor(persistenceId)));
            recovered2.tell(new GetEvents(), getRef());
            EventList result = expectMsgClass(Duration.ofSeconds(10), EventList.class);

            assertThat(result.events).containsExactly("event-1", "event-2");
        }};
    }
}
