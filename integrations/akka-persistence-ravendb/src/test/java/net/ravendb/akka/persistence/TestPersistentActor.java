package net.ravendb.akka.persistence;

import akka.persistence.AbstractPersistentActor;
import akka.persistence.SnapshotOffer;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

public class TestPersistentActor extends AbstractPersistentActor {

    private final String id;
    private final List<String> events = new ArrayList<>();

    public TestPersistentActor(String id) {
        this.id = id;
    }

    @Override
    public String persistenceId() {
        return id;
    }

    @Override
    public Receive createReceiveRecover() {
        return receiveBuilder()
                .match(String.class, events::add)
                .match(SnapshotOffer.class, ss -> {
                    @SuppressWarnings("unchecked")
                    List<String> snapshot = (List<String>) ss.snapshot();
                    events.addAll(snapshot);
                })
                .build();
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(Cmd.class, cmd -> {
                    String event = cmd.data;
                    persist(event, evt -> {
                        events.add(evt);
                        getSender().tell(new Ack(evt), getSelf());
                    });
                })
                .match(SaveSnapshot.class, cmd -> {
                    saveSnapshot(new ArrayList<>(events));
                    getSender().tell(new Ack("snapshot-saved"), getSelf());
                })
                .match(GetEvents.class, cmd -> {
                    getSender().tell(new EventList(new ArrayList<>(events)), getSelf());
                })
                .build();
    }

    public static class Cmd implements Serializable {
        public final String data;
        public Cmd(String data) { this.data = data; }
    }

    public static class SaveSnapshot implements Serializable {
    }

    public static class GetEvents implements Serializable {
    }

    public static class Ack implements Serializable {
        public final String data;
        public Ack(String data) { this.data = data; }
    }

    public static class EventList implements Serializable {
        public final List<String> events;
        public EventList(List<String> events) { this.events = events; }
    }
}
