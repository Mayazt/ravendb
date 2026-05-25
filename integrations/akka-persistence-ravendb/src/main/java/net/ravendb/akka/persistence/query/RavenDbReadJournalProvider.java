package net.ravendb.akka.persistence.query;

import akka.actor.ExtendedActorSystem;
import akka.persistence.query.ReadJournalProvider;
import akka.persistence.query.javadsl.ReadJournal;
import com.typesafe.config.Config;

public class RavenDbReadJournalProvider implements ReadJournalProvider {

    private final RavenDbReadJournal readJournal;

    public RavenDbReadJournalProvider(ExtendedActorSystem system, Config config) {
        this.readJournal = new RavenDbReadJournal(system, config);
    }

    @Override
    public akka.persistence.query.scaladsl.ReadJournal scaladslReadjournal() {
        return new RavenDbScaladslReadJournal(readJournal);
    }

    @Override
    public ReadJournal javadslReadjournal() {
        return readJournal;
    }
}
