package net.ravendb.akka.persistence;

import akka.actor.ActorSystem;
import akka.testkit.javadsl.TestKit;
import com.typesafe.config.ConfigFactory;
import net.ravendb.client.documents.DocumentStore;
import net.ravendb.client.documents.IDocumentStore;
import net.ravendb.client.documents.operations.DeleteByQueryOperation;
import net.ravendb.client.documents.queries.IndexQuery;
import net.ravendb.client.serverwide.DatabaseRecord;
import net.ravendb.client.serverwide.operations.CreateDatabaseOperation;
import net.ravendb.client.serverwide.operations.DeleteDatabasesOperation;
import net.ravendb.client.serverwide.operations.GetDatabaseNamesOperation;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestInstance;

import java.util.Arrays;
import java.util.UUID;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public abstract class RavenDbTestBase {

    protected static final String RAVENDB_URL = System.getProperty("ravendb.test.url", "http://127.0.0.1:8080");

    protected ActorSystem system;
    protected IDocumentStore store;
    protected String databaseName;

    @BeforeAll
    public void setUp() {
        databaseName = "AkkaTest_" + UUID.randomUUID().toString().substring(0, 8);

        store = new DocumentStore(new String[]{RAVENDB_URL}, databaseName);
        ((DocumentStore) store).initialize();

        try {
            DatabaseRecord record = new DatabaseRecord();
            record.setDatabaseName(databaseName);
            store.maintenance().server().send(new CreateDatabaseOperation(record));
        } catch (Exception e) {
            // database may already exist
        }

        String config = String.format(
                "akka.persistence.journal.ravendb.database = \"%s\"\n" +
                "akka.persistence.snapshot-store.ravendb.database = \"%s\"\n" +
                "akka.persistence.query.ravendb.database = \"%s\"",
                databaseName, databaseName, databaseName
        );

        system = ActorSystem.create("test-" + databaseName,
                ConfigFactory.parseString(config).withFallback(ConfigFactory.load()));
    }

    @AfterAll
    public void tearDown() {
        if (system != null) {
            TestKit.shutdownActorSystem(system);
        }
        if (store != null) {
            try {
                DeleteDatabasesOperation deleteOp = new DeleteDatabasesOperation(databaseName, true);
                store.maintenance().server().send(deleteOp);
            } catch (Exception e) {
                // ignore cleanup errors
            }
            store.close();
        }
        RavenDbStoreHolder.closeAll();
    }

    protected void cleanCollections(String... collections) {
        for (String collection : collections) {
            try {
                IndexQuery query = new IndexQuery();
                query.setQuery("from " + collection);
                store.operations().send(new DeleteByQueryOperation(query));
            } catch (Exception e) {
                // ignore
            }
        }
    }
}
