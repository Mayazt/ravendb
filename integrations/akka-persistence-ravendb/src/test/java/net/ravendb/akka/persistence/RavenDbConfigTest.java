package net.ravendb.akka.persistence;

import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class RavenDbConfigTest {

    @Test
    void shouldParseConfigFromHocon() {
        Config config = ConfigFactory.parseString(
                "urls = [\"http://localhost:8080\", \"http://localhost:8081\"]\n" +
                "database = \"TestDb\"\n" +
                "certificate-path = \"/path/to/cert.pfx\"\n" +
                "certificate-password = \"secret\"\n" +
                "collection = \"JournalEvents\"\n" +
                "cluster-wide-transaction = true\n" +
                "write-timeout = 15000"
        );

        RavenDbConfig ravenConfig = new RavenDbConfig(config);

        assertThat(ravenConfig.urls()).containsExactly("http://localhost:8080", "http://localhost:8081");
        assertThat(ravenConfig.database()).isEqualTo("TestDb");
        assertThat(ravenConfig.certificatePath()).isEqualTo("/path/to/cert.pfx");
        assertThat(ravenConfig.certificatePassword()).isEqualTo("secret");
        assertThat(ravenConfig.collection()).isEqualTo("JournalEvents");
        assertThat(ravenConfig.clusterWideTransaction()).isTrue();
        assertThat(ravenConfig.writeTimeout()).isEqualTo(15000);
    }

    @Test
    void shouldGenerateStoreKey() {
        Config config = ConfigFactory.parseString(
                "urls = [\"http://a:8080\", \"http://b:8080\"]\n" +
                "database = \"MyDb\"\n" +
                "certificate-path = \"\"\n" +
                "certificate-password = \"\"\n" +
                "collection = \"C\"\n" +
                "cluster-wide-transaction = false\n" +
                "write-timeout = 30000"
        );

        RavenDbConfig ravenConfig = new RavenDbConfig(config);

        assertThat(ravenConfig.storeKey()).isEqualTo("http://a:8080,http://b:8080/MyDb");
    }

    @Test
    void shouldBeEqualForSameUrlsAndDatabase() {
        Config config1 = ConfigFactory.parseString(
                "urls = [\"http://localhost:8080\"]\ndatabase = \"Db1\"\n" +
                "certificate-path = \"\"\ncertificate-password = \"\"\n" +
                "collection = \"A\"\ncluster-wide-transaction = false\nwrite-timeout = 30000"
        );
        Config config2 = ConfigFactory.parseString(
                "urls = [\"http://localhost:8080\"]\ndatabase = \"Db1\"\n" +
                "certificate-path = \"\"\ncertificate-password = \"\"\n" +
                "collection = \"B\"\ncluster-wide-transaction = true\nwrite-timeout = 10000"
        );

        RavenDbConfig a = new RavenDbConfig(config1);
        RavenDbConfig b = new RavenDbConfig(config2);

        assertThat(a).isEqualTo(b);
        assertThat(a.hashCode()).isEqualTo(b.hashCode());
    }
}
