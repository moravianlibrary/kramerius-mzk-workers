package cz.mzk.kramerius.plugin.alto;

import cz.incad.kramerius.utils.conf.KConfiguration;
import cz.mzk.kramerius.harvest.ProcessSupport;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.impl.HttpSolrClient;

import java.io.IOException;
import java.nio.file.Path;
import java.nio.file.Paths;

/**
 * The Akubra stores and the search index connection of an ALTO harvest, from the Kramerius configuration.
 */
public class AltoSetup implements AutoCloseable {

    public static final String CONFIG_SOLR_HOST = "alto.solrHost";

    private final Path objectStoreRoot;
    private final Path datastreamStoreRoot;
    private final String datastreamStorePattern;
    private final HttpSolrClient searchClient;
    private final SearchIndexPaths objectPaths;

    private AltoSetup(Path objectStoreRoot, Path datastreamStoreRoot, String datastreamStorePattern,
                      HttpSolrClient searchClient, SearchIndexPaths objectPaths) {
        this.objectStoreRoot = objectStoreRoot;
        this.datastreamStoreRoot = datastreamStoreRoot;
        this.datastreamStorePattern = datastreamStorePattern;
        this.searchClient = searchClient;
        this.objectPaths = objectPaths;
    }

    public static AltoSetup fromConfiguration() {
        if (KConfiguration.getInstance().getConfiguration().getBoolean("legacyfs")) {
            throw new IllegalStateException("The ALTO harvest supports only Akubra storage, not legacyfs");
        }
        Path objectStoreRoot = Paths.get(ProcessSupport.requiredProperty("objectStore.path"));
        Path datastreamStoreRoot = Paths.get(ProcessSupport.requiredProperty("datastreamStore.path"));
        String datastreamStorePattern = ProcessSupport.requiredProperty("datastreamStore.pattern");

        String[] search = ProcessSupport.splitSolrUrl(ProcessSupport.requiredProperty("solrSearchHost"));
        String searchLogin = KConfiguration.getInstance().getProperty("solrSearchLogin");
        if (searchLogin != null && searchLogin.isBlank()) {
            searchLogin = null;
        }
        HttpSolrClient searchClient = new HttpSolrClient.Builder(search[0]).build();
        SearchIndexPaths objectPaths = new SearchIndexPaths(searchClient, search[1],
                searchLogin, KConfiguration.getInstance().getProperty("solrSearchPassword"));
        return new AltoSetup(objectStoreRoot, datastreamStoreRoot, datastreamStorePattern, searchClient, objectPaths);
    }

    public Path objectStoreRoot() {
        return objectStoreRoot;
    }

    public AltoHarvester harvester(SolrClient solrClient, String collection) {
        return new AltoHarvester(solrClient, collection, datastreamStoreRoot, datastreamStorePattern, objectPaths);
    }

    @Override
    public void close() throws IOException {
        searchClient.close();
    }
}
