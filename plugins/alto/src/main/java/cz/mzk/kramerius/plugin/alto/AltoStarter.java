package cz.mzk.kramerius.plugin.alto;

import cz.incad.kramerius.utils.conf.KConfiguration;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.impl.HttpSolrClient;
import org.ceskaexpedice.processplatform.api.annotations.ParameterName;
import org.ceskaexpedice.processplatform.api.annotations.ProcessMethod;
import org.ceskaexpedice.processplatform.common.model.ProcessState;
import org.ceskaexpedice.processplatform.worker.client.ManagerClientFactory;
import org.ceskaexpedice.processplatform.worker.config.ProcessConfiguration;
import org.ceskaexpedice.processplatform.worker.config.WorkerConfiguration;

import java.io.IOException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;

public class AltoStarter {

    private static final String CONFIG_SOLR_HOST = "alto.solrHost";

    @ProcessMethod
    public static void altoMain(
            // String, because the worker cannot instantiate an omitted Integer parameter
            @ParameterName("threads") String threads,
            @ParameterName("full") Boolean full,
            @ParameterName("paths") String paths,
            @ParameterName("since") String since,
            @ParameterName("skipOlderThan") String skipOlderThan,
            @ParameterName("scan") String scan
    ) throws IOException, SolrServerException, InterruptedException {
        boolean datastreams = parseScan(scan);
        if (Boolean.TRUE.equals(full) && since != null) {
            throw new IllegalArgumentException("Parameters 'full' and 'since' cannot be combined");
        }
        if (datastreams && (Boolean.TRUE.equals(full) || since != null)) {
            throw new IllegalArgumentException("Parameters 'full' and 'since' do not apply to scan=datastreams, which always reads the whole store");
        }
        Instant modifiedSince = since != null ? Instant.parse(since.trim()) : null;
        Instant skipBefore = skipOlderThan != null ? Instant.parse(skipOlderThan.trim()) : null;
        List<String> pathPrefixes = parsePaths(paths);

        String solrHost = requiredProperty(CONFIG_SOLR_HOST);
        int collectionIndex = solrHost.lastIndexOf('/');
        String solrBaseUrl = solrHost.substring(0, collectionIndex);
        String collection = solrHost.substring(collectionIndex + 1);

        if (KConfiguration.getInstance().getConfiguration().getBoolean("legacyfs")) {
            throw new IllegalStateException("The ALTO harvest supports only Akubra storage, not legacyfs");
        }
        Path objectStoreRoot = Paths.get(requiredProperty("objectStore.path"));
        Path datastreamStoreRoot = Paths.get(requiredProperty("datastreamStore.path"));
        String datastreamStorePattern = requiredProperty("datastreamStore.pattern");

        int readers = threads != null ? Integer.parseInt(threads.trim()) : Math.max(1, Runtime.getRuntime().availableProcessors() - 2);

        String searchHost = requiredProperty("solrSearchHost").replaceFirst("/+$", "");
        int searchCollectionIndex = searchHost.lastIndexOf('/');
        String searchLogin = KConfiguration.getInstance().getProperty("solrSearchLogin");
        if (searchLogin != null && searchLogin.isBlank()) {
            searchLogin = null;
        }

        long problems;
        try (HttpSolrClient solrClient = new HttpSolrClient.Builder(solrBaseUrl).build();
             HttpSolrClient searchClient = new HttpSolrClient.Builder(searchHost.substring(0, searchCollectionIndex)).build()) {
            SearchIndexPaths objectPaths = new SearchIndexPaths(searchClient, searchHost.substring(searchCollectionIndex + 1),
                    searchLogin, KConfiguration.getInstance().getProperty("solrSearchPassword"));
            AltoHarvester harvester = new AltoHarvester(solrClient, collection, datastreamStoreRoot, datastreamStorePattern, objectPaths);
            problems = datastreams
                    ? harvester.harvestDatastreamStore(readers, pathPrefixes, skipBefore)
                    : harvester.harvest(objectStoreRoot, readers, Boolean.TRUE.equals(full), modifiedSince, pathPrefixes, skipBefore);
        }
        if (problems > 0) {
            finishWithWarning();
        }
    }

    /**
     * @return true to scan the datastream store for unreferenced blobs, false to scan the object store
     */
    static boolean parseScan(String scan) {
        if (scan == null || scan.trim().equals("objects")) {
            return false;
        }
        if (scan.trim().equals("datastreams")) {
            return true;
        }
        throw new IllegalArgumentException("Parameter 'scan' must be 'objects' or 'datastreams': '" + scan + "'");
    }

    private static String requiredProperty(String key) {
        String value = KConfiguration.getInstance().getProperty(key);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("Missing configuration key '" + key + "'");
        }
        return value;
    }

    /**
     * A blank value is rejected, because treating it as no limit would start a run over the whole store.
     */
    static List<String> parsePaths(String paths) {
        if (paths == null) {
            return List.of();
        }
        List<String> prefixes = Arrays.stream(paths.split(","))
                .map(String::trim)
                .map(path -> path.replaceFirst("^/+", ""))
                .filter(path -> !path.isEmpty())
                .toList();
        if (prefixes.isEmpty()) {
            throw new IllegalArgumentException("Parameter 'paths' has no path prefix: '" + paths + "'");
        }
        return prefixes;
    }

    /**
     * Throwing WarningException does not work: PluginStarter calls this class through Method.invoke,
     * which wraps it in InvocationTargetException, so its catch block misses it and the process ends as FAILED.
     * Reports WARNING directly and exits, because PluginStarter would set FINISHED after a normal return.
     */
    private static void finishWithWarning() {
        WorkerConfiguration workerConfig = WorkerConfiguration.decodeWorkerConfig();
        ProcessConfiguration processConfig = ProcessConfiguration.getProcessConfig();
        ManagerClientFactory.createManagerClient(workerConfig)
                .updateProcessState(processConfig.get(ProcessConfiguration.PROCESS_ID_KEY), ProcessState.WARNING);
        System.out.flush();
        System.err.flush();
        System.exit(0);
    }
}
