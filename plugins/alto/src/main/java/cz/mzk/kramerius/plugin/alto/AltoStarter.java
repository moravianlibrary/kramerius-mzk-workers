package cz.mzk.kramerius.plugin.alto;

import cz.mzk.kramerius.harvest.ProcessSupport;
import cz.mzk.kramerius.harvest.ScanThreads;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.impl.HttpSolrClient;
import org.ceskaexpedice.processplatform.api.annotations.ParameterName;
import org.ceskaexpedice.processplatform.api.annotations.ProcessMethod;

import java.io.IOException;
import java.time.Instant;
import java.util.List;

public class AltoStarter {

    @ProcessMethod
    public static void altoMain(
            // String, because the worker cannot instantiate an omitted Integer parameter
            @ParameterName("threads") String threads,
            @ParameterName("walkThreads") String walkThreads,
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
        if (datastreams && walkThreads != null) {
            throw new IllegalArgumentException("Parameter 'walkThreads' does not apply to scan=datastreams, which walks the store with one thread");
        }
        Instant modifiedSince = since != null ? Instant.parse(since.trim()) : null;
        Instant skipBefore = skipOlderThan != null ? Instant.parse(skipOlderThan.trim()) : null;
        List<String> pathPrefixes = ProcessSupport.parsePaths(paths);
        String[] solr = ProcessSupport.splitSolrUrl(ProcessSupport.requiredProperty(AltoSetup.CONFIG_SOLR_HOST));

        ScanThreads scanThreads = ProcessSupport.parseScanThreads(threads, walkThreads);

        long problems;
        try (AltoSetup alto = AltoSetup.fromConfiguration();
             HttpSolrClient solrClient = new HttpSolrClient.Builder(solr[0]).build()) {
            AltoHarvester harvester = alto.harvester(solrClient, solr[1]);
            problems = datastreams
                    ? harvester.harvestDatastreamStore(scanThreads.readers(), pathPrefixes, skipBefore)
                    : harvester.harvest(alto.objectStoreRoot(), scanThreads, Boolean.TRUE.equals(full), modifiedSince, pathPrefixes, skipBefore);
        }
        if (problems > 0) {
            ProcessSupport.finishWithWarning();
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
}
