package cz.mzk.kramerius.plugin.scan;

import cz.mzk.kramerius.harvest.ObjectScan;
import cz.mzk.kramerius.harvest.ProcessSupport;
import cz.mzk.kramerius.harvest.ScanThreads;
import cz.mzk.kramerius.plugin.ExternalRefsHarvester;
import cz.mzk.kramerius.plugin.alto.AltoSetup;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.impl.HttpSolrClient;
import org.ceskaexpedice.processplatform.api.annotations.ParameterName;
import org.ceskaexpedice.processplatform.api.annotations.ProcessMethod;

import java.io.IOException;
import java.time.Instant;
import java.util.List;

/**
 * Runs the external refs and the ALTO harvest over one walk of the object store, so each FOXML is read once.
 * Each harvest keeps its own collection and state, as when it runs alone.
 */
public class ObjectScanStarter {

    @ProcessMethod
    public static void objectScanMain(
            // String, because the worker cannot instantiate an omitted Integer parameter
            @ParameterName("threads") String threads,
            @ParameterName("walkThreads") String walkThreads,
            @ParameterName("full") Boolean full,
            @ParameterName("paths") String paths,
            @ParameterName("since") String since,
            @ParameterName("ignoreDs") String ignoreDs,
            @ParameterName("skipOlderThan") String skipOlderThan
    ) throws IOException, SolrServerException, InterruptedException {
        if (Boolean.TRUE.equals(full) && since != null) {
            throw new IllegalArgumentException("Parameters 'full' and 'since' cannot be combined");
        }
        Instant modifiedSince = since != null ? Instant.parse(since.trim()) : null;
        Instant skipBefore = skipOlderThan != null ? Instant.parse(skipOlderThan.trim()) : null;
        List<String> pathPrefixes = ProcessSupport.parsePaths(paths);
        String[] refsSolr = ProcessSupport.splitSolrUrl(ProcessSupport.requiredProperty(ExternalRefsHarvester.CONFIG_SOLR_HOST));
        String[] altoSolr = ProcessSupport.splitSolrUrl(ProcessSupport.requiredProperty(AltoSetup.CONFIG_SOLR_HOST));
        ScanThreads scanThreads = ProcessSupport.parseScanThreads(threads, walkThreads);

        long problems;
        try (AltoSetup alto = AltoSetup.fromConfiguration();
             HttpSolrClient refsClient = new HttpSolrClient.Builder(refsSolr[0]).build();
             HttpSolrClient altoClient = new HttpSolrClient.Builder(altoSolr[0]).build()) {
            ExternalRefsHarvester refs = new ExternalRefsHarvester(refsClient, refsSolr[1], ExternalRefsHarvester.parseIgnoredDatastreams(ignoreDs));
            problems = ObjectScan.run(alto.objectStoreRoot(), scanThreads, Boolean.TRUE.equals(full), modifiedSince, pathPrefixes,
                    List.of(refs.objectHarvest(), alto.harvester(altoClient, altoSolr[1]).objectHarvest(skipBefore)));
        }
        if (problems > 0) {
            ProcessSupport.finishWithWarning();
        }
    }
}
