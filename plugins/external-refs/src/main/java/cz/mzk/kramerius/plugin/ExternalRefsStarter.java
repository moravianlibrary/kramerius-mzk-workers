package cz.mzk.kramerius.plugin;

import cz.incad.kramerius.utils.conf.KConfiguration;
import cz.mzk.kramerius.harvest.ProcessSupport;
import cz.mzk.kramerius.harvest.ScanThreads;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.impl.HttpSolrClient;
import org.ceskaexpedice.processplatform.api.annotations.ParameterName;
import org.ceskaexpedice.processplatform.api.annotations.ProcessMethod;

import java.io.IOException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.util.List;
import java.util.Set;

public class ExternalRefsStarter {

    @ProcessMethod
    public static void externalRefsMain(
            // String, because the worker cannot instantiate an omitted Integer parameter
            @ParameterName("threads") String threads,
            @ParameterName("walkThreads") String walkThreads,
            @ParameterName("ignoreDs") String ignoreDs,
            @ParameterName("full") Boolean full,
            @ParameterName("paths") String paths,
            @ParameterName("since") String since
    ) throws IOException, SolrServerException, InterruptedException {
        if (Boolean.TRUE.equals(full) && since != null) {
            throw new IllegalArgumentException("Parameters 'full' and 'since' cannot be combined");
        }
        Instant modifiedSince = since != null ? Instant.parse(since.trim()) : null;
        List<String> pathPrefixes = ProcessSupport.parsePaths(paths);

        String[] solr = ProcessSupport.splitSolrUrl(ProcessSupport.requiredProperty(ExternalRefsHarvester.CONFIG_SOLR_HOST));

        Path objectStoreRoot;
        if (KConfiguration.getInstance().getConfiguration().getBoolean("legacyfs")) {
            objectStoreRoot = Paths.get(KConfiguration.getInstance().getProperty("object_store_base"));
        } else {
            objectStoreRoot = Paths.get(KConfiguration.getInstance().getProperty("objectStore.path"));
        }

        ScanThreads scanThreads = ProcessSupport.parseScanThreads(threads, walkThreads);
        Set<String> ignored = ExternalRefsHarvester.parseIgnoredDatastreams(ignoreDs);

        long corrupted;
        try (HttpSolrClient solrClient = new HttpSolrClient.Builder(solr[0]).build()) {
            corrupted = new ExternalRefsHarvester(solrClient, solr[1], ignored)
                    .harvest(objectStoreRoot, scanThreads, Boolean.TRUE.equals(full), modifiedSince, pathPrefixes);
        }
        if (corrupted > 0) {
            ProcessSupport.finishWithWarning();
        }
    }
}
