package cz.mzk.kramerius.plugin.taasocr;

import com.google.gson.Gson;
import com.google.gson.JsonSyntaxException;
import cz.incad.kramerius.utils.conf.KConfiguration;
import cz.mzk.kramerius.harvest.ProcessSupport;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.impl.HttpSolrClient;
import org.ceskaexpedice.processplatform.api.annotations.IsRequired;
import org.ceskaexpedice.processplatform.api.annotations.ParameterName;
import org.ceskaexpedice.processplatform.api.annotations.ProcessMethod;
import org.ceskaexpedice.processplatform.api.context.PluginContextHolder;
import org.ceskaexpedice.processplatform.common.model.ScheduleSubProcess;

import java.io.IOException;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.logging.Logger;

public class TaasOcrStarter {

    public static final Logger LOGGER = Logger.getLogger(TaasOcrStarter.class.getName());

    static final String CONFIG_URL = "taas.url";
    static final String CONFIG_API_KEY = "taas.apiKey";
    static final String CONFIG_RESULT_TIMEOUT = "taas.resultTimeoutMinutes";
    static final String CONFIG_IMAGE_URL_REWRITE = "taas.imageUrlRewrite";

    private static final int DEFAULT_IN_FLIGHT = 32;
    private static final int DEFAULT_RESULT_TIMEOUT_MINUTES = 30;
    private static final String INDEXER = "new_indexer_index_object";

    @ProcessMethod
    public static void taasOcrMain(
            @ParameterName("pids") @IsRequired String pids,
            @ParameterName("domain") @IsRequired String domain,
            @ParameterName("options") String options,
            // String, because the worker cannot instantiate an omitted Integer parameter
            @ParameterName("inFlight") String inFlight,
            // String, because the worker passes an omitted Boolean as false, and the default is true
            @ParameterName("reindex") String reindex
    ) throws IOException, SolrServerException, InterruptedException {
        List<String> inputPids = PageExpander.parsePids(pids);
        Map<String, Object> engineOptions = parseOptions(options);
        int window = inFlight != null ? Integer.parseInt(inFlight.trim()) : DEFAULT_IN_FLIGHT;
        if (window < 1) {
            throw new IllegalArgumentException("Parameter 'inFlight' must be at least 1: " + inFlight);
        }
        boolean reindexPages = parseReindex(reindex);
        String url = ProcessSupport.requiredProperty(CONFIG_URL);
        String apiKey = ProcessSupport.requiredProperty(CONFIG_API_KEY);
        Duration resultTimeout = Duration.ofMinutes(KConfiguration.getInstance().getConfiguration()
                .getInt(CONFIG_RESULT_TIMEOUT, DEFAULT_RESULT_TIMEOUT_MINUTES));
        // Before the run, so that a broken rule fails it at once
        ImageUrlRewrite urlRewrite = ImageUrlRewrite.parse(KConfiguration.getInstance().getProperty(CONFIG_IMAGE_URL_REWRITE));

        Map<String, String> problems = new LinkedHashMap<>();
        List<String> pages;
        String[] search = ProcessSupport.splitSolrUrl(ProcessSupport.requiredProperty("solrSearchHost"));
        String searchLogin = KConfiguration.getInstance().getProperty("solrSearchLogin");
        try (HttpSolrClient searchClient = new HttpSolrClient.Builder(search[0]).build()) {
            // The same setting Kramerius reads for its search index
            String uniqueKey = KConfiguration.getInstance().getConfiguration().getBoolean("solrSearch.useCompositeId", false)
                    ? "compositeId" : "pid";
            pages = new PageExpander(searchClient, search[1], uniqueKey,
                    searchLogin != null && !searchLogin.isBlank() ? searchLogin : null,
                    KConfiguration.getInstance().getProperty("solrSearchPassword"))
                    .pages(inputPids, problems);
        }
        problems.forEach((pid, reason) -> LOGGER.warning("Skipping " + pid + ": " + reason));
        PluginContextHolder.getContext().updateProcessName("taas OCR (" + domain + "): " + pages.size() + " pages");
        LOGGER.info("OCR of " + pages.size() + " pages from " + inputPids.size() + " PIDs with taas domain '" + domain + "'"
                + (engineOptions != null ? ", options " + engineOptions : "") + ", " + window + " in flight"
                + (reindexPages ? "" : ", without reindexing"));

        OcrRun.Summary summary;
        try (AkubraPages akubra = new AkubraPages(urlRewrite)) {
            summary = new OcrRun(akubra, new TaasOcr(url, apiKey, domain, engineOptions), akubra,
                    reindexPages ? TaasOcrStarter::scheduleReindex : null, window, resultTimeout)
                    .run(pages);
        }
        LOGGER.info("OCR finished, written pages: " + summary.written() + ", failed pages: " + summary.failed().size()
                + ", PIDs without pages: " + problems.size());

        if (!summary.failed().isEmpty()) {
            // Ready to paste into the pids parameter of another run
            LOGGER.warning("Failed pages: " + String.join(";", summary.failed().keySet()));
        }
        if (summary.written() == 0 && !(pages.isEmpty() && problems.isEmpty())) {
            throw new IllegalStateException("No page was written");
        }
        if (!summary.failed().isEmpty() || !problems.isEmpty()) {
            ProcessSupport.finishWithWarning();
        }
    }

    /**
     * One indexing process for a whole batch of pages, the same Kramerius indexer an import schedules.
     */
    private static void scheduleReindex(List<String> pids) {
        Map<String, String> payload = new LinkedHashMap<>();
        payload.put("type", "OBJECT");
        payload.put("pid", String.join(";", pids));
        payload.put("ignoreInconsistentObjects", "true");
        payload.put("title", "taas OCR");
        PluginContextHolder.getContext().scheduleSubProcess(new ScheduleSubProcess(INDEXER, payload));
        LOGGER.info("Scheduled reindexing of " + pids.size() + " pages");
    }

    static boolean parseReindex(String reindex) {
        if (reindex == null || reindex.isBlank() || reindex.trim().equalsIgnoreCase("true")) {
            return true;
        }
        if (reindex.trim().equalsIgnoreCase("false")) {
            return false;
        }
        throw new IllegalArgumentException("Parameter 'reindex' must be 'true' or 'false': '" + reindex + "'");
    }

    /**
     * @return null for no options
     */
    @SuppressWarnings("unchecked")
    static Map<String, Object> parseOptions(String options) {
        if (options == null || options.isBlank()) {
            return null;
        }
        try {
            Map<String, Object> parsed = new Gson().fromJson(options, Map.class);
            if (parsed == null) {
                throw new IllegalArgumentException("Parameter 'options' must be a JSON object: '" + options + "'");
            }
            return parsed;
        } catch (JsonSyntaxException e) {
            throw new IllegalArgumentException("Parameter 'options' must be a JSON object: '" + options + "'", e);
        }
    }
}
