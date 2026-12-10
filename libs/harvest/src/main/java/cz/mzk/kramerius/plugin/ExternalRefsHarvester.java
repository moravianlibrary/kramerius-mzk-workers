package cz.mzk.kramerius.plugin;

import cz.mzk.kramerius.harvest.ObjectHarvest;
import cz.mzk.kramerius.harvest.ObjectScan;
import cz.mzk.kramerius.harvest.ScanThreads;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.SolrQuery;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.response.QueryResponse;
import org.apache.solr.common.SolrDocument;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.params.CursorMarkParams;
import org.w3c.dom.Document;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;

import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.xpath.XPath;
import javax.xml.xpath.XPathConstants;
import javax.xml.xpath.XPathExpression;
import javax.xml.xpath.XPathFactory;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Collectors;

/**
 * Harvests the latest contentLocation of externally managed datastreams from FOXML files into Solr.
 *
 * <p>The timestamp of the last fully successful run is kept in the {@link #STATE_DOC_ID} document.
 * Only a run without any failure moves it forward, so a failed run is repeated in full by the next one.</p>
 *
 * <p>Corrupted objects are not failures: they are logged and skipped, and read again once their file changes.
 * Failing on them would keep a repository with corrupted objects from ever finishing a run.</p>
 *
 * <p>A successful scan of the whole store rewrites every ref it finds, so a ref older than the scan no longer
 * exists in the store and is flagged as orphaned. A ref that comes back is rewritten, which resets the flag
 * to its schema default. Incremental runs cannot tell and do not flag anything.</p>
 *
 * <p>A run limited to some paths covers only a part of the store, so it does not move the last successful run
 * forward and does not flag anything. Once all parts are done, a whole store run with an explicit start time
 * picks up what changed in the meantime and records the state.</p>
 *
 * <p>Solr calls made during a run are retried, because one timeout must not cost a scan that takes days.
 * Every one of them is idempotent: adds overwrite the same ids, and flagging sets the same value.</p>
 */
public class ExternalRefsHarvester {

    public static final Logger LOGGER = Logger.getLogger(ExternalRefsHarvester.class.getName());

    public static final String CONFIG_SOLR_HOST = "externalRefs.solrHost";
    private static final String DEFAULT_IGNORED_DATASTREAMS = "POLICY";

    static final String STATE_DOC_ID = "__harvest_state__";

    private static final int BATCH_SIZE = 500;
    // File mtimes come from the storage clock, doc timestamps from the Solr clock, the run start from the worker clock
    private static final Duration SINCE_OVERLAP = Duration.ofHours(1);
    // About 30 minutes in total, to outlast a Solr restart or a leader election
    private static final List<Duration> RETRY_DELAYS = List.of(
            Duration.ofSeconds(10), Duration.ofSeconds(30), Duration.ofMinutes(1), Duration.ofMinutes(2),
            Duration.ofMinutes(5), Duration.ofMinutes(5), Duration.ofMinutes(5), Duration.ofMinutes(5), Duration.ofMinutes(5));

    private final SolrClient solrClient;
    private final String collection;
    private final Set<String> ignoredDatastreams;
    private final List<Duration> retryDelays;

    private final List<SolrInputDocument> batch = new ArrayList<>(BATCH_SIZE);
    private final AtomicLong processed = new AtomicLong();
    private final AtomicLong failed = new AtomicLong();
    private final Set<String> corruptedPids = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean solrFailed = new AtomicBoolean();

    public ExternalRefsHarvester(SolrClient solrClient, String collection, Set<String> ignoredDatastreams) {
        this(solrClient, collection, ignoredDatastreams, RETRY_DELAYS);
    }

    ExternalRefsHarvester(SolrClient solrClient, String collection, Set<String> ignoredDatastreams, List<Duration> retryDelays) {
        this.solrClient = solrClient;
        this.collection = collection;
        this.ignoredDatastreams = ignoredDatastreams;
        this.retryDelays = retryDelays;
    }

    /**
     * @param ignoreDs comma-separated datastream IDs, null for the default
     */
    public static Set<String> parseIgnoredDatastreams(String ignoreDs) {
        return Arrays.stream((ignoreDs != null ? ignoreDs : DEFAULT_IGNORED_DATASTREAMS).split(","))
                .map(String::trim)
                .filter(ds -> !ds.isEmpty())
                .collect(Collectors.toSet());
    }

    /**
     * @return the number of skipped corrupted objects
     */
    public long harvest(Path storeRoot, ScanThreads threads, boolean full) throws IOException, SolrServerException, InterruptedException {
        return harvest(storeRoot, threads, full, null, List.of());
    }

    /**
     * @param modifiedSince overrides the last successful run, null to use it
     * @param paths path prefixes relative to the store root to limit the run to, empty for the whole store
     * @return the number of skipped corrupted objects
     */
    public long harvest(Path storeRoot, ScanThreads threads, boolean full, Instant modifiedSince, List<String> paths)
            throws IOException, SolrServerException, InterruptedException {
        return ObjectScan.run(storeRoot, threads, full, modifiedSince, paths, List.of(objectHarvest()));
    }

    /**
     * For an {@link ObjectScan} that shares the walk with other harvests. One per harvester.
     */
    public ObjectHarvest objectHarvest() {
        return new ObjectHarvest() {
            private Instant runStart;
            private Instant since;
            private boolean wholeStore;

            @Override
            public Instant begin(boolean full, Instant modifiedSince, boolean wholeStore) throws IOException, SolrServerException {
                this.runStart = Instant.now();
                this.wholeStore = wholeStore;
                if (full) {
                    since = Instant.EPOCH;
                } else if (modifiedSince != null) {
                    since = modifiedSince.minus(SINCE_OVERLAP);
                } else {
                    since = lastSuccessfulRun();
                }
                LOGGER.info("Harvesting external refs into " + collection + " from objects modified since " + since);
                return since;
            }

            @Override
            public void object(String pid, Path file, Document foxml) {
                processObject(pid, file, foxml);
            }

            @Override
            public void corrupted(String pid, Path file, Exception e) {
                skipCorrupted(pid, file, e);
            }

            @Override
            public boolean solrFailed() {
                return solrFailed.get();
            }

            @Override
            public long end(boolean complete) throws IOException, SolrServerException {
                return finish(complete, runStart, since, wholeStore);
            }
        };
    }

    private long finish(boolean complete, Instant runStart, Instant since, boolean wholeStore) throws IOException, SolrServerException {
        flush();

        if (failed.get() > 0) {
            throw new IOException("Harvest failed: " + failed.get() + " failures after " + processed.get() + " processed objects");
        }

        boolean recorded = complete && wholeStore;
        if (recorded) {
            SolrInputDocument state = new SolrInputDocument();
            state.addField("id", STATE_DOC_ID);
            state.addField("timestamp", Date.from(runStart));
            withRetries("save the harvest state", () -> solrClient.add(collection, state));
        }
        withRetries("commit", () -> solrClient.commit(collection));
        LOGGER.info("Harvest finished, processed objects: " + processed.get() + ", skipped corrupted objects: " + corruptedPids.size());

        // After saving the state: failing here must not cost another scan of the whole store
        if (recorded && since.equals(Instant.EPOCH)) {
            markOrphaned(runStart.minus(SINCE_OVERLAP));
        }
        return corruptedPids.size();
    }

    /**
     * Refs of corrupted objects and ignored datastreams were not checked by the scan, so they stay unflagged.
     * Uses atomic updates, so the other fields stay as they are.
     */
    private void markOrphaned(Instant cutoff) throws IOException, SolrServerException {
        SolrQuery query = new SolrQuery("timestamp:[* TO " + cutoff.truncatedTo(ChronoUnit.SECONDS) + "}");
        query.addFilterQuery("-id:" + STATE_DOC_ID, "-orphaned:true");
        query.setFields("id", "pid", "ds");
        query.setRows(BATCH_SIZE);
        query.setSort("id", SolrQuery.ORDER.asc);

        long marked = 0;
        String cursor = CursorMarkParams.CURSOR_MARK_START;
        while (true) {
            query.set(CursorMarkParams.CURSOR_MARK_PARAM, cursor);
            QueryResponse response = withRetries("query refs to flag", () -> solrClient.query(collection, query));

            List<SolrInputDocument> updates = new ArrayList<>();
            for (SolrDocument doc : response.getResults()) {
                if (corruptedPids.contains(doc.getFieldValue("pid")) || ignoredDatastreams.contains(doc.getFieldValue("ds"))) {
                    continue;
                }
                SolrInputDocument update = new SolrInputDocument();
                update.addField("id", doc.getFieldValue("id"));
                update.addField("orphaned", Map.of("set", true));
                updates.add(update);
            }
            if (!updates.isEmpty()) {
                withRetries("flag orphaned refs", () -> solrClient.add(collection, updates));
                marked += updates.size();
            }

            String next = response.getNextCursorMark();
            if (next.equals(cursor)) {
                break;
            }
            cursor = next;
        }
        withRetries("commit", () -> solrClient.commit(collection));
        LOGGER.info("Orphaned refs flagged: " + marked);
    }

    private Instant lastSuccessfulRun() throws IOException, SolrServerException {
        SolrDocument state = solrClient.getById(collection, STATE_DOC_ID);
        if (state == null) {
            return Instant.EPOCH;
        }
        return ((Date) state.getFieldValue("timestamp")).toInstant().minus(SINCE_OVERLAP);
    }

    private void skipCorrupted(String pid, Path file, Exception e) {
        corruptedPids.add(pid);
        LOGGER.warning("Skipping corrupted object " + pid + " (" + file + "): " + e);
    }

    private void processObject(String pid, Path file, Document foxml) {
        List<SolrInputDocument> docs;
        try {
            docs = extractRefs(pid, foxml);
        } catch (Exception e) {
            skipCorrupted(pid, file, e);
            return;
        }

        for (SolrInputDocument doc : docs) {
            add(doc);
        }
        processed.incrementAndGet();
    }

    List<SolrInputDocument> extractRefs(String pid, byte[] foxml) throws Exception {
        DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
        factory.setNamespaceAware(true);
        return extractRefs(pid, factory.newDocumentBuilder().parse(new ByteArrayInputStream(foxml)));
    }

    private List<SolrInputDocument> extractRefs(String pid, Document document) throws Exception {
        XPath xpath = XPathFactory.newInstance().newXPath();
        XPathExpression dsExpr = xpath.compile("//*[local-name()='datastream' and @CONTROL_GROUP='E']");
        XPathExpression refExpr = xpath.compile(
                ".//*[local-name()='datastreamVersion'][last()]/*[local-name()='contentLocation']/@REF");

        List<SolrInputDocument> docs = new ArrayList<>();
        NodeList dsNodes = (NodeList) dsExpr.evaluate(document, XPathConstants.NODESET);
        for (int i = 0; i < dsNodes.getLength(); i++) {
            Node dsNode = dsNodes.item(i);
            String dsId = dsNode.getAttributes().getNamedItem("ID").getNodeValue();
            if (ignoredDatastreams.contains(dsId)) {
                continue;
            }

            NodeList refNodes = (NodeList) refExpr.evaluate(dsNode, XPathConstants.NODESET);
            for (int j = 0; j < refNodes.getLength(); j++) {
                SolrInputDocument doc = new SolrInputDocument();
                doc.addField("id", pid + "!" + dsId);
                doc.addField("pid", pid);
                doc.addField("ds", dsId);
                doc.addField("uri", refNodes.item(j).getNodeValue());
                docs.add(doc);
            }
        }
        return docs;
    }

    private void add(SolrInputDocument doc) {
        List<SolrInputDocument> full = null;
        synchronized (batch) {
            batch.add(doc);
            if (batch.size() >= BATCH_SIZE) {
                full = new ArrayList<>(batch);
                batch.clear();
            }
        }
        if (full != null) {
            send(full);
        }
    }

    private void flush() {
        List<SolrInputDocument> rest;
        synchronized (batch) {
            rest = new ArrayList<>(batch);
            batch.clear();
        }
        if (!rest.isEmpty()) {
            send(rest);
        }
    }

    private void send(List<SolrInputDocument> docs) {
        try {
            withRetries("send a batch of " + docs.size() + " documents", () -> solrClient.add(collection, docs));
        } catch (Exception e) {
            failed.addAndGet(docs.size());
            solrFailed.set(true);
            LOGGER.log(Level.SEVERE, "Failed to send a batch of " + docs.size() + " documents", e);
        }
    }

    /**
     * A waiting thread holds up its reader, which slows the walk down instead of piling up work while Solr is away.
     */
    private <T> T withRetries(String action, SolrCall<T> call) throws IOException, SolrServerException {
        for (int attempt = 0; ; attempt++) {
            try {
                return call.run();
            } catch (IOException | SolrServerException | SolrException e) {
                if (attempt >= retryDelays.size() || solrFailed.get() || !isTransient(e)) {
                    throw e;
                }
                Duration delay = retryDelays.get(attempt);
                LOGGER.warning("Failed to " + action + ", retry " + (attempt + 1) + "/" + retryDelays.size() + " in " + delay + ": " + e);
                try {
                    Thread.sleep(delay.toMillis());
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted while waiting to retry", interrupted);
                }
            }
        }
    }

    /**
     * A request Solr rejects, such as an invalid document, fails the same way every time.
     */
    private static boolean isTransient(Exception e) {
        return !(e instanceof SolrException) || ((SolrException) e).code() >= 500;
    }

    @FunctionalInterface
    private interface SolrCall<T> {
        T run() throws IOException, SolrServerException;
    }
}
