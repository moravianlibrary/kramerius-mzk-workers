package cz.mzk.kramerius.plugin.taasocr;

import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.SolrQuery;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.request.QueryRequest;
import org.apache.solr.client.solrj.response.QueryResponse;
import org.apache.solr.common.SolrDocument;
import org.apache.solr.common.params.CursorMarkParams;

import java.io.IOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Turns the PIDs a run was started with into pages, from the Kramerius search index: a page is itself, any other
 * object stands for every page in the tree of its own children ({@code own_pid_path}, so not pages that only a
 * collection or an article links to).
 */
class PageExpander {

    static final String PAGE_MODEL = "page";
    private static final int ROWS = 1000;

    private final SolrClient solrClient;
    private final String collection;
    private final String login;
    private final String password;
    private final String uniqueKey;

    /**
     * @param uniqueKey the unique key of the search index, which a cursor sorts by: {@code compositeId} on SolrCloud
     *                  ({@code solrSearch.useCompositeId}), {@code pid} otherwise
     * @param login null when the search index needs no authentication
     */
    PageExpander(SolrClient solrClient, String collection, String uniqueKey, String login, String password) {
        this.solrClient = solrClient;
        this.collection = collection;
        this.uniqueKey = uniqueKey;
        this.login = login;
        this.password = password;
    }

    /**
     * @param problems gets each PID that stands for no page, with the reason
     * @return the pages in the order of the PIDs, each one once
     */
    List<String> pages(List<String> pids, Map<String, String> problems) throws IOException, SolrServerException {
        SolrQuery lookup = new SolrQuery("{!terms f=pid}" + String.join(",", pids));
        lookup.setFields("pid", "model", "own_pid_path");
        lookup.setRows(pids.size());
        Map<String, SolrDocument> docs = new HashMap<>();
        for (SolrDocument doc : query(lookup).getResults()) {
            docs.put((String) doc.getFieldValue("pid"), doc);
        }

        Set<String> pages = new LinkedHashSet<>();
        for (String pid : pids) {
            SolrDocument doc = docs.get(pid);
            if (doc == null) {
                problems.put(pid, "not in the search index");
            } else if (PAGE_MODEL.equals(doc.getFieldValue("model"))) {
                pages.add(pid);
            } else if (doc.getFieldValue("own_pid_path") == null) {
                problems.put(pid, "no own_pid_path in the search index");
            } else {
                int before = pages.size();
                addPagesUnder((String) doc.getFieldValue("own_pid_path"), pages);
                if (pages.size() == before) {
                    problems.put(pid, "no pages under " + doc.getFieldValue("model"));
                }
            }
        }
        return List.copyOf(pages);
    }

    private void addPagesUnder(String pidPath, Set<String> pages) throws IOException, SolrServerException {
        SolrQuery query = new SolrQuery("*:*");
        // A prefix query needs no escaping of the colons and slashes in the path
        query.addFilterQuery("model:" + PAGE_MODEL, "{!prefix f=own_pid_path v=$path}");
        query.set("path", pidPath + "/");
        query.setFields("pid");
        query.setRows(ROWS);
        query.setSort(uniqueKey, SolrQuery.ORDER.asc);

        String cursor = CursorMarkParams.CURSOR_MARK_START;
        while (true) {
            query.set(CursorMarkParams.CURSOR_MARK_PARAM, cursor);
            QueryResponse response = query(query);
            for (SolrDocument doc : response.getResults()) {
                pages.add((String) doc.getFieldValue("pid"));
            }
            String next = response.getNextCursorMark();
            if (next.equals(cursor)) {
                return;
            }
            cursor = next;
        }
    }

    /**
     * POST, because a long list of PIDs does not fit in a URL.
     */
    private QueryResponse query(SolrQuery query) throws IOException, SolrServerException {
        QueryRequest request = new QueryRequest(query, SolrRequest.METHOD.POST);
        if (login != null) {
            request.setBasicAuthCredentials(login, password);
        }
        return request.process(solrClient, collection);
    }

    /**
     * @return the PIDs in a parameter separated by commas, semicolons or white space, each one once
     */
    static List<String> parsePids(String pids) {
        if (pids == null) {
            throw new IllegalArgumentException("Parameter 'pids' is required");
        }
        List<String> parsed = List.copyOf(new LinkedHashSet<>(Arrays.stream(pids.split("[,;\\s]+"))
                .filter(pid -> !pid.isEmpty())
                .toList()));
        if (parsed.isEmpty()) {
            throw new IllegalArgumentException("Parameter 'pids' has no PID: '" + pids + "'");
        }
        for (String pid : parsed) {
            if (!pid.startsWith("uuid:")) {
                throw new IllegalArgumentException("Not a PID: '" + pid + "'");
            }
        }
        return parsed;
    }
}
